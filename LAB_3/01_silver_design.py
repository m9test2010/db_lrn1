# Databricks notebook source
# MAGIC %run ../LAB_2/config

# COMMAND ----------
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable
import uuid

dbutils.widgets.text('catalog', CATALOG)
dbutils.widgets.text('bronze_schema', BRONZE_SCHEMA)
dbutils.widgets.text('silver_schema', SILVER_SCHEMA)
dbutils.widgets.text('base_path', BASE_PATH)
catalog = dbutils.widgets.get('catalog')
bronze_schema = dbutils.widgets.get('bronze_schema')
silver_schema = dbutils.widgets.get('silver_schema')
root = dbutils.widgets.get('base_path').rstrip('/')
ensure_schema(catalog, silver_schema, root)
bronze = f'{catalog}.{bronze_schema}.orders_autoloader_full'
silver = f'{catalog}.{silver_schema}'
orders = f'{silver}.orders'
quarantine = f'{silver}.orders_quarantine'

# COMMAND ----------
# Exact duplicate source lines are indistinguishable: retain one occurrence. The key
# includes all normalized source attributes; it is a line fingerprint, not an invoice ID.
def optional(df, name):
    return F.col(name).cast('string') if name in df.columns else F.lit(None).cast('string')

def clean(df):
    rescued = F.from_json(optional(df, '_rescued_data'), 'map<string,string>')
    def value(*names):
        return F.coalesce(*[optional(df, n) for n in names], *[rescued[n] for n in names])
    raw = df.select(
        F.trim(value('InvoiceNo', 'Invoice')).alias('invoice_no'),
        F.trim(value('StockCode')).alias('stock_code'),
        F.trim(value('Description')).alias('description'),
        F.regexp_replace(value('Quantity'), ',', '').alias('_quantity'),
        value('InvoiceDate').alias('_invoice_date'),
        value('UnitPrice', 'Price').alias('_price'),
        value('CustomerID', 'Customer_ID', 'Customer ID').alias('_customer'),
        F.trim(value('Country')).alias('country'),
        value('ingest_batch').alias('ingest_batch'),
        optional(df, 'source_file').alias('source_file'),
        F.col('ingested_at').alias('ingested_at'),
        optional(df, '_rescued_data').alias('rescued_data'))
    typed = (raw.withColumn('quantity', F.expr('try_cast(_quantity AS INT)'))
        .withColumn('invoice_ts', F.expr('try_cast(_invoice_date AS TIMESTAMP)'))
        .withColumn('unit_price', F.expr('try_cast(_price AS DECIMAL(18,2))'))
        .withColumn('customer_id', F.regexp_replace(F.trim('_customer'), r'\.0$', '')))
    typed = typed.withColumn('customer_id', F.when(F.col('customer_id') == '', None).otherwise(F.col('customer_id')))
    fields = ['invoice_no','stock_code','description','quantity','invoice_ts','unit_price','customer_id','country']
    typed = typed.withColumn('line_id', F.sha2(F.to_json(F.struct(*fields), {'ignoreNullFields':'false'}), 256))
    typed = typed.withColumn('failed_rules', F.filter(F.array(
        F.when(F.col('invoice_no').isNull() | (F.col('invoice_no') == ''), F.lit('invoice_required')),
        F.when(F.col('stock_code').isNull() | (F.col('stock_code') == ''), F.lit('stock_code_required')),
        F.when(F.col('invoice_ts').isNull(), F.lit('valid_invoice_date')),
        F.when(F.col('quantity').isNull() | (F.col('quantity') == 0), F.lit('nonzero_quantity')),
        F.when(F.col('unit_price').isNull() | (F.col('unit_price') < 0), F.lit('nonnegative_price')),
        F.when(F.col('country').isNull() | (F.col('country') == ''), F.lit('country_required')),
        F.when(F.col('source_file').isNull() | F.col('ingested_at').isNull(), F.lit('metadata_required'))), lambda x: x.isNotNull()))
    return typed

spark.sql(f'''CREATE TABLE IF NOT EXISTS {orders} (
 line_id STRING NOT NULL, invoice_no STRING NOT NULL, stock_code STRING NOT NULL,
 description STRING, quantity INT NOT NULL, invoice_ts TIMESTAMP NOT NULL,
 unit_price DECIMAL(18,2) NOT NULL, customer_id STRING, country STRING NOT NULL,
 ingest_batch STRING, source_file STRING NOT NULL, ingested_at TIMESTAMP NOT NULL,
 processed_at TIMESTAMP NOT NULL, batch_id STRING NOT NULL
) USING DELTA CLUSTER BY (invoice_ts, customer_id)''')
spark.sql(f'''CREATE TABLE IF NOT EXISTS {quarantine} (
 rejection_id STRING NOT NULL, source_file STRING, ingested_at TIMESTAMP,
 raw_record STRING, failed_rules ARRAY<STRING>, processed_at TIMESTAMP
) USING DELTA''')
