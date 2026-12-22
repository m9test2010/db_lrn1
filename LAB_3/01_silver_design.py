# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 3 / 01 — Silver layer design
# MAGIC
# MAGIC Bronze (Lab 1–2) keeps data *as received*: strings, duplicates, rescued columns, one row per file line /
# MAGIC event. Silver is the first **trusted** layer: typed, deduplicated, constrained, one row per business key.
# MAGIC
# MAGIC This notebook
# MAGIC 1. declares the silver tables with explicit DDL (comments, `NOT NULL`, `CHECK` constraints, table properties);
# MAGIC 2. defines the reusable transformation functions (cleaning, dedup, metadata, record hash) that
# MAGIC    `02_silver_merge_pipeline`, `03_scd_merge` and `05_data_quality` import with `%run ./01_silver_design`;
# MAGIC 3. shows the rules on a sample of bronze data (`run_demo=true`).
# MAGIC
# MAGIC | Silver table | Source (bronze) | Business key | Event time for dedup |
# MAGIC |--------------|-----------------|--------------|----------------------|
# MAGIC | `ochube_silver.orders` | `orders_autoloader` (Lab 2 Auto Loader) | `order_id` | `order_ts`, then `ingested_at` |
# MAGIC | `ochube_silver.order_events` | `events` (Lab 2 Event Hub) | `event_id` | `event_ts`, then `enqueued_at` |
# MAGIC | `ochube_silver.customers` | `customers` (Lab 1) | `customer_id` | `ingested_at` (SCD1, see `03`) |
# MAGIC | `ochube_silver.dim_customers` | `customers` (Lab 1) | `customer_id` + `effective_from` | SCD2, see `03` |
# MAGIC
# MAGIC **Metadata columns** present on every silver table:
# MAGIC `ingested_at` (bronze arrival), `processed_at` (silver write), `source_file` (file path or `eventhub:<name>/<partition>/<offset>`),
# MAGIC `batch_id` (micro-batch id or run id), `record_hash` (SHA-256 of the business columns — change detection and idempotent MERGE).

# COMMAND ----------

# MAGIC %run ../LAB_2/config

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters
# MAGIC Defaults come from `LAB_2/config.py` (catalog `dbr_retraining_ua6028_1`, storage base
# MAGIC `abfss://unity-catalog@datalakeua6028dbx1.dfs.core.windows.net/ochube`) — rename there, not here.

# COMMAND ----------

dbutils.widgets.text("catalog", CATALOG, "Catalog")
dbutils.widgets.text("bronze_schema", BRONZE_SCHEMA, "Bronze schema")
dbutils.widgets.text("silver_schema", SILVER_SCHEMA, "Silver schema")
dbutils.widgets.text("gold_schema", GOLD_SCHEMA, "Gold schema")
dbutils.widgets.text("base_path", BASE_PATH, "Storage base path (abfss://...)")
dbutils.widgets.dropdown("run_demo", "true", ["true", "false"], "Show rules on bronze sample")

catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")
silver_schema = dbutils.widgets.get("silver_schema")
gold_schema = dbutils.widgets.get("gold_schema")
base_path = dbutils.widgets.get("base_path").rstrip("/")
run_demo = dbutils.widgets.get("run_demo") == "true"

root = base_path
bronze = f"{catalog}.{bronze_schema}"
silver = f"{catalog}.{silver_schema}"
gold = f"{catalog}.{gold_schema}"

spark.sql(f"USE CATALOG {catalog}")
for s in (bronze_schema, silver_schema, gold_schema):
    ensure_schema(catalog, s, root)  # CREATE SCHEMA IF NOT EXISTS ... MANAGED LOCATION <base>/<schema>, with fallback

print(f"bronze={bronze}  silver={silver}  gold={gold}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## DDL
# MAGIC
# MAGIC Why explicit DDL instead of `saveAsTable` from a DataFrame:
# MAGIC * column comments and `NOT NULL` are part of the table contract and show up in Catalog Explorer;
# MAGIC * `CHECK` constraints are enforced by Delta on **every** write (`DeltaInvariantViolationException`), not only by our code;
# MAGIC * types are decided by the designer (`DECIMAL(12,2)` for money, not the `DOUBLE` that inference produced).
# MAGIC
# MAGIC Constraints are added with `ALTER TABLE … ADD CONSTRAINT IF NOT EXISTS`-style guards (Delta has no `IF NOT EXISTS`,
# MAGIC so we check `TBLPROPERTIES` first) to keep the notebook idempotent.

# COMMAND ----------

SILVER_TABLE_PROPERTIES = """
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true',
  'delta.enableChangeDataFeed'       = 'true',
  'quality'                          = 'silver'
)
"""

DDL = {
    f"{silver}.orders": f"""
        CREATE TABLE IF NOT EXISTS {silver}.orders (
          order_id        STRING        NOT NULL COMMENT 'Business key, UUID from the source system',
          customer_id     STRING        NOT NULL COMMENT 'FK to silver.customers',
          product_id      STRING        NOT NULL,
          order_ts        TIMESTAMP     NOT NULL COMMENT 'Order time (event time), UTC',
          order_date      DATE          NOT NULL COMMENT 'order_ts truncated to day, used for clustering',
          quantity        INT           NOT NULL COMMENT 'Units ordered, 1..1000',
          unit_price      DECIMAL(12,2) NOT NULL COMMENT 'unit_price (waves 1-3) or price (waves 4-5) in bronze',
          total_amount    DECIMAL(14,2) NOT NULL COMMENT 'quantity * unit_price',
          country         STRING        NOT NULL COMMENT 'ISO-3166 alpha-2, upper case',
          status          STRING        NOT NULL COMMENT 'created|paid|shipped|delivered|cancelled',
          payment_method  STRING                 COMMENT 'NULL for files produced before the column existed',
          ingested_at     TIMESTAMP     NOT NULL COMMENT 'Bronze ingestion time',
          processed_at    TIMESTAMP     NOT NULL COMMENT 'Silver MERGE time',
          source_file     STRING        NOT NULL,
          batch_id        STRING        NOT NULL COMMENT 'Streaming micro-batch id or batch run id',
          record_hash     STRING        NOT NULL COMMENT 'SHA-256 over business columns'
        )
        USING DELTA
        CLUSTER BY (order_date, customer_id)
        COMMENT 'Deduplicated, typed retail orders. One row per order_id (latest state).'
        {SILVER_TABLE_PROPERTIES}
    """,
    f"{silver}.order_events": f"""
        CREATE TABLE IF NOT EXISTS {silver}.order_events (
          event_id        STRING        NOT NULL COMMENT 'Business key from the producer envelope',
          event_type      STRING        NOT NULL,
          event_ts        TIMESTAMP     NOT NULL COMMENT 'Producer time (event time)',
          enqueued_at     TIMESTAMP     NOT NULL COMMENT 'Event Hub enqueued time',
          order_id        STRING        NOT NULL,
          customer_id     STRING        NOT NULL,
          product_id      STRING,
          quantity        INT,
          amount          DECIMAL(14,2),
          currency        STRING,
          country         STRING,
          source          STRING        NOT NULL COMMENT 'synthetic | wikipedia',
          ingested_at     TIMESTAMP     NOT NULL,
          processed_at    TIMESTAMP     NOT NULL,
          source_file     STRING        NOT NULL COMMENT 'eventhub:<hub>/<partition>/<offset>',
          batch_id        STRING        NOT NULL,
          record_hash     STRING        NOT NULL
        )
        USING DELTA
        CLUSTER BY (event_ts, order_id)
        COMMENT 'Parsed retail order events (synthetic source only). One row per event_id.'
        {SILVER_TABLE_PROPERTIES}
    """,
    f"{silver}.customers": f"""
        CREATE TABLE IF NOT EXISTS {silver}.customers (
          customer_id     STRING    NOT NULL COMMENT 'Business key',
          customer_name   STRING    NOT NULL,
          state           STRING,
          city            STRING,
          postcode        STRING,
          street          STRING,
          region          STRING,
          district        STRING,
          loyalty_segment INT,
          units_purchased INT,
          lon             DOUBLE,
          lat             DOUBLE,
          ingested_at     TIMESTAMP NOT NULL,
          processed_at    TIMESTAMP NOT NULL,
          source_file     STRING    NOT NULL,
          batch_id        STRING    NOT NULL,
          record_hash     STRING    NOT NULL
        )
        USING DELTA
        COMMENT 'SCD Type 1 customers: current attributes only, overwritten in place.'
        {SILVER_TABLE_PROPERTIES}
    """,
    f"{silver}.dim_customers": f"""
        CREATE TABLE IF NOT EXISTS {silver}.dim_customers (
          customer_sk     STRING    NOT NULL COMMENT 'Surrogate key = sha2(customer_id || effective_from)',
          customer_id     STRING    NOT NULL COMMENT 'Business key',
          customer_name   STRING    NOT NULL,
          state           STRING,
          city            STRING,
          postcode        STRING,
          street          STRING,
          region          STRING,
          district        STRING,
          loyalty_segment INT,
          units_purchased INT,
          lon             DOUBLE,
          lat             DOUBLE,
          effective_from  TIMESTAMP NOT NULL COMMENT 'Version valid from (inclusive)',
          effective_to    TIMESTAMP          COMMENT 'Version valid to (exclusive); NULL = open',
          is_current      BOOLEAN   NOT NULL,
          ingested_at     TIMESTAMP NOT NULL,
          processed_at    TIMESTAMP NOT NULL,
          source_file     STRING    NOT NULL,
          batch_id        STRING    NOT NULL,
          record_hash     STRING    NOT NULL COMMENT 'Hash of tracked attributes; differs => new version'
        )
        USING DELTA
        COMMENT 'SCD Type 2 customer dimension: full attribute history.'
        {SILVER_TABLE_PROPERTIES}
    """,
}

CHECK_CONSTRAINTS = {
    f"{silver}.orders": {
        "orders_quantity_range": "quantity > 0 AND quantity <= 1000",
        "orders_unit_price_positive": "unit_price > 0",
        "orders_status_domain": "status IN ('created','paid','shipped','delivered','cancelled')",
        "orders_country_iso2": "country RLIKE '^[A-Z]{2}$'",
        "orders_ts_not_future": "order_ts <= processed_at",
    },
    f"{silver}.order_events": {
        "events_amount_non_negative": "amount IS NULL OR amount >= 0",
        "events_type_domain": "event_type IN ('order_created','order_paid','order_shipped','order_delivered','order_cancelled')",
    },
    f"{silver}.dim_customers": {
        "dim_customers_validity": "effective_to IS NULL OR effective_to > effective_from",
        "dim_customers_current_open": "NOT is_current OR effective_to IS NULL",
    },
}


def existing_constraints(table: str) -> set:
    props = spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
    return {r["key"].replace("delta.constraints.", "") for r in props if r["key"].startswith("delta.constraints.")}


def create_silver_tables() -> None:
    for table, ddl in DDL.items():
        spark.sql(ddl)
        present = existing_constraints(table)
        for name, expr in CHECK_CONSTRAINTS.get(table, {}).items():
            if name not in present:
                spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT {name} CHECK ({expr})")
        print(f"ok {table}  constraints={sorted(existing_constraints(table))}")


create_silver_tables()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformation rules (shared functions)
# MAGIC
# MAGIC **Cleaning**: trim strings, normalise case for codes, cast to the declared types with *safe* casts
# MAGIC (`try_cast` returns NULL instead of failing), coalesce renamed columns (`price` vs `unit_price`),
# MAGIC drop rows whose required keys are NULL after cleaning (they go to quarantine in `05`).
# MAGIC
# MAGIC **Dedup**: `row_number()` over the business key ordered by event time **desc**, then bronze arrival **desc**
# MAGIC — "latest state wins". Applied inside every batch *and* in the MERGE condition via `record_hash`.
# MAGIC
# MAGIC **Record hash**: SHA-256 of the business columns in a fixed order with NULL → `''`; metadata columns are
# MAGIC excluded so a re-ingest of the same data produces the same hash (that is what makes re-runs idempotent).

# COMMAND ----------

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

ORDER_BUSINESS_COLS = ["order_id", "customer_id", "product_id", "order_ts", "quantity", "unit_price",
                       "country", "status", "payment_method"]
EVENT_BUSINESS_COLS = ["event_id", "event_type", "event_ts", "order_id", "customer_id", "product_id",
                       "quantity", "amount", "currency", "country", "source"]
CUSTOMER_ATTR_COLS = ["customer_name", "state", "city", "postcode", "street", "region", "district",
                      "loyalty_segment", "units_purchased", "lon", "lat"]
CUSTOMER_BUSINESS_COLS = ["customer_id"] + CUSTOMER_ATTR_COLS


def record_hash(cols: list[str]):
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols]), 256)


def col_or_null(df: DataFrame, name: str, dtype: str = "string"):
    """Bronze schemas evolve (Lab 2): reference a column that may not exist yet."""
    return F.col(name) if name in df.columns else F.lit(None).cast(dtype)


def dedupe_latest(df: DataFrame, key_cols: list[str], order_cols: list[str]) -> DataFrame:
    """Keep one row per business key: the one with the latest event time, ties broken by latest arrival."""
    w = Window.partitionBy(*key_cols).orderBy(*[F.col(c).desc_nulls_last() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def add_silver_metadata(df: DataFrame, batch_id, business_cols: list[str]) -> DataFrame:
    return (
        df.withColumn("processed_at", F.current_timestamp())
        .withColumn("batch_id", F.lit(str(batch_id)))
        .withColumn("record_hash", record_hash(business_cols))
    )


def clean_orders(bronze_df: DataFrame) -> DataFrame:
    df = (
        bronze_df
        .select(
            F.trim("order_id").alias("order_id"),
            F.upper(F.trim("customer_id")).alias("customer_id"),
            F.upper(F.trim("product_id")).alias("product_id"),
            F.coalesce(F.col("order_ts").cast("timestamp"), F.try_to_timestamp(F.col("order_ts").cast("string"))).alias("order_ts"),
            F.expr("try_cast(quantity AS INT)").alias("quantity"),
            F.coalesce(col_or_null(bronze_df, "price", "double"), col_or_null(bronze_df, "unit_price", "double"))
             .cast("decimal(12,2)").alias("unit_price"),
            F.upper(F.trim("country")).alias("country"),
            F.lower(F.trim("status")).alias("status"),
            F.lower(F.trim(col_or_null(bronze_df, "payment_method"))).alias("payment_method"),
            F.col("ingested_at"),
            F.col("source_file"),
        )
        .withColumn("payment_method", F.when(F.col("payment_method") == "", None).otherwise(F.col("payment_method")))
        .withColumn("order_date", F.to_date("order_ts"))
        .withColumn("total_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(14,2)"))
    )
    return dedupe_latest(df, ["order_id"], ["order_ts", "ingested_at"])


def orders_required_ok(df: DataFrame):
    """Rows violating these would be rejected by NOT NULL / CHECK; 05 routes them to quarantine instead."""
    return (
        F.col("order_id").isNotNull() & F.col("customer_id").isNotNull() & F.col("product_id").isNotNull()
        & F.col("order_ts").isNotNull() & F.col("quantity").isNotNull() & F.col("unit_price").isNotNull()
        & F.col("country").isNotNull() & F.col("status").isNotNull()
    )


ORDER_PAYLOAD_DDL = "order_id STRING, customer_id STRING, product_id STRING, quantity INT, amount DOUBLE, currency STRING, country STRING"


def clean_events(bronze_df: DataFrame) -> DataFrame:
    df = (
        bronze_df
        .filter((F.col("source") == "synthetic") & F.col("is_valid"))
        .withColumn("p", F.from_json("payload", ORDER_PAYLOAD_DDL))
        .select(
            F.trim("event_id").alias("event_id"),
            F.lower(F.trim("event_type")).alias("event_type"),
            F.col("event_ts").cast("timestamp").alias("event_ts"),
            F.col("enqueued_at").cast("timestamp").alias("enqueued_at"),
            F.trim("p.order_id").alias("order_id"),
            F.upper(F.trim("p.customer_id")).alias("customer_id"),
            F.upper(F.trim("p.product_id")).alias("product_id"),
            F.col("p.quantity").alias("quantity"),
            F.col("p.amount").cast("decimal(14,2)").alias("amount"),
            F.upper(F.trim("p.currency")).alias("currency"),
            F.upper(F.trim("p.country")).alias("country"),
            F.col("source"),
            F.col("ingested_at"),
            F.concat_ws("/", F.concat(F.lit("eventhub:"), F.col("eventhub_name")),
                        F.col("kafka_partition").cast("string"), F.col("kafka_offset").cast("string")).alias("source_file"),
        )
    )
    return dedupe_latest(df, ["event_id"], ["event_ts", "enqueued_at", "ingested_at"])


def events_required_ok(df: DataFrame):
    return (F.col("event_id").isNotNull() & F.col("event_type").isNotNull() & F.col("event_ts").isNotNull()
            & F.col("enqueued_at").isNotNull() & F.col("order_id").isNotNull() & F.col("customer_id").isNotNull())


def clean_customers(bronze_df: DataFrame) -> DataFrame:
    """Lab 1 customers (retail_org dataset). Columns missing in bronze are filled with NULL."""
    int_cols = {"loyalty_segment", "units_purchased"}
    double_cols = {"lon", "lat"}
    selected = [F.upper(F.trim("customer_id")).alias("customer_id")]
    for c in CUSTOMER_ATTR_COLS:
        src = col_or_null(bronze_df, c)
        if c in int_cols:
            selected.append(F.expr(f"try_cast({c} AS INT)").alias(c) if c in bronze_df.columns else F.lit(None).cast("int").alias(c))
        elif c in double_cols:
            selected.append(F.expr(f"try_cast({c} AS DOUBLE)").alias(c) if c in bronze_df.columns else F.lit(None).cast("double").alias(c))
        else:
            selected.append(F.nullif(F.trim(src), F.lit("")).alias(c))
    selected += [F.col("ingested_at"), F.col("source_file")]
    df = bronze_df.select(*selected).filter(F.col("customer_id").isNotNull() & F.col("customer_name").isNotNull())
    return dedupe_latest(df, ["customer_id"], ["ingested_at"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Demo on bronze data

# COMMAND ----------

if run_demo:
    bronze_orders = spark.table(f"{bronze}.orders_autoloader")
    print(f"bronze orders: {bronze_orders.count()} rows")
    cleaned = add_silver_metadata(clean_orders(bronze_orders), "demo", ORDER_BUSINESS_COLS)
    print(f"after clean+dedup: {cleaned.count()} rows, required-cols OK: {cleaned.filter(orders_required_ok(cleaned)).count()}")
    display(cleaned.limit(10))

    # Dedup illustrated: same order_id twice with different status/arrival -> only the latest survives
    w = Window.partitionBy("order_id").orderBy(F.col("order_ts").desc(), F.col("ingested_at").desc())
    base = bronze_orders.orderBy("order_id").limit(3)
    dup_demo = (
        base
        .unionByName(base.withColumn("status", F.lit("shipped"))
                     .withColumn("ingested_at", F.col("ingested_at") + F.expr("INTERVAL 1 HOUR")))
        .withColumn("rn", F.row_number().over(w))
        .select("order_id", "status", "order_ts", "ingested_at", "rn")
        .orderBy("order_id", "rn")
    )
    display(dup_demo)

# COMMAND ----------

if run_demo and spark.catalog.tableExists(f"{bronze}.events"):
    bronze_events = spark.table(f"{bronze}.events")
    ev = add_silver_metadata(clean_events(bronze_events), "demo", EVENT_BUSINESS_COLS)
    print(f"bronze events: {bronze_events.count()}  -> silver candidates: {ev.count()}")
    display(ev.limit(10))

# COMMAND ----------

if run_demo and spark.catalog.tableExists(f"{bronze}.customers"):
    bronze_customers = spark.table(f"{bronze}.customers")
    print("bronze customers columns:", bronze_customers.columns)
    cu = add_silver_metadata(clean_customers(bronze_customers), "demo", CUSTOMER_BUSINESS_COLS)
    print(f"bronze customers: {bronze_customers.count()} -> cleaned: {cu.count()}")
    display(cu.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resulting contracts

# COMMAND ----------

if run_demo:
    for t in DDL:
        print(f"== {t}")
        display(spark.sql(f"DESCRIBE TABLE EXTENDED {t}").filter("col_name <> '' AND col_name NOT LIKE '#%'"))
