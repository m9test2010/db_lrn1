# Databricks notebook source
# MAGIC %run ./01_silver_design

# COMMAND ----------
# Customer country is the tracked attribute. Input is a latest observed snapshot,
# not CDC: intermediate changes between runs cannot be reconstructed.
scd1 = f'{silver}.customers_scd1'
scd2 = f'{silver}.customers_scd2'
spark.sql(f'''CREATE TABLE IF NOT EXISTS {scd1} (customer_id STRING NOT NULL, country STRING NOT NULL,
 observed_at TIMESTAMP NOT NULL, processed_at TIMESTAMP NOT NULL) USING DELTA''')
spark.sql(f'''CREATE TABLE IF NOT EXISTS {scd2} (customer_id STRING NOT NULL, country STRING NOT NULL,
 effective_from TIMESTAMP NOT NULL, effective_to TIMESTAMP, is_current BOOLEAN NOT NULL,
 processed_at TIMESTAMP NOT NULL) USING DELTA''')
w = Window.partitionBy('customer_id').orderBy(F.col('invoice_ts').desc(), F.col('country').asc())
snapshot = (spark.table(orders).filter(F.col('customer_id').isNotNull())
 .withColumn('_rn', F.row_number().over(w)).filter('_rn = 1')
 .select('customer_id','country', F.col('invoice_ts').alias('observed_at')))
# Avoid nondeterministic or backwards history: same timestamp with a different
# country is a conflict for an operator, not an arbitrary historical update.
current = spark.table(scd2).filter('is_current')
conflicts = (snapshot.alias('s').join(current.alias('t'), 'customer_id')
 .filter((F.col('s.country') != F.col('t.country')) & (F.col('s.observed_at') <= F.col('t.effective_from'))))
if conflicts.limit(1).count():
    raise ValueError('Conflicting or late customer snapshot; manual reconciliation required')
(DeltaTable.forName(spark, scd1).alias('t').merge(snapshot.alias('s'), 't.customer_id = s.customer_id')
 .whenMatchedUpdate(condition='s.observed_at > t.observed_at', set={'country':'s.country','observed_at':'s.observed_at','processed_at':'current_timestamp()'})
 .whenNotMatchedInsert(values={'customer_id':'s.customer_id','country':'s.country','observed_at':'s.observed_at','processed_at':'current_timestamp()'}).execute())
changed = (snapshot.alias('s').join(current.alias('t'), 'customer_id')
 .filter((F.col('s.country') != F.col('t.country')) & (F.col('s.observed_at') > F.col('t.effective_from')))
 .select('s.*'))
# One atomic MERGE closes changed current records and inserts their new versions.
staged = (snapshot.withColumn('merge_key', F.col('customer_id'))
 .unionByName(changed.withColumn('merge_key', F.lit(None).cast('string'))))
(DeltaTable.forName(spark, scd2).alias('t').merge(staged.alias('s'), 't.customer_id = s.merge_key AND t.is_current = true')
 .whenMatchedUpdate(condition='t.country <> s.country AND s.observed_at > t.effective_from',
   set={'effective_to':'s.observed_at','is_current':'false','processed_at':'current_timestamp()'})
 .whenNotMatchedInsert(values={'customer_id':'s.customer_id','country':'s.country','effective_from':'s.observed_at',
   'effective_to':'CAST(NULL AS TIMESTAMP)','is_current':'true','processed_at':'current_timestamp()'}).execute())
assert spark.table(scd2).groupBy('customer_id').agg(F.sum(F.col('is_current').cast('int')).alias('n')).filter('n != 1').limit(1).count() == 0
print('SCD1 and SCD2 snapshot applied')
