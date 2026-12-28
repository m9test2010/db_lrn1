# Databricks notebook source
# MAGIC %run ./01_silver_design

# COMMAND ----------
# A full snapshot is intentional: safe replay and no timestamp watermark gaps.
run_id = uuid.uuid4().hex
raw = spark.table(bronze)
prepared = clean(raw)
# Quarantine stores normalized fields and original rescue payload for diagnosis.
invalid = (prepared.filter(F.size('failed_rules') > 0)
    .withColumn('raw_record', F.to_json(F.struct(*[F.col(c) for c in prepared.columns]), {'ignoreNullFields':'false'}))
    .withColumn('rejection_id', F.sha2(F.col('raw_record'), 256))
    .withColumn('processed_at', F.current_timestamp())
    .select('rejection_id','source_file','ingested_at','raw_record','failed_rules','processed_at')
    .dropDuplicates(['rejection_id']))
(DeltaTable.forName(spark, quarantine).alias('t').merge(invalid.alias('s'), 't.rejection_id = s.rejection_id')
 .whenNotMatchedInsertAll().execute())
valid = prepared.filter(F.size('failed_rules') == 0)
w = Window.partitionBy('line_id').orderBy(F.col('ingested_at').asc(), F.col('source_file').asc())
source = (valid.withColumn('_rn', F.row_number().over(w)).filter('_rn = 1')
    .withColumn('processed_at', F.current_timestamp()).withColumn('batch_id', F.lit(run_id))
    .select('line_id','invoice_no','stock_code','description','quantity','invoice_ts','unit_price',
            'customer_id','country','ingest_batch','source_file','ingested_at','processed_at','batch_id'))
# Immutable line fingerprint: changed business attributes become a new line.
(DeltaTable.forName(spark, orders).alias('t').merge(source.alias('s'), 't.line_id = s.line_id')
 .whenNotMatchedInsertAll().execute())
assert spark.table(orders).groupBy('line_id').count().filter('count > 1').limit(1).count() == 0
print('Silver rows:', spark.table(orders).count(), 'quarantined:', spark.table(quarantine).count())
