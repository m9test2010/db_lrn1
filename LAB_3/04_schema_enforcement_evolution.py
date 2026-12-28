# Databricks notebook source
# MAGIC %run ./01_silver_design

# COMMAND ----------
# Isolated demonstration; the production Silver contract remains explicit.
table = f'{silver}.schema_evolution_demo'
spark.sql(f'CREATE TABLE IF NOT EXISTS {table} (id INT, amount INT) USING DELTA')
base = spark.createDataFrame([(1, 10, 'wave_04')], 'id INT, amount INT, ingest_batch STRING')
try:
    base.write.format('delta').mode('append').saveAsTable(table)
except Exception as e:
    if not any(x in str(e).lower() for x in ('schema', 'column')):
        raise
    print('Expected schema enforcement rejection:', str(e)[:300])
else:
    # Subsequent runs have already evolved this isolated table.
    print('Schema already evolved; rejection demonstration applies on first run')
base.write.format('delta').mode('append').option('mergeSchema', 'true').saveAsTable(table)
# Enable type widening explicitly; support depends on runtime / Delta protocol.
spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
spark.sql(f'ALTER TABLE {table} ALTER COLUMN amount TYPE BIGINT')
spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
if 'ingest_batch' in spark.table(table).columns:
    spark.sql(f'ALTER TABLE {table} RENAME COLUMN ingest_batch TO source_batch')
if 'source_batch' in spark.table(table).columns:
    spark.sql(f'ALTER TABLE {table} DROP COLUMN source_batch')
print('Schema after widening, rename, and drop:')
spark.table(table).printSchema()
# autoMerge is session-wide and can silently accept unrelated changes. It is
# intentionally not enabled: use reviewed migrations and per-write mergeSchema.
