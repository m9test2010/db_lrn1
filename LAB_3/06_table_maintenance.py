# Databricks notebook source
# MAGIC %run ./01_silver_design

# COMMAND ----------
dbutils.widgets.dropdown('vacuum_mode', 'dry_run', ['dry_run', 'execute', 'skip'])
mode = dbutils.widgets.get('vacuum_mode')
for table in [orders, quarantine, f'{silver}.customers_scd1', f'{silver}.customers_scd2']:
    spark.sql(f'OPTIMIZE {table}')
    if mode == 'dry_run':
        display(spark.sql(f'VACUUM {table} RETAIN 168 HOURS DRY RUN'))
    elif mode == 'execute':
        spark.sql(f'VACUUM {table} RETAIN 168 HOURS')
