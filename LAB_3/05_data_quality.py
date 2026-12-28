# Databricks notebook source
# MAGIC %run ./01_silver_design

# COMMAND ----------
df = spark.table(orders)
checks = {
 'duplicate_line_id': df.groupBy('line_id').count().filter('count > 1').count(),
 'invalid_required_or_values': df.filter('invoice_no IS NULL OR stock_code IS NULL OR invoice_ts IS NULL OR quantity IS NULL OR quantity = 0 OR unit_price IS NULL OR unit_price < 0 OR country IS NULL').count(),
 'empty_quarantine_rules': spark.table(quarantine).filter('failed_rules IS NULL OR size(failed_rules) = 0').count(),
}
print('Data quality violations:', checks)
if any(checks.values()):
    raise ValueError(f'Data quality failed: {checks}')
print('Customer IDs may be absent; negative quantities represent returns and remain valid.')
