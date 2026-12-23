# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 3 / 06 — Table maintenance: OPTIMIZE, VACUUM, clustering, layout trade-offs
# MAGIC
# MAGIC Streaming MERGEs leave many small files and many Delta versions. This notebook shows, on `ochube_silver.orders`,
# MAGIC the before/after of the three maintenance primitives and compares the three data-layout strategies.
# MAGIC
# MAGIC | Operation | Fixes | Cost | How often |
# MAGIC |-----------|-------|------|-----------|
# MAGIC | `OPTIMIZE` | small files (bin-packing to ~1 GB); with clustering keys also data skipping | rewrite of affected files (incremental) | daily, or after big MERGE/streaming windows |
# MAGIC | `VACUUM` | stale files no longer referenced by the current version → storage cost | listing + deletes; **removes time travel** beyond retention | daily/weekly, retention ≥ 7 days |
# MAGIC | `ANALYZE TABLE` | column statistics for the CBO (joins, MERGE planning) | scan | after large loads |

# COMMAND ----------

# MAGIC %run ../LAB_2/config

# COMMAND ----------

dbutils.widgets.text("catalog", CATALOG, "Catalog")
dbutils.widgets.text("silver_schema", SILVER_SCHEMA, "Silver schema")
dbutils.widgets.text("table", "orders", "Table to maintain")
dbutils.widgets.text("vacuum_retention_hours", "168", "VACUUM RETAIN hours (>= 168 recommended)")
dbutils.widgets.dropdown("run_vacuum", "dry_run", ["dry_run", "execute", "skip"], "VACUUM mode")
dbutils.widgets.dropdown("run_layout_demo", "true", ["true", "false"], "Build partitioned / z-ordered demo copies")
dbutils.widgets.dropdown("drop_demo_tables", "true", ["true", "false"], "Drop demo copies at the end")

catalog = dbutils.widgets.get("catalog")
silver_schema = dbutils.widgets.get("silver_schema")
TABLE = f"{catalog}.{silver_schema}.{dbutils.widgets.get('table')}"
retention_hours = int(dbutils.widgets.get("vacuum_retention_hours"))
run_vacuum = dbutils.widgets.get("run_vacuum")
run_layout_demo = dbutils.widgets.get("run_layout_demo") == "true"
drop_demo_tables = dbutils.widgets.get("drop_demo_tables") == "true"

spark.sql(f"USE CATALOG {catalog}")
print("table:", TABLE)

# COMMAND ----------

from pyspark.sql import functions as F


def detail(table: str, label: str) -> dict:
    d = spark.sql(f"DESCRIBE DETAIL {table}").first().asDict()
    h = spark.sql(f"DESCRIBE HISTORY {table}").agg(F.count("*").alias("versions"), F.max("version").alias("last")).first()
    out = {"label": label, "numFiles": d["numFiles"], "sizeMB": round((d["sizeInBytes"] or 0) / 1024 / 1024, 2),
           "avgFileMB": round((d["sizeInBytes"] or 0) / 1024 / 1024 / max(d["numFiles"], 1), 3),
           "clusteringColumns": d.get("clusteringColumns"), "partitionColumns": d.get("partitionColumns"),
           "versions": h["versions"], "lastVersion": h["last"]}
    print(out)
    return out


snapshots = [detail(TABLE, "before")]

display(spark.sql(f"DESCRIBE HISTORY {TABLE}")
        .select("version", "timestamp", "operation", F.col("operationMetrics.numOutputRows").alias("rows_out"),
                F.col("operationMetrics.numTargetFilesAdded").alias("files_added"),
                F.col("operationMetrics.numTargetFilesRemoved").alias("files_removed"))
        .orderBy(F.desc("version")).limit(15))

# COMMAND ----------

# MAGIC %md
# MAGIC ## OPTIMIZE
# MAGIC
# MAGIC `silver.orders` was created with `CLUSTER BY (order_date, customer_id)` (Liquid Clustering), so a plain
# MAGIC `OPTIMIZE` both compacts small files **and** clusters data incrementally by those keys — `ZORDER BY` is not
# MAGIC allowed (and not needed) on a clustered table. `OPTIMIZE` is idempotent: a second run on an already optimized
# MAGIC table rewrites nothing.

# COMMAND ----------

opt = spark.sql(f"OPTIMIZE {TABLE}")
display(opt.select("metrics.numFilesAdded", "metrics.numFilesRemoved", "metrics.filesAdded.totalSize", "metrics.filesRemoved.totalSize"))
snapshots.append(detail(TABLE, "after OPTIMIZE"))

opt2 = spark.sql(f"OPTIMIZE {TABLE}").first()
print("second OPTIMIZE: filesAdded =", opt2["metrics"]["numFilesAdded"], "(expected 0)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Liquid Clustering vs ZORDER vs partitioning
# MAGIC
# MAGIC | | Hive-style partitioning (`PARTITIONED BY`) | `OPTIMIZE … ZORDER BY` | Liquid Clustering (`CLUSTER BY`) |
# MAGIC |---|---|---|---|
# MAGIC | What it is | one directory per partition value | multi-dimensional sort inside each partition during OPTIMIZE | incremental clustering of files by key ranges, no directories |
# MAGIC | Skipping | partition pruning only on the partition column | file statistics on z-ordered columns | file statistics on clustering columns |
# MAGIC | Cardinality | **low** only (date, country); high-cardinality ⇒ millions of tiny files | any, but best few columns | any, up to 4 columns |
# MAGIC | Changing keys | rewrite the table | rerun OPTIMIZE with new columns (full rewrite of data) | `ALTER TABLE … CLUSTER BY (…)`, applies to new data, old data on next OPTIMIZE |
# MAGIC | Incremental? | n/a | no — OPTIMIZE ZORDER re-sorts whole partitions | yes — only unclustered files are touched |
# MAGIC | Concurrency | partition-level conflicts | file-level conflicts | row-level concurrency with deletion vectors |
# MAGIC | Write cost | small files when partitions are many | none at write, high at OPTIMIZE | small; clustering at write for large writes |
# MAGIC | When to use | tables > 1 TB with a natural low-card filter, legacy readers | existing tables on DBR < 13.3 | **default for new Delta tables** on DBR 13.3+ |
# MAGIC
# MAGIC Rule of thumb for silver/gold: **Liquid Clustering on the 1–3 columns most used in filters/joins**
# MAGIC (here `order_date`, `customer_id`), no partitioning below ~1 TB, ZORDER only for legacy tables.

# COMMAND ----------

if run_layout_demo:
    PART = f"{TABLE}_demo_partitioned"
    ZORD = f"{TABLE}_demo_zorder"

    # Partitioned by order_date (low cardinality) -- fine; partitioning by customer_id would be the anti-pattern.
    spark.sql(f"DROP TABLE IF EXISTS {PART}")
    spark.table(TABLE).write.format("delta").partitionBy("order_date").saveAsTable(PART)
    snapshots.append(detail(PART, "demo: partitioned by order_date"))

    # Non-clustered copy + ZORDER
    spark.sql(f"DROP TABLE IF EXISTS {ZORD}")
    spark.table(TABLE).write.format("delta").saveAsTable(ZORD)
    snapshots.append(detail(ZORD, "demo: plain copy"))
    display(spark.sql(f"OPTIMIZE {ZORD} ZORDER BY (order_date, customer_id)").select("metrics.numFilesAdded", "metrics.numFilesRemoved"))
    snapshots.append(detail(ZORD, "demo: after ZORDER"))

    # Changing the clustering keys of the real table is a metadata operation
    spark.sql(f"ALTER TABLE {TABLE} CLUSTER BY (customer_id, order_date)")
    spark.sql(f"ALTER TABLE {TABLE} CLUSTER BY (order_date, customer_id)")  # and back
    print("clustering keys changed and restored without rewriting data")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data skipping in action
# MAGIC `EXPLAIN` / the query profile show *files pruned*; here a cheaper proxy — the number of files scanned for a
# MAGIC one-day, one-customer filter on each layout (via `input_file_name` distinct count, DBR ≤ 13; via `_metadata.file_path` later).

# COMMAND ----------

def files_scanned(table: str, where: str) -> int:
    return spark.table(table).filter(where).select(F.col("_metadata.file_path")).distinct().count()


probe = spark.table(TABLE).orderBy(F.desc("order_date")).select("order_date", "customer_id").first()
if probe is None:
    print("table is empty - run 02_silver_merge_pipeline first")
else:
    where = f"order_date = DATE'{probe['order_date']}' AND customer_id = '{probe['customer_id']}'"
    print("filter:", where)
    layouts = [("clustered (real)", TABLE)]
    if run_layout_demo:
        layouts += [("partitioned", f"{TABLE}_demo_partitioned"), ("zorder", f"{TABLE}_demo_zorder")]
    for name, t in layouts:
        total = spark.sql(f"DESCRIBE DETAIL {t}").first()["numFiles"]
        print(f"{name:<18} files read = {files_scanned(t, where)} of {total}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## VACUUM
# MAGIC
# MAGIC Deletes data files that are no longer referenced by any table version **older than the retention period**.
# MAGIC Safety notes:
# MAGIC * Default and recommended retention is **7 days (168 h)**: time travel, `RESTORE`, CDF reads and *running streams
# MAGIC   that started from an older snapshot* all need those files. Lower values require disabling
# MAGIC   `spark.databricks.delta.retentionDurationCheck.enabled` — do that only on scratch tables.
# MAGIC * `VACUUM … DRY RUN` lists what would be deleted; always run it first on a production table.
# MAGIC * VACUUM does not shrink the Delta log; `delta.logRetentionDuration` (default 30 days) controls that.
# MAGIC * Deletion vectors / `REORG TABLE … APPLY (PURGE)` produce files that VACUUM later removes — maintenance is a chain.

# COMMAND ----------

if run_vacuum != "skip":
    to_delete = spark.sql(f"VACUUM {TABLE} RETAIN {retention_hours} HOURS DRY RUN")
    n = to_delete.count()
    print(f"VACUUM DRY RUN: {n} files eligible for deletion (retention {retention_hours} h)")
    display(to_delete.limit(10))
    if run_vacuum == "execute":
        if retention_hours < 168:
            raise ValueError("retention < 168 h requires spark.databricks.delta.retentionDurationCheck.enabled=false; not doing that on a silver table")
        spark.sql(f"VACUUM {TABLE} RETAIN {retention_hours} HOURS")
        snapshots.append(detail(TABLE, "after VACUUM"))
        print("time travel now limited to versions newer than", retention_hours, "hours")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Statistics and auto-tuning properties

# COMMAND ----------

spark.sql(f"ANALYZE TABLE {TABLE} COMPUTE STATISTICS FOR COLUMNS order_id, customer_id, order_date, status")

props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {TABLE}").collect()}
for k in ["delta.autoOptimize.optimizeWrite", "delta.autoOptimize.autoCompact", "delta.enableChangeDataFeed",
          "delta.logRetentionDuration", "delta.deletedFileRetentionDuration", "delta.enableDeletionVectors", "clusteringColumns"]:
    print(f"{k:<40} {props.get(k, '<default>')}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Predictive optimization
# MAGIC
# MAGIC On Unity Catalog managed tables Databricks can run `OPTIMIZE`, `VACUUM` and `ANALYZE` for you, scheduled by
# MAGIC observed workload and cost/benefit (serverless compute, billed per use). It is enabled at account level and can be
# MAGIC toggled per catalog/schema:
# MAGIC
# MAGIC ```sql
# MAGIC ALTER SCHEMA dbr_retraining_ua6028_1.ochube_silver ENABLE PREDICTIVE OPTIMIZATION;
# MAGIC DESCRIBE SCHEMA EXTENDED dbr_retraining_ua6028_1.ochube_silver;   -- shows "Predictive Optimization: ENABLE (inherited)"
# MAGIC SELECT * FROM system.storage.predictive_optimization_operations_history WHERE schema_name = 'ochube_silver';
# MAGIC ```
# MAGIC With it enabled, the maintenance task in `07_silver_job.json` becomes optional (keep `ANALYZE` on hot join keys
# MAGIC and `DRY RUN` audits). Not available for external tables, tables with deletion vectors disabled by legacy readers,
# MAGIC or in workspaces without serverless.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Before / after

# COMMAND ----------

display(spark.createDataFrame(
    [{**s, "clusteringColumns": str(s["clusteringColumns"]), "partitionColumns": str(s["partitionColumns"])} for s in snapshots],
    "label STRING, numFiles LONG, sizeMB DOUBLE, avgFileMB DOUBLE, clusteringColumns STRING, partitionColumns STRING, versions LONG, lastVersion LONG",
))

display(spark.sql(f"DESCRIBE HISTORY {TABLE}")
        .select("version", "timestamp", "operation", "operationParameters",
                F.col("operationMetrics.numRemovedFiles").alias("files_removed"), F.col("operationMetrics.numAddedFiles").alias("files_added"))
        .orderBy(F.desc("version")).limit(8))

# COMMAND ----------

if run_layout_demo and drop_demo_tables:
    for t in (f"{TABLE}_demo_partitioned", f"{TABLE}_demo_zorder"):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    print("demo tables dropped")
