# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 2 / 02 — Checkpoints: safe restart vs. full reload
# MAGIC
# MAGIC What lives where, for an Auto Loader → Delta stream:
# MAGIC
# MAGIC | Location | Contents | If deleted |
# MAGIC |----------|----------|------------|
# MAGIC | `checkpointLocation` | offsets/commits log, **RocksDB with every file path already ingested**, stream id | every file in landing counts as *new* → full re-ingest, duplicates unless the table is reset too |
# MAGIC | `cloudFiles.schemaLocation` | `_schemas/0,1,2…` — inferred schema + evolution history | schema is re-inferred from a sample of files (may differ from the evolved one!) |
# MAGIC | Delta table | the data + `_delta_log` | data gone; the stream still thinks files are processed |
# MAGIC
# MAGIC The three must be treated as **one unit**. Reload modes in this notebook:
# MAGIC
# MAGIC * `keep` — stop and restart with the same checkpoint: nothing is reprocessed (idempotent restart).
# MAGIC * `reset_checkpoint_only` — delete the checkpoint, keep schema + table: **shows the duplicate problem**.
# MAGIC * `full_reload` — stop, drop/truncate the table, delete checkpoint **and** schema location, re-run: clean state.
# MAGIC * `backfill` — keep everything, add `cloudFiles.backfillInterval` for a one-off consistency check of missed files.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("catalog", "dbr_retraining_ua6028", "Catalog")
dbutils.widgets.text("bronze_schema", "ochube_bronze", "Bronze schema")
dbutils.widgets.text("table", "orders_autoloader", "Bronze table")
dbutils.widgets.text("storage_account", "datalakeua6028dbx", "Storage account")
dbutils.widgets.text("container", "ochube", "Container")
dbutils.widgets.text("landing_path", "landing/retail_org/orders", "Landing path (relative)")
dbutils.widgets.dropdown("file_format", "csv", ["csv", "json"], "File format")
dbutils.widgets.dropdown("reload_mode", "keep", ["keep", "reset_checkpoint_only", "full_reload", "backfill"], "Reload mode")
dbutils.widgets.dropdown("table_reset", "truncate", ["truncate", "drop"], "full_reload: how to reset the table")
dbutils.widgets.text("max_files_per_trigger", "250", "cloudFiles.maxFilesPerTrigger")

catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")
table = dbutils.widgets.get("table")
storage_account = dbutils.widgets.get("storage_account")
container = dbutils.widgets.get("container")
landing_path = dbutils.widgets.get("landing_path").strip("/")
file_format = dbutils.widgets.get("file_format")
reload_mode = dbutils.widgets.get("reload_mode")
table_reset = dbutils.widgets.get("table_reset")
max_files_per_trigger = int(dbutils.widgets.get("max_files_per_trigger"))

root = f"abfss://{container}@{storage_account}.dfs.core.windows.net"
landing_root = f"{root}/{landing_path}"
fqn = f"{catalog}.{bronze_schema}.{table}"
checkpoint = f"{root}/_checkpoints/{bronze_schema}/{table}"
schema_location = f"{root}/_schemas/{bronze_schema}/{table}"
query_name = f"autoloader_{table}"

spark.sql(f"USE CATALOG {catalog}")
print(f"table={fqn}\ncheckpoint={checkpoint}\nschema_location={schema_location}\nreload_mode={reload_mode}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helpers

# COMMAND ----------

from pyspark.sql import functions as F


def path_exists(path: str) -> bool:
    try:
        dbutils.fs.ls(path)
        return True
    except Exception as err:  # java.io.FileNotFoundException surfaces as a generic Py4J exception
        if "FileNotFound" in str(err) or "does not exist" in str(err):
            return False
        raise


def table_exists() -> bool:
    return spark.catalog.tableExists(fqn)


def snapshot(label: str) -> dict:
    """Row count, distinct files, duplicate order_ids — the three numbers that tell the reload story."""
    if not table_exists():
        s = {"label": label, "rows": 0, "files": 0, "duplicate_order_ids": 0, "delta_version": None}
    else:
        df = spark.table(fqn)
        dups = df.groupBy("order_id").count().filter("count > 1").count()
        version = spark.sql(f"DESCRIBE HISTORY {fqn}").agg(F.max("version")).first()[0]
        s = {"label": label, "rows": df.count(), "files": df.select("source_file").distinct().count(),
             "duplicate_order_ids": dups, "delta_version": version}
    s["checkpoint_exists"] = path_exists(checkpoint)
    s["schema_location_exists"] = path_exists(schema_location)
    print(s)
    return s


def stop_stream(name: str) -> None:
    """Step 1 of any reload: never touch a checkpoint while a query is writing to it."""
    stopped = 0
    for q in spark.streams.active:
        if q.name == name:
            print(f"stopping {q.name} ({q.id}) ...")
            q.stop()
            q.awaitTermination()
            stopped += 1
    print(f"stopped {stopped} query(ies); checkpoint is free")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream definition (same as `01`, availableNow)

# COMMAND ----------

def run_ingest(extra_reader_options: dict | None = None):
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints", "order_ts TIMESTAMP")
        .option("cloudFiles.maxFilesPerTrigger", max_files_per_trigger)
        .option("rescuedDataColumn", "_rescued_data")
        .option("header", "true")
    )
    for k, v in (extra_reader_options or {}).items():
        reader = reader.option(k, v)

    df = (
        reader.load(landing_root)
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("file_modification_time", F.col("_metadata.file_modification_time"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("load_date", F.current_date())
    )

    for attempt in range(1, 6):  # restart loop for addNewColumns, same as in 01
        q = (
            df.writeStream.format("delta")
            .option("checkpointLocation", checkpoint)
            .option("mergeSchema", "true")
            .outputMode("append")
            .queryName(query_name)
            .trigger(availableNow=True)
            .toTable(fqn)
        )
        try:
            q.awaitTermination()
            return q
        except Exception as err:
            if "UnknownFieldException" in str(err) or "Encountered unknown field" in str(err):
                print(f"[attempt {attempt}] schema evolved, restarting")
                continue
            raise
    raise RuntimeError("stream kept failing on schema evolution after 5 restarts")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — state before, stop the stream

# COMMAND ----------

before = snapshot("before")
stop_stream(query_name)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — apply the chosen reload mode

# COMMAND ----------

extra_options = {}

if reload_mode == "keep":
    print("keep: nothing deleted. Restart will only pick up files not yet in the checkpoint's RocksDB.")

elif reload_mode == "reset_checkpoint_only":
    print("reset_checkpoint_only: deleting checkpoint, keeping schema location and table.")
    print("EXPECT: every landing file is re-ingested and appended -> duplicate_order_ids > 0.")
    dbutils.fs.rm(checkpoint, recurse=True)

elif reload_mode == "full_reload":
    print(f"full_reload: {table_reset} table, delete checkpoint and schema location, then re-ingest from scratch.")
    if table_exists():
        if table_reset == "drop":
            spark.sql(f"DROP TABLE {fqn}")
        else:
            # TRUNCATE keeps grants, comments, table properties and the Delta history (time travel / RESTORE still work).
            spark.sql(f"TRUNCATE TABLE {fqn}")
    dbutils.fs.rm(checkpoint, recurse=True)
    dbutils.fs.rm(schema_location, recurse=True)

elif reload_mode == "backfill":
    # Directory listing can miss files in rare eventual-consistency cases; backfillInterval schedules
    # periodic full listings that are reconciled against the checkpoint. Keeps checkpoint & table.
    print("backfill: keeping state, enabling cloudFiles.backfillInterval = 1 day")
    extra_options["cloudFiles.backfillInterval"] = "1 day"

snapshot("after reset, before re-run")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 — re-run the stream

# COMMAND ----------

q = run_ingest(extra_options)
print(q.lastProgress)
after = snapshot("after re-run")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 — verify

# COMMAND ----------

SNAPSHOT_SCHEMA = ("label STRING, rows LONG, files LONG, duplicate_order_ids LONG, delta_version LONG, "
                   "checkpoint_exists BOOLEAN, schema_location_exists BOOLEAN")
display(spark.createDataFrame([before, after], SNAPSHOT_SCHEMA))

if reload_mode == "keep":
    assert after["rows"] == before["rows"] or after["rows"] > before["rows"], "keep must never lose rows"
    print("keep: rows only grew by genuinely new files (0 if landing unchanged) -> idempotent restart OK")
elif reload_mode == "reset_checkpoint_only":
    print(f"reset_checkpoint_only: duplicates = {after['duplicate_order_ids']} (expected > 0). "
          "Fix: full_reload, or dedupe in silver / MERGE in foreachBatch.")
elif reload_mode == "full_reload":
    assert after["duplicate_order_ids"] == 0, "full reload must produce no duplicates"
    print("full_reload: clean table, 0 duplicates, schema re-inferred (check printSchema below)")
    spark.table(fqn).printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Delta history shows each micro-batch as one commit (`STREAMING UPDATE`) and the reset as `TRUNCATE`:

# COMMAND ----------

display(
    spark.sql(f"DESCRIBE HISTORY {fqn}")
    .select("version", "timestamp", "operation", "operationParameters.queryId", "operationMetrics.numOutputRows")
    .orderBy(F.desc("version"))
    .limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Idempotency notes
# MAGIC
# MAGIC 1. **Restart is idempotent, reset is not.** Structured Streaming guarantees exactly-once *within one
# MAGIC    checkpoint lineage*: the Delta sink stores `(queryId, epochId)` in each commit and skips a micro-batch
# MAGIC    that was already committed. A new checkpoint = a new `queryId` = the sink no longer recognises old commits.
# MAGIC 2. **Changing the query** (new filter, new columns, another source path) on the same checkpoint is only
# MAGIC    allowed for a subset of changes — a different source type or a changed number of stateful operators
# MAGIC    requires a new checkpoint, hence a full reload.
# MAGIC 3. **Schema location after `full_reload`** is re-inferred from *current* files. Auto Loader samples the
# MAGIC    first files it lists, so after a reload the schema may already contain `payment_method` and `price` — that
# MAGIC    is why wave statistics look different after a full reload compared to the incremental run.
# MAGIC 4. **Reloading only part of the data**: use `cloudFiles.includeExistingFiles=false` on a fresh checkpoint
# MAGIC    to start from "now", or `modifiedAfter` / `pathGlobFilter` to pick a window; full history reload is only
# MAGIC    needed when the bronze table itself is broken.
# MAGIC 5. **Idempotent writes without a reload**: put the sink into `foreachBatch` and `MERGE` on `order_id`
# MAGIC    (or write with `txnAppId`/`txnVersion` options). Then a checkpoint reset re-reads files but does not
# MAGIC    duplicate rows — see the snippet below.
# MAGIC 6. **`cloudFiles.allowOverwrites=true`** if the same file name can be re-uploaded with new content;
# MAGIC    by default a known path is never re-read, even when its content changed.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Optional: idempotent sink with `foreachBatch` + `MERGE`
# MAGIC Shown, not executed by default — it writes to a separate table `orders_autoloader_merge`.

# COMMAND ----------

from delta.tables import DeltaTable

RUN_MERGE_DEMO = False

if RUN_MERGE_DEMO:
    merge_fqn = f"{catalog}.{bronze_schema}.{table}_merge"
    merge_checkpoint = f"{root}/_checkpoints/{bronze_schema}/{table}_merge"

    def upsert_batch(batch_df, batch_id: int):
        deduped = batch_df.dropDuplicates(["order_id"])
        if not spark.catalog.tableExists(merge_fqn):
            deduped.write.format("delta").saveAsTable(merge_fqn)
            return
        (
            DeltaTable.forName(spark, merge_fqn).alias("t")
            .merge(deduped.alias("s"), "t.order_id = s.order_id")
            .whenNotMatchedInsertAll()
            .execute()
        )
        print(f"batch {batch_id}: merged {deduped.count()} rows")

    src = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.schemaLocation", schema_location)  # schema can be shared read-only, checkpoint cannot
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .load(landing_root)
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("load_date", F.current_date())
    )
    (
        src.writeStream.foreachBatch(upsert_batch)
        .option("checkpointLocation", merge_checkpoint)
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )
    print(spark.table(merge_fqn).groupBy("order_id").count().filter("count > 1").count(), "duplicates")
