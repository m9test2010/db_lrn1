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
# MAGIC The three must be treated as **one unit**.
# MAGIC
# MAGIC **Why is `schemaLocation` separate from the checkpoint?** They have different life cycles and owners: the checkpoint
# MAGIC belongs to exactly *one* query (progress, RocksDB file list, query id) and is never shared, while the schema is a
# MAGIC property of the *source directory* — several queries (e.g. the `addNewColumns` and a `rescue` stream, or a
# MAGIC `foreachBatch` variant) may read it read-only, and you can reset the schema (re-infer) without losing ingestion
# MAGIC progress, or reset progress without losing the evolved schema. Auto Loader stores the schema history as
# MAGIC `_schemas/0,1,2…` so every evolution step is auditable.
# MAGIC
# MAGIC Reload modes in this notebook:
# MAGIC
# MAGIC * `keep` — stop and restart with the same checkpoint: nothing is reprocessed (idempotent restart).
# MAGIC * `reset_checkpoint_only` — delete the checkpoint, keep schema + table: **shows the duplicate problem**.
# MAGIC * `full_reload` — stop, drop/truncate the table, delete checkpoint **and** schema location, re-run: clean state.
# MAGIC * `backfill` — keep everything, force a **full directory listing** (`cloudFiles.useIncrementalListing=false`) to
# MAGIC   pick up files an incremental listing might have skipped. (`cloudFiles.backfillInterval` is the equivalent for
# MAGIC   *file notification* mode, where notifications can be lost; it has no effect in directory listing mode, which this lab uses.)
# MAGIC
# MAGIC Duplicates are measured as **files ingested more than once**: a file re-ingested after a checkpoint reset gets a
# MAGIC second `ingested_at`, so `COUNT(DISTINCT ingested_at) > 1 GROUP BY source_file` is the signal. (The Online Retail
# MAGIC data itself contains ~5 000 exact duplicate *lines* inside files — a silver-layer question, not a checkpoint one.)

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
    """Row count, distinct files, files ingested more than once — the three numbers that tell the reload story."""
    if not table_exists():
        s = {"label": label, "rows": 0, "files": 0, "files_ingested_twice": 0, "delta_version": None}
    else:
        df = spark.table(fqn)
        dups = (df.groupBy("source_file").agg(F.countDistinct("ingested_at").alias("n"))
                  .filter("n > 1").count())
        version = spark.sql(f"DESCRIBE HISTORY {fqn}").agg(F.max("version")).first()[0]
        s = {"label": label, "rows": df.count(), "files": df.select("source_file").distinct().count(),
             "files_ingested_twice": dups, "delta_version": version}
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
        .option("cloudFiles.schemaHints", "InvoiceDate TIMESTAMP")
        .option("cloudFiles.maxFilesPerTrigger", max_files_per_trigger)
        .option("rescuedDataColumn", "_rescued_data")
        .option("header", "true")
    )
    for k, v in (extra_reader_options or {}).items():
        reader = reader.option(k, v)

    df = reader.load(landing_root)
    for c in df.columns:  # `Customer ID` -> `Customer_ID` (Delta forbids spaces without column mapping)
        if " " in c:
            df = df.withColumnRenamed(c, c.replace(" ", "_"))
    df = (
        df.withColumn("source_file", F.col("_metadata.file_path"))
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
    print("EXPECT: every landing file is re-ingested and appended -> files_ingested_twice > 0, rows doubled.")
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
    # Directory-listing mode: Auto Loader normally lists incrementally (only lexically newer paths). A full listing
    # re-scans the whole directory and reconciles it with the RocksDB file log -> files that slipped through are
    # ingested, everything already known is skipped. State is kept, nothing is duplicated.
    # (File-notification mode has `cloudFiles.backfillInterval` for the same purpose; not applicable here.)
    print("backfill: keeping state, forcing a full directory listing (cloudFiles.useIncrementalListing=false)")
    extra_options["cloudFiles.useIncrementalListing"] = "false"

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

SNAPSHOT_SCHEMA = ("label STRING, rows LONG, files LONG, files_ingested_twice LONG, delta_version LONG, "
                   "checkpoint_exists BOOLEAN, schema_location_exists BOOLEAN")
display(spark.createDataFrame([before, after], SNAPSHOT_SCHEMA))

if reload_mode in ("keep", "backfill"):
    assert after["rows"] >= before["rows"], f"{reload_mode} must never lose rows"
    assert after["files_ingested_twice"] == before["files_ingested_twice"], f"{reload_mode} must not re-ingest known files"
    print(f"{reload_mode}: rows only grew by genuinely new files (0 if landing unchanged) -> idempotent restart OK")
elif reload_mode == "reset_checkpoint_only":
    print(f"reset_checkpoint_only: files ingested twice = {after['files_ingested_twice']} of {after['files']} (expected: all). "
          "Fix: full_reload, or an idempotent sink (foreachBatch MERGE / txnAppId, below).")
elif reload_mode == "full_reload":
    assert after["files_ingested_twice"] == 0, "full reload must not ingest any file twice"
    print("full_reload: clean table, every file exactly once, schema re-inferred (check printSchema below)")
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
# MAGIC    requires a new checkpoint, hence a full reload. Rate limits (`maxFilesPerTrigger`) and trigger type can change freely.
# MAGIC 3. **Schema location after `full_reload`** is re-inferred from *current* files. Auto Loader samples the
# MAGIC    first files it lists (lexically: `wave_01/…` first), so the result usually equals the wave-1 schema again and
# MAGIC    `Invoice`/`Price`/`Customer_ID`/`ingest_batch` are re-added through evolution during the reload — watch the restarts.
# MAGIC 4. **Reloading only part of the data**: use `cloudFiles.includeExistingFiles=false` on a fresh checkpoint
# MAGIC    to start from "now", or `modifiedAfter` / `pathGlobFilter` to pick a window; full history reload is only
# MAGIC    needed when the bronze table itself is broken.
# MAGIC 5. **Idempotent writes without a reload** — two mechanisms, both in the snippet below:
# MAGIC    * Delta **`txnAppId` + `txnVersion`** on the batch write: the Delta log remembers the highest version per app id and
# MAGIC      silently skips a write with a version it has already seen. Use `txnVersion = batch_id`; **a new checkpoint must come
# MAGIC      with a new `txnAppId`**, otherwise batch ids restart at 0 and legitimate writes are skipped.
# MAGIC    * **insert-only `MERGE`** on a row key: protects against duplicates even across checkpoints/app ids, at the price
# MAGIC      of a join per batch.
# MAGIC 6. **`cloudFiles.allowOverwrites=true`** if the same file name can be re-uploaded with new content;
# MAGIC    by default a known path is never re-read, even when its content changed.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Optional: idempotent sink with `foreachBatch` (`txnAppId`/`txnVersion` + insert-only `MERGE`)
# MAGIC Shown, not executed by default (`RUN_MERGE_DEMO`) — writes to a separate table `orders_autoloader_merge`.
# MAGIC
# MAGIC The Online Retail rows have no natural key (several lines per invoice, and the raw data contains exact duplicate
# MAGIC lines), so the row key is a hash of the *source file path + the full line*. That also collapses the raw duplicates —
# MAGIC a deliberate data-quality decision that belongs to the silver layer (Lab 3), documented here because MERGE forces it.
# MAGIC
# MAGIC `foreachBatch` rules applied: handle empty batches (`isEmpty()`), `cache()` the batch DataFrame because it is used
# MAGIC twice (count + merge), `txnAppId`/`txnVersion = batch_id` set for the session so the replayed batch is a no-op for Delta,
# MAGIC no local retry loop — a failed batch is re-run by the stream / the Job.

# COMMAND ----------

from delta.tables import DeltaTable

RUN_MERGE_DEMO = False

if RUN_MERGE_DEMO:
    merge_fqn = f"{catalog}.{bronze_schema}.{table}_merge"
    merge_checkpoint = f"{root}/_checkpoints/{bronze_schema}/{table}_merge"
    TXN_APP_ID = f"lab2-{table}_merge-v1"  # bump the suffix whenever merge_checkpoint is recreated

    def upsert_batch(batch_df, batch_id: int):
        if batch_df.isEmpty():
            print(f"batch {batch_id}: empty")
            return
        # Session-level txn identity: applies to *every* Delta write in this batch, including the MERGE
        # (the per-write options `txnAppId`/`txnVersion` exist too, but DataFrame-option form does not cover MERGE).
        spark.conf.set("spark.databricks.delta.write.txnAppId", TXN_APP_ID)
        spark.conf.set("spark.databricks.delta.write.txnVersion", str(batch_id))
        key_cols = [c for c in batch_df.columns if c not in ("ingested_at", "load_date", "file_modification_time")]
        deduped = (
            batch_df.withColumn("row_key", F.sha2(F.concat_ws("\u0001", *[F.col(c).cast("string") for c in key_cols]), 256))
            .dropDuplicates(["row_key"])
            .cache()
        )
        try:
            if not spark.catalog.tableExists(merge_fqn):
                deduped.write.format("delta").saveAsTable(merge_fqn)
            else:
                (
                    DeltaTable.forName(spark, merge_fqn).alias("t")
                    .merge(deduped.alias("s"), "t.row_key = s.row_key")
                    .whenNotMatchedInsertAll()
                    .execute()
                )
            print(f"batch {batch_id}: {deduped.count()} distinct rows merged")
        finally:
            deduped.unpersist()

    src = spark.readStream.format("cloudFiles") \
        .option("cloudFiles.format", file_format) \
        .option("cloudFiles.schemaLocation", schema_location) \
        .option("cloudFiles.inferColumnTypes", "true") \
        .option("cloudFiles.schemaHints", "InvoiceDate TIMESTAMP") \
        .option("header", "true") \
        .load(landing_root)
    for c in src.columns:
        if " " in c:
            src = src.withColumnRenamed(c, c.replace(" ", "_"))
    src = (
        src.withColumn("source_file", F.col("_metadata.file_path"))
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
    print("duplicate row_keys:", spark.table(merge_fqn).groupBy("row_key").count().filter("count > 1").count())
