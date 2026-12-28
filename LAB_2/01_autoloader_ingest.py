# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 2 / 01 — Auto Loader ingestion into `ochube_bronze`
# MAGIC
# MAGIC Incrementally loads the files produced by `00_generate_files` with **Auto Loader** (`cloudFiles`):
# MAGIC
# MAGIC * `cloudFiles.schemaLocation` — where the inferred schema (and its evolution history) is persisted;
# MAGIC * `cloudFiles.schemaEvolutionMode` — `addNewColumns` (default, main table) and `rescue` (second table);
# MAGIC * metadata columns `source_file`, `ingested_at`, `load_date` (+ `file_modification_time`);
# MAGIC * `_rescued_data` observation (renamed / unknown columns, type mismatches);
# MAGIC * triggers `availableNow` / `once` / `processingTime`;
# MAGIC * per-batch statistics via a `StreamingQueryListener` and `query.recentProgress` / `lastProgress`.
# MAGIC
# MAGIC Input: daily CSV files of the UCI *Online Retail* datasets written by `00_generate_files` (see its header for the wave plan):
# MAGIC
# MAGIC | Wave | Header | Effect in `addNewColumns` | Effect in `rescue` |
# MAGIC |---|---|---|---|
# MAGIC | 1–2 | `InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,CustomerID,Country` | schema inferred (`Quantity INT`, `UnitPrice DOUBLE`, `CustomerID INT`, `InvoiceDate TIMESTAMP` via hint) | same |
# MAGIC | 3 | `Invoice,…,Price,Customer ID,…` (renames) | stream fails once, restarts, **3 new columns** `Invoice`, `Price`, `Customer_ID`; old ones NULL for these files | new names in `_rescued_data` |
# MAGIC | 4 | + `ingest_batch` | one more column | in `_rescued_data` |
# MAGIC | 5 | `Customer ID` as `17850.0` (every 3rd file), `Quantity` as `"1,200"` (every 5th) | values unparsable as INT → `_rescued_data` | same |
# MAGIC
# MAGIC Column names with spaces (`Customer ID`) are not valid Delta column names without column mapping, so the stream
# MAGIC replaces spaces by `_` (`normalize_columns`) — the rename is a no-op until the column appears after evolution.
# MAGIC
# MAGIC Run order for the demo: wave 1 → run this notebook → wave 2 → run → wave 3 (renames) → run → wave 4 (added column) → run → wave 5 (bad types) → run.
# MAGIC Running `00` with `wave=all` first and this notebook once is also fine — you will just see all effects in one go.

# COMMAND ----------

# MAGIC %run ./config

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("catalog", CATALOG, "Catalog")
dbutils.widgets.text("bronze_schema", BRONZE_SCHEMA, "Bronze schema")
dbutils.widgets.text("table", "orders_autoloader", "Bronze table (addNewColumns)")
dbutils.widgets.text("rescue_table", "orders_autoloader_rescue", "Bronze table (rescue mode)")
dbutils.widgets.text("base_path", BASE_PATH, "Storage base path (abfss://...)")
dbutils.widgets.text("landing_path", "landing/retail_org/orders", "Landing path (relative)")
dbutils.widgets.dropdown("file_format", "csv", ["csv", "json"], "File format (00 writes csv)")
dbutils.widgets.dropdown("trigger_mode", "availableNow", ["availableNow", "once", "processingTime"], "Trigger")
dbutils.widgets.text("processing_time", "10 seconds", "processingTime interval")
dbutils.widgets.text("run_seconds", "90", "processingTime: seconds to keep the stream running")
dbutils.widgets.text("max_files_per_trigger", "100", "cloudFiles.maxFilesPerTrigger")
dbutils.widgets.dropdown("run_rescue_demo", "true", ["true", "false"], "Also run rescue-mode stream")

catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")
table = dbutils.widgets.get("table")
rescue_table = dbutils.widgets.get("rescue_table")
base_path = dbutils.widgets.get("base_path").rstrip("/")
landing_path = dbutils.widgets.get("landing_path").strip("/")
file_format = dbutils.widgets.get("file_format")
trigger_mode = dbutils.widgets.get("trigger_mode")
processing_time = dbutils.widgets.get("processing_time")
run_seconds = int(dbutils.widgets.get("run_seconds"))
max_files_per_trigger = int(dbutils.widgets.get("max_files_per_trigger"))
run_rescue_demo = dbutils.widgets.get("run_rescue_demo") == "true"

root = base_path
landing_root = f"{root}/{landing_path}"


def table_paths(tbl: str) -> dict:
    """One checkpoint + one schema location per target table. Never share them between streams."""
    return {
        "fqn": f"{catalog}.{bronze_schema}.{tbl}",
        "checkpoint": f"{root}/_checkpoints/{bronze_schema}/{tbl}",
        "schema_location": f"{root}/_schemas/{bronze_schema}/{tbl}",
    }


main_t = table_paths(table)
rescue_t = table_paths(rescue_table)

spark.sql(f"USE CATALOG {catalog}")
ensure_schema(catalog, bronze_schema, root)

print(f"landing_root   = {landing_root}")
print(f"main table     = {main_t}")
print(f"rescue table   = {rescue_t}")
print(f"trigger        = {trigger_mode}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming statistics: `StreamingQueryListener`
# MAGIC
# MAGIC The listener receives one `QueryProgressEvent` per micro-batch. We keep the interesting numbers in a
# MAGIC Python list and show them as a DataFrame after the run. `numInputRows` is the number of rows read by the
# MAGIC `cloudFiles` source in that batch; Auto Loader additionally exposes backlog metrics
# MAGIC (`numFilesOutstanding`, `numBytesOutstanding`) in `sources[0].metrics`.
# MAGIC
# MAGIC *Files per batch* are not reported directly by the source, so we derive them from the table itself:
# MAGIC `current_timestamp()` is evaluated **once per micro-batch**, therefore `ingested_at` identifies the batch and
# MAGIC `COUNT(DISTINCT source_file)` per `ingested_at` gives files per batch.

# COMMAND ----------

from pyspark.sql.streaming import StreamingQueryListener


class BatchStatsListener(StreamingQueryListener):
    def __init__(self):
        self.progress_rows = []

    def onQueryStarted(self, event):
        print(f"[listener] started  name={event.name} id={event.id} runId={event.runId}")

    def onQueryProgress(self, event):
        p = event.progress
        src = p.sources[0] if p.sources else None
        metrics = (src.metrics or {}) if src is not None else {}
        row = {
            "query_name": p.name,
            "batch_id": p.batchId,
            "batch_ts": p.timestamp,
            "num_input_rows": p.numInputRows,
            "rows_per_sec": round(p.processedRowsPerSecond or 0.0, 1),
            "batch_duration_ms": (p.durationMs or {}).get("triggerExecution"),
            "files_outstanding": metrics.get("numFilesOutstanding"),
            "bytes_outstanding": metrics.get("numBytesOutstanding"),
        }
        self.progress_rows.append(row)
        print(f"[listener] batch={row['batch_id']} rows={row['num_input_rows']} "
              f"duration_ms={row['batch_duration_ms']} files_outstanding={row['files_outstanding']}")

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[listener] terminated id={event.id} exception={event.exception}")


# Re-registering on every notebook run would duplicate output; keep a single instance per SparkSession.
# Serverless / Spark Connect: the listener is executed on the server side, so its print() output and the
# in-memory `progress_rows` do not reach this notebook — the `recentProgress` cells below are the source of truth there.
if "lab2_listener" not in globals():
    lab2_listener = BatchStatsListener()
    spark.streams.addListener(lab2_listener)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream definition
# MAGIC
# MAGIC Notes on the options:
# MAGIC
# MAGIC * `cloudFiles.inferColumnTypes=true` — CSV/JSON are inferred as all-`STRING` by default; with this flag
# MAGIC   `Quantity`/`CustomerID` become `INT` and `UnitPrice`/`Price` `DOUBLE`, which is what makes the `17850.0` and
# MAGIC   `"1,200"` values of wave 5 land in `_rescued_data` instead of being silently accepted.
# MAGIC * `cloudFiles.schemaHints` — pin types you know better than inference (timestamps are never inferred): `InvoiceDate TIMESTAMP`.
# MAGIC * `rescuedDataColumn` — name of the rescue column; default `_rescued_data`, set explicitly for clarity.
# MAGIC * `cloudFiles.maxFilesPerTrigger` — caps files per micro-batch so that a ~200-file wave becomes several
# MAGIC   batches and the per-batch stats are meaningful (default is 1000).
# MAGIC * `normalize_columns` — `Customer ID` → `Customer_ID`; Delta rejects spaces in column names unless column mapping is on.
# MAGIC * Directory listing mode is used (default). For very large directories switch to file notification mode
# MAGIC   (`cloudFiles.useNotifications=true`, needs Event Grid / Queue permissions) — not needed for 1000 files.

# COMMAND ----------

from pyspark.sql import functions as F


def build_reader(schema_evolution_mode: str, schema_location: str):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.schemaEvolutionMode", schema_evolution_mode)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints", "InvoiceDate TIMESTAMP")
        .option("cloudFiles.maxFilesPerTrigger", max_files_per_trigger)
        .option("rescuedDataColumn", "_rescued_data")
        .option("header", "true")  # ignored for json
        .load(landing_root)
    )


def normalize_columns(df):
    """Spaces are not allowed in Delta column names (without column mapping): `Customer ID` -> `Customer_ID`."""
    for c in df.columns:
        if " " in c:
            df = df.withColumnRenamed(c, c.replace(" ", "_"))
    return df


def with_metadata(df):
    return (
        normalize_columns(df)
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("file_modification_time", F.col("_metadata.file_modification_time"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("load_date", F.current_date())
    )


def build_writer(df, target: dict, query_name: str):
    writer = (
        df.writeStream.format("delta")
        .option("checkpointLocation", target["checkpoint"])
        .option("mergeSchema", "true")  # lets the Delta sink accept columns added by Auto Loader
        .outputMode("append")
        .queryName(query_name)
    )
    if trigger_mode == "availableNow":
        writer = writer.trigger(availableNow=True)
    elif trigger_mode == "once":
        writer = writer.trigger(once=True)  # deprecated: ignores maxFilesPerTrigger, one huge batch
    else:
        writer = writer.trigger(processingTime=processing_time)
    return writer

# COMMAND ----------

# MAGIC %md
# MAGIC ## Running the stream, including the `addNewColumns` restart
# MAGIC
# MAGIC In `addNewColumns` mode Auto Loader does **not** evolve the schema silently: when a batch contains an
# MAGIC unknown column the query fails with `UnknownFieldException`, the new column is appended to the schema in
# MAGIC `schemaLocation`, and the query has to be **restarted**. A Databricks Job restarts the task automatically
# MAGIC (configure `max_retries`); in a notebook we emulate that with a small retry loop.

# COMMAND ----------

import time


def is_schema_evolution_failure(err: Exception) -> bool:
    msg = str(err)
    return "UnknownFieldException" in msg or "Encountered unknown field" in msg or "schema evolution" in msg.lower()


def run_until_done(start_query, max_restarts: int = 5):
    """start_query() -> StreamingQuery. Restarts the query on schema-evolution failures."""
    for attempt in range(1, max_restarts + 1):
        try:
            query = start_query()
            if trigger_mode in ("availableNow", "once"):
                query.awaitTermination()
            else:
                time.sleep(run_seconds)
                query.stop()
                query.awaitTermination()
            return query
        except Exception as err:
            if is_schema_evolution_failure(err):
                print(f"[attempt {attempt}] schema evolved -> restarting query. Cause: {str(err).splitlines()[0][:200]}")
                continue
            raise
    raise RuntimeError(f"Stream did not complete after {max_restarts} schema evolution attempts")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Main table — `schemaEvolutionMode = addNewColumns`

# COMMAND ----------

main_query = run_until_done(
    lambda: build_writer(with_metadata(build_reader("addNewColumns", main_t["schema_location"])),
                         main_t, f"autoloader_{table}").toTable(main_t["fqn"])
)

print("lastProgress:")
print(main_query.lastProgress)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Rescue table — `schemaEvolutionMode = rescue`
# MAGIC
# MAGIC In `rescue` mode the schema is **frozen** after the first inference: the stream never fails and never
# MAGIC evolves, every unknown column (wave 3 `Invoice`/`Price`/`Customer ID`, wave 4 `ingest_batch`) and every value that does not
# MAGIC match the inferred type is stored as JSON in `_rescued_data` together with `_file_path`.
# MAGIC Other modes for reference: `failOnNewColumns` (fail and do not update the schema, operator must act),
# MAGIC `none` (ignore new columns, no rescue column unless `rescuedDataColumn` is set).

# COMMAND ----------

if run_rescue_demo:
    rescue_query = run_until_done(
        lambda: build_writer(with_metadata(build_reader("rescue", rescue_t["schema_location"])),
                             rescue_t, f"autoloader_{rescue_table}").toTable(rescue_t["fqn"])
    )
    print(rescue_query.lastProgress)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming stats

# COMMAND ----------

PROGRESS_SCHEMA = (
    "query_name STRING, batch_id LONG, batch_ts STRING, num_input_rows LONG, rows_per_sec DOUBLE, "
    "batch_duration_ms LONG, files_outstanding STRING, bytes_outstanding STRING"
)

if lab2_listener.progress_rows:
    display(spark.createDataFrame(lab2_listener.progress_rows, PROGRESS_SCHEMA).orderBy("query_name", "batch_id"))
else:
    print("Listener collected no progress events (nothing new to ingest?)")

# COMMAND ----------

# MAGIC %md
# MAGIC `recentProgress` keeps the last ~100 progress objects of the query object itself (no listener needed):

# COMMAND ----------

import json

for p in main_query.recentProgress:
    src = p["sources"][0] if p.get("sources") else {}
    print(json.dumps({
        "batchId": p["batchId"],
        "numInputRows": p["numInputRows"],
        "triggerExecution_ms": p["durationMs"].get("triggerExecution"),
        "metrics": src.get("metrics"),
    }))

# COMMAND ----------

# MAGIC %md
# MAGIC Files and rows per micro-batch, derived from the bronze table (see the listener section for why `ingested_at` = batch):

# COMMAND ----------

display(
    spark.table(main_t["fqn"])
    .groupBy("ingested_at")
    .agg(F.countDistinct("source_file").alias("files"), F.count("*").alias("rows"))
    .orderBy("ingested_at")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Result inspection

# COMMAND ----------

main_df = spark.table(main_t["fqn"])
print("main schema:")
main_df.printSchema()


def count_not_null(df, column: str):
    """Columns appear only after the wave that introduces them, so guard against their absence."""
    if column in df.columns:
        return F.sum(F.col(column).isNotNull().cast("int")).alias(f"{column}_not_null")
    return F.lit(0).alias(f"{column}_not_null")


display(
    main_df
    .withColumn("wave", F.regexp_extract("source_file", r"(wave_\d+)", 1))
    .groupBy("wave")
    .agg(
        F.count("*").alias("rows"),
        F.countDistinct("source_file").alias("files"),
        count_not_null(main_df, "InvoiceNo"),
        count_not_null(main_df, "Invoice"),
        count_not_null(main_df, "UnitPrice"),
        count_not_null(main_df, "Price"),
        count_not_null(main_df, "CustomerID"),
        count_not_null(main_df, "Customer_ID"),
        count_not_null(main_df, "ingest_batch"),
        count_not_null(main_df, "_rescued_data"),
    )
    .orderBy("wave")
)

# COMMAND ----------

# MAGIC %md
# MAGIC `_rescued_data` in the **main** table — only type mismatches (wave 5), because new columns were absorbed by `addNewColumns`.
# MAGIC Expected shapes: `{"Customer ID":"17850.0","_file_path":…}` (every 3rd wave-5 file) and `{"Quantity":"1,200",…}` (every 5th, only rows with |Quantity| ≥ 1000):

# COMMAND ----------

rescued_main = spark.table(main_t["fqn"]).filter(F.col("_rescued_data").isNotNull())
display(
    rescued_main
    .select(*[c for c in ["InvoiceNo", "Invoice", "StockCode", "Quantity", "CustomerID", "Customer_ID"] if c in rescued_main.columns],
            "_rescued_data", "source_file")
    .limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC `_rescued_data` in the **rescue** table — renamed/added columns from waves 3–5 *and* type mismatches of wave 5.
# MAGIC Parsing it as `MAP<STRING,STRING>` is the robust way to get keys with spaces (`Customer ID`) back out in the silver layer:

# COMMAND ----------

if run_rescue_demo:
    print("rescue schema (frozen after wave 1):")
    spark.table(rescue_t["fqn"]).printSchema()

    rescued = (
        spark.table(rescue_t["fqn"])
        .withColumn("wave", F.regexp_extract("source_file", r"(wave_\d+)", 1))
        .withColumn("r", F.from_json("_rescued_data", "MAP<STRING,STRING>"))
    )
    display(
        rescued.groupBy("wave").agg(
            F.count("*").alias("rows"),
            F.sum(F.col("_rescued_data").isNotNull().cast("int")).alias("rescued_rows"),
            F.sum(F.col("r")["Invoice"].isNotNull().cast("int")).alias("rescued_Invoice"),
            F.sum(F.col("r")["Price"].isNotNull().cast("int")).alias("rescued_Price"),
            F.sum(F.col("r")["Customer ID"].isNotNull().cast("int")).alias("rescued_Customer_ID"),
            F.sum(F.col("r")["ingest_batch"].isNotNull().cast("int")).alias("rescued_ingest_batch"),
            F.sum(F.col("r")["Quantity"].isNotNull().cast("int")).alias("rescued_Quantity"),
        ).orderBy("wave")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup of running streams (processingTime mode only)
# MAGIC
# MAGIC `availableNow` / `once` queries stop themselves. If you experimented with `processingTime` and interrupted
# MAGIC the notebook, make sure nothing is left running before re-running (two streams on one checkpoint fail):

# COMMAND ----------

for q in spark.streams.active:
    print(f"active: {q.name} ({q.id})")
    if q.name and q.name.startswith("autoloader_"):
        q.stop()
        print(f"  stopped {q.name}")
