# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 3 / 02 — Incremental bronze → silver pipeline (MERGE INTO)
# MAGIC
# MAGIC Two interchangeable incremental mechanisms, same MERGE logic:
# MAGIC
# MAGIC | `mode` | How "new data" is found | State | Best for |
# MAGIC |--------|-------------------------|-------|----------|
# MAGIC | `stream` | `readStream.table(bronze)` + `foreachBatch`, `Trigger.AvailableNow` | streaming checkpoint (Delta table version) | default; exactly-once source tracking for free |
# MAGIC | `batch` | `WHERE ingested_at > <high-watermark>` | a row per pipeline in `ochube_silver._pipeline_watermarks` | plain SQL warehouses, ad-hoc backfills |
# MAGIC
# MAGIC **Idempotency** comes from the MERGE itself, not from the state: the source is deduplicated per batch,
# MAGIC the match condition uses the business key, and an UPDATE fires only when `record_hash` differs and the
# MAGIC source is not older than the target. Feeding the same rows again therefore produces
# MAGIC `numTargetRowsInserted = 0, numTargetRowsUpdated = 0` — the notebook proves it by running twice
# MAGIC (and, with `force_reprocess=true`, by replaying *all* bronze rows through MERGE).

# COMMAND ----------

# MAGIC %run ./01_silver_design $run_demo=false

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters
# MAGIC `01_silver_design` ran with its default widget values (catalog / schemas) — keep them in sync with the ones below.

# COMMAND ----------

dbutils.widgets.dropdown("mode", "stream", ["stream", "batch"], "Incremental mode")
dbutils.widgets.multiselect("pipelines", "orders", ["orders", "order_events"], "Pipelines to run")
dbutils.widgets.dropdown("force_reprocess", "false", ["false", "true"], "Replay all bronze rows (fresh checkpoint / watermark reset)")
dbutils.widgets.dropdown("run_twice", "true", ["true", "false"], "Run a second time to prove idempotency")

mode = dbutils.widgets.get("mode")
pipelines = [p for p in dbutils.widgets.get("pipelines").split(",") if p]
force_reprocess = dbutils.widgets.get("force_reprocess") == "true"
run_twice = dbutils.widgets.get("run_twice") == "true"

WATERMARK_TABLE = f"{silver}._pipeline_watermarks"
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {WATERMARK_TABLE} (
    pipeline STRING NOT NULL, watermark TIMESTAMP, batch_id STRING, rows_processed LONG, updated_at TIMESTAMP
  ) USING DELTA COMMENT 'High-watermark per batch-mode pipeline (max bronze ingested_at processed)'
""")

PIPELINES = {
    "orders": {
        "source": f"{bronze}.orders_autoloader",
        "target": f"{silver}.orders",
        "key": "order_id",
        "event_time": "order_ts",
        "clean": clean_orders,
        "required_ok": orders_required_ok,
        "business_cols": ORDER_BUSINESS_COLS,
        "checkpoint": f"{root}/_checkpoints/{silver_schema}/orders",
    },
    "order_events": {
        "source": f"{bronze}.events",
        "target": f"{silver}.order_events",
        "key": "event_id",
        "event_time": "event_ts",
        "clean": clean_events,
        "required_ok": events_required_ok,
        "business_cols": EVENT_BUSINESS_COLS,
        "checkpoint": f"{root}/_checkpoints/{silver_schema}/order_events",
    },
}
print(f"mode={mode} pipelines={pipelines} force_reprocess={force_reprocess}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE
# MAGIC
# MAGIC * `whenMatchedUpdateAll(condition)` — update only when something changed (`record_hash`) **and** the incoming
# MAGIC   row is not older than the stored one (late-arriving old state must not regress a newer one).
# MAGIC * `whenNotMatchedInsertAll()` — new business keys.
# MAGIC * No `whenNotMatchedBySourceDelete`: bronze is append-only, silver never deletes from an incremental batch.
# MAGIC * Source is deduplicated *before* MERGE: Delta rejects a MERGE in which two source rows match one target row.
# MAGIC * `operationMetrics` of the resulting Delta commit are collected to show what the batch really did.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F


def merge_upsert(cfg: dict, batch_df, batch_id) -> dict:
    cleaned = cfg["clean"](batch_df)
    rejected = cleaned.filter(~cfg["required_ok"](cleaned))
    n_rejected = rejected.count()
    source = add_silver_metadata(cleaned.filter(cfg["required_ok"](cleaned)), batch_id, cfg["business_cols"])
    key, ts = cfg["key"], cfg["event_time"]

    (
        DeltaTable.forName(spark, cfg["target"]).alias("t")
        .merge(source.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedUpdateAll(condition=f"t.record_hash <> s.record_hash AND s.{ts} >= t.{ts}")
        .whenNotMatchedInsertAll()
        .execute()
    )

    last = spark.sql(f"DESCRIBE HISTORY {cfg['target']} LIMIT 1").first()
    m = last["operationMetrics"] or {}
    stats = {
        "pipeline": cfg["target"].split(".")[-1], "batch_id": str(batch_id), "delta_version": last["version"],
        "operation": last["operation"], "source_rows": m.get("numSourceRows"),
        "inserted": m.get("numTargetRowsInserted"), "updated": m.get("numTargetRowsUpdated"),
        "rejected_required_null": n_rejected,
    }
    print(stats)
    return stats

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mode `stream`: `foreachBatch` over a streaming read of the bronze table
# MAGIC
# MAGIC * `skipChangeCommits=true` — bronze is append-only, but Lab 2 `02_checkpoint_reload` may `TRUNCATE` it; without
# MAGIC   this option the stream would fail on a non-append commit. New files appended after a truncate are still picked up.
# MAGIC * `foreachBatch` is called **at least once** per `batch_id`; because the body is a hash-conditioned MERGE,
# MAGIC   a repeated call is harmless (see README, semantics section).

# COMMAND ----------

import uuid

run_stats: list[dict] = []


def current_version(table: str) -> int:
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]


def merge_stats_since(table: str, version: int) -> list[dict]:
    """Stats are read back from the Delta log rather than returned from foreachBatch: on shared-access
    clusters the batch function runs in a separate process and cannot mutate driver-side Python objects."""
    rows = (
        spark.sql(f"DESCRIBE HISTORY {table}")
        .filter((F.col("version") > version) & (F.col("operation") == "MERGE"))
        .orderBy("version").collect()
    )
    return [{
        "pipeline": table.split(".")[-1], "batch_id": (r["operationParameters"] or {}).get("epochId") or "stream",
        "delta_version": r["version"], "operation": r["operation"],
        "source_rows": r["operationMetrics"].get("numSourceRows"),
        "inserted": r["operationMetrics"].get("numTargetRowsInserted"),
        "updated": r["operationMetrics"].get("numTargetRowsUpdated"),
        "rejected_required_null": None,
    } for r in rows]


def run_stream(cfg: dict, replay: bool) -> None:
    checkpoint = cfg["checkpoint"] + (f"/_replay_{uuid.uuid4().hex[:8]}" if replay else "")
    v0 = current_version(cfg["target"])
    query = (
        spark.readStream.option("skipChangeCommits", "true").table(cfg["source"])
        .writeStream.foreachBatch(lambda df, bid: merge_upsert(cfg, df, bid))
        .option("checkpointLocation", checkpoint)
        .queryName(f"silver_{cfg['target'].split('.')[-1]}")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    stats = merge_stats_since(cfg["target"], v0)
    if not stats:
        stats = [{"pipeline": cfg["target"].split(".")[-1], "batch_id": "stream", "delta_version": None,
                  "operation": "NOOP", "source_rows": "0", "inserted": "0", "updated": "0", "rejected_required_null": None}]
    run_stats.extend(stats)
    if replay:
        dbutils.fs.rm(checkpoint, recurse=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mode `batch`: high-watermark on bronze `ingested_at`
# MAGIC
# MAGIC `ingested_at` is assigned once per bronze micro-batch and all rows of that batch commit atomically, so
# MAGIC `ingested_at > watermark` can never split a batch. The watermark is advanced **after** the MERGE succeeded;
# MAGIC if the notebook dies between the two, the next run re-merges the same rows with zero effect.

# COMMAND ----------

def get_watermark(pipeline: str):
    row = spark.table(WATERMARK_TABLE).filter(F.col("pipeline") == pipeline).first()
    return row["watermark"] if row else None


def set_watermark(pipeline: str, wm, batch_id: str, rows: int) -> None:
    upd = spark.createDataFrame([(pipeline, wm, batch_id, rows)], "pipeline STRING, watermark TIMESTAMP, batch_id STRING, rows_processed LONG") \
        .withColumn("updated_at", F.current_timestamp())
    (
        DeltaTable.forName(spark, WATERMARK_TABLE).alias("t")
        .merge(upd.alias("s"), "t.pipeline = s.pipeline")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    )


def run_batch(cfg: dict, replay: bool) -> None:
    name = cfg["target"].split(".")[-1]
    wm = None if replay else get_watermark(name)
    batch_id = f"batch-{uuid.uuid4().hex[:8]}"
    src = spark.table(cfg["source"])
    if wm is not None:
        src = src.filter(F.col("ingested_at") > F.lit(wm))
    n = src.count()
    print(f"[{name}] watermark={wm} -> {n} bronze rows to process")
    if n == 0:
        run_stats.append({"pipeline": name, "batch_id": batch_id, "delta_version": None, "operation": "NOOP",
                          "source_rows": "0", "inserted": "0", "updated": "0", "rejected_required_null": 0})
        return
    run_stats.append(merge_upsert(cfg, src, batch_id))
    new_wm = src.agg(F.max("ingested_at")).first()[0]
    if not replay:
        set_watermark(name, new_wm, batch_id, n)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run #1

# COMMAND ----------

def run_pipeline(replay: bool = False) -> None:
    for p in pipelines:
        cfg = PIPELINES[p]
        if not spark.catalog.tableExists(cfg["source"]):
            print(f"skip {p}: bronze table {cfg['source']} does not exist yet")
            continue
        (run_stream if mode == "stream" else run_batch)(cfg, replay)


def snapshot(label: str) -> dict:
    out = {"label": label}
    for p in pipelines:
        t, k = PIPELINES[p]["target"], PIPELINES[p]["key"]
        df = spark.table(t)
        out[f"{p}_rows"] = df.count()
        out[f"{p}_dup_keys"] = df.groupBy(k).count().filter("count > 1").count()
    print(out)
    return out


before = snapshot("before run 1")
run_pipeline(replay=force_reprocess)
after_1 = snapshot("after run 1")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run #2 — nothing new, and even a forced replay changes nothing

# COMMAND ----------

if run_twice:
    run_pipeline(replay=False)
    after_2 = snapshot("after run 2 (incremental: no new bronze data)")

    run_pipeline(replay=True)
    after_3 = snapshot("after run 3 (forced replay of all bronze rows through MERGE)")

    for p in pipelines:
        assert after_1[f"{p}_rows"] == after_2[f"{p}_rows"] == after_3[f"{p}_rows"], f"{p}: row count changed on re-run"
        assert after_3[f"{p}_dup_keys"] == 0, f"{p}: duplicate business keys"
    print("idempotency OK: re-run and replay produced identical row counts and 0 duplicate keys")

# COMMAND ----------

# MAGIC %md
# MAGIC ## What each MERGE did
# MAGIC Expect: run 1 inserts, later runs `inserted = updated = 0` (replay rows are all matched with equal hash).

# COMMAND ----------

display(spark.createDataFrame(
    run_stats,
    "pipeline STRING, batch_id STRING, delta_version LONG, operation STRING, source_rows STRING, "
    "inserted STRING, updated STRING, rejected_required_null LONG",
))

# COMMAND ----------

for p in pipelines:
    t = PIPELINES[p]["target"]
    display(
        spark.sql(f"DESCRIBE HISTORY {t}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics.numSourceRows").alias("source_rows"),
                F.col("operationMetrics.numTargetRowsInserted").alias("inserted"),
                F.col("operationMetrics.numTargetRowsUpdated").alias("updated"))
        .orderBy(F.desc("version")).limit(10)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resulting silver tables

# COMMAND ----------

if "orders" in pipelines:
    display(spark.table(f"{silver}.orders").groupBy("status", "payment_method").agg(
        F.count("*").alias("orders"), F.sum("total_amount").alias("revenue")).orderBy("status", "payment_method"))

if "order_events" in pipelines and spark.catalog.tableExists(f"{bronze}.events"):
    display(spark.table(f"{silver}.order_events").groupBy("event_type").count().orderBy("event_type"))
