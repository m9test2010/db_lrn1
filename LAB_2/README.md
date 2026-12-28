# LAB 2 — Incremental & streaming ingestion on Azure Databricks

Builds on Lab 1, now in the course's new workspace (see *Workspace & configuration* below): catalog
`dbr_retraining_ua6028_1`, schemas `ochube_bronze` / `ochube_silver` / `ochube_gold` (created on demand), storage
base `abfss://unity-catalog@datalakeua6028dbx1.dfs.core.windows.net/ochube/`, serverless compute.

Lab 2 adds two bronze ingestion paths:

| Path | Source | Target | Notebook |
|------|--------|--------|----------|
| files | 1,003 daily CSV files (UCI *Online Retail*) in `landing/retail_org/orders/` | `ochube_bronze.orders_autoloader_full` and `orders_autoloader_rescue_full` | `01_autoloader_ingest` |
| events | `ochube-telemetry` Azure Event Hub (Kafka endpoint) | `ochube_bronze.events` | `04_eventhub_consumer` |

All notebooks are plain `.py` sources in Databricks notebook format (`# COMMAND ----------`, `# MAGIC %md`).
Clone the repo as a Git folder (*Workspace → Users → ochube@softserve.academy → Create → Git folder*, branch `lab2`)
— the notebooks then live under `/Workspace/Users/ochube@softserve.academy/db_lrn1/LAB_2/`. Every notebook starts
with `%run ./config` and is parameterised through widgets. The notebook defaults in `config.py` may differ from the
values used for the completed run below, so pass the explicit widget values when reproducing it.

## Verified run

| Wave | Files | Rows | Observed result |
|------|------:|-----:|-----------------|
| `wave_01` | 206 | 209,029 | Initial inferred schema |
| `wave_02` | 210 | 222,644 | Incremental load with the existing schema |
| `wave_03` | 214 | 217,062 | `Invoice`, `Price`, and `Customer_ID` added after the stream was restarted |
| `wave_04` | 282 | 308,399 | `ingest_batch` added after the stream was restarted |
| `wave_05` | 91 | 110,236 | 29,856 rows with non-null `_rescued_data` in the main table |
| **Total** | **1,003** | **1,067,370** | |

The rescue-mode table retained the original schema and rescued new fields from waves 3–5. A `keep` checkpoint
restart left 1,067,370 rows, 1,003 files and zero files detected as re-ingested. `availableNow` processed the
waves in multiple batches; a later `once` run with no backlog completed with zero input rows. The empty-backlog
`once` run does not compare rate limits under load.

The synthetic producer sent 100 events to `evh-ua6028/ochube-telemetry`; the consumer wrote 100 events to
`ochube_bronze.events`. A repeat with the same checkpoint retained 100 rows and zero duplicate event IDs. No
duplicate events were observed in that small sample, so this run does not demonstrate dropping a duplicate.
The Event Hub has one partition and one-hour retention; unread events can expire during longer interruptions.
The consumer currently sets `failOnDataLoss=false`, so it may continue after expired offsets with data loss.

The job `lab2_ochube_bronze_streaming` ran successfully once manually. Its 30-minute schedule is **paused**;
no automatic scheduled execution has been demonstrated. Review expected compute costs and retention before
enabling it. Evidence is in [`screenshots/`](screenshots/), including the [Auto Loader HTML export](screenshots/25_autoloader_all_waves.html).

## Workspace & configuration

| Item | Value | Where it is used |
|------|-------|------------------|
| Workspace | https://adb-7405608636763979.19.azuredatabricks.net/ | — |
| User / Git folder | `ochube@softserve.academy`, `/Workspace/Users/ochube@softserve.academy/db_lrn1` | interactive notebooks; job failure e-mail |
| Catalog | `dbr_retraining_ua6028_1` | `CATALOG` in `config.py`, widget `catalog` |
| Schemas | `ochube_bronze` / `ochube_silver` / `ochube_gold`; `01`, `02`, `04` call `ensure_schema()` (`CREATE SCHEMA IF NOT EXISTS … MANAGED LOCATION <base>/<schema>`, falls back to the catalog default storage) | `config.py` |
| Storage base | `abfss://unity-catalog@datalakeua6028dbx1.dfs.core.windows.net/ochube/` under external location `dbr_retraining_ua6028_dl_1` (group `ua-6028-databricks`: READ/WRITE FILES, CREATE EXTERNAL TABLE, CREATE MANAGED STORAGE) | `BASE_PATH` in `config.py`, widget `base_path` |
| Scratch volume | UC managed volume `dbr_retraining_ua6028_1.ochube_bronze.lab2_scratch` = `/Volumes/dbr_retraining_ua6028_1/ochube_bronze/lab2_scratch` — POSIX path for `pandas`/`open()` **and** a valid `dbutils.fs` path; created on demand by `ensure_volume()` (needs `CREATE VOLUME` on the schema — the schema owner has it). Holds downloads, the parquet cache and the per-wave staging folder; bytes land under the schema's managed location, i.e. in our storage base | `config.py`, `00` |
| Compute | serverless for notebooks and the job | `05_streaming_job.json` has no cluster spec; `04` tolerates non-settable Spark confs |
| Secrets / Event Hub | namespace `evh-ua6028`, hub `ochube-telemetry`; scope `ochube-lab2`, separate keys `eventhub-send-connection-string` and `eventhub-listen-connection-string` | Set widgets for `03`/`04`; `05` passes the Listen key explicitly |

**Renaming again = edit `LAB_2/config.py` only** (`CATALOG`, `BASE_PATH`, `USER_EMAIL`, `SECRET_SCOPE`), plus the
literal values in `05_streaming_job.json` (jobs cannot `%run` a config, they pass `base_parameters`).
`00` starts with a storage smoke test (`dbutils.fs.mkdirs` + `ls` on the base path) so a wrong grant shows up
before any download.

## Layout

```
LAB_2/
├── config.py                  shared constants (catalog, storage base, scratch volume, user, secret scope) + ensure_schema / ensure_volume / check_storage / get_secret
├── 00_generate_files.py       storage smoke test, UCI Online Retail -> 1,003 daily CSV files in 5 waves (schema changes in waves 3-5); pandas + dbutils.fs only
├── 01_autoloader_ingest.py    Auto Loader -> bronze, addNewColumns + rescue, triggers, stats
├── 02_checkpoint_reload.py    keep / reset checkpoint / full reload / backfill + idempotent foreachBatch sink
├── 03_eventhub_producer.py    azure-eventhub SDK producer (synthetic orders or Wikipedia SSE)
├── 04_eventhub_consumer.py    Structured Streaming Kafka-protocol consumer -> bronze.events (dedup within watermark)
├── 05_streaming_job.json      Jobs API 2.1 definition: scheduled availableNow run on serverless job compute
└── README.md
```

Storage conventions under `abfss://unity-catalog@datalakeua6028dbx1.dfs.core.windows.net/ochube/` (`BASE_PATH`):

```
_smoke_test/                                                 created by the smoke test in 00
ochube_bronze/ (ochube_silver/, ochube_gold/)                managed location of each schema (ensure_schema) — incl. the lab2_scratch volume
landing/retail_org/orders/wave_0N/orders_w0N_<date>_pK.csv   Auto Loader input, one file per invoice day (chunked above rows_per_file)
_checkpoints/ochube_bronze/<table>/                          one checkpoint per streaming sink
_schemas/ochube_bronze/<table>/                              Auto Loader schemaLocation per table
```

Scratch volume `/Volumes/dbr_retraining_ua6028_1/ochube_bronze/lab2_scratch/`:

```
raw/online_retail/<uci zip>, *.xlsx                          UCI downloads (only when needed)
raw/online_retail/<source>.parquet                           normalised parquet cache per source (re-runs skip download/parse)
landing/wave_0N/                                             staging of one wave before the recursive dbutils.fs.cp to ADLS (deleted afterwards)
```

## Dataset: UCI Online Retail / Online Retail II

Real transactions of a UK-based online gift retailer (Chen, D., UCI Machine Learning Repository, licence
**CC BY 4.0**):

| Source | Period used | Rows | Header |
|--------|-------------|------|--------|
| [Online Retail](https://archive.ics.uci.edu/dataset/352/online+retail) (UCI id 352) | 2010-12-01 … 2011-12-09 | 541 909 | `InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,CustomerID,Country` (**OLD**) |
| [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) (UCI id 502), xlsx sheet *Year 2009-2010* | 2009-12-01 … 2010-12-09 | 525 461 | `Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country` (**NEW**) |

`00_generate_files` downloads the UCI zip into the scratch volume and reads it with
`pandas.read_excel(engine="openpyxl")`, caches a parquet copy
per source in the volume, and writes **one CSV per invoice day** (days above `rows_per_file=1500` rows are split into `_p1`, `_p2`, …):

| Wave | Source rows | Header written | What Auto Loader sees | ≈ files |
|------|-------------|----------------|-----------------------|---------|
| `wave_01` | Online Retail 2010-12-01 … 2011-05-31 | OLD | baseline; schema inferred: `Quantity INT`, `UnitPrice DOUBLE`, `CustomerID INT`, `InvoiceDate TIMESTAMP` (hint) | 206 |
| `wave_02` | Online Retail 2011-06-01 … 2011-10-31 | OLD | nothing new — plain incremental load | 210 |
| `wave_03` | Online Retail II 2009-12-01 … 2010-05-31 | NEW | **renames** `InvoiceNo→Invoice`, `UnitPrice→Price`, `CustomerID→Customer ID` = 3 new columns (old ones NULL); `rescue` mode puts them into `_rescued_data` | 214 |
| `wave_04` | Online Retail II 2010-06-01 … 2010-12-09 | NEW + `ingest_batch` | **added column** `ingest_batch = "wave_04"` | 282 |
| `wave_05` | Online Retail 2011-11-01 … 2011-12-09 | NEW + `ingest_batch` | **bad types** derived from the real data: every 3rd file writes `Customer ID` as float text (`17850.0`), every 5th writes `Quantity ≥ 1000` with a thousands separator (`"1,200"`) → `_rescued_data` | 91 |

Total is approximately 1.07 million rows across both full datasets; exact file and row counts are printed by `00`.
Column `Customer ID` contains a space, which Delta does not accept without column mapping — the streams
rename it to `Customer_ID` (`normalize_columns` in `01`/`02`).

The data is used as-is: negative `Quantity` (cancellations, invoices starting with `C`), missing `CustomerID`
(~25 % of lines) and ~5 000 exact duplicate lines are real properties of the dataset and are left for the
silver layer (Lab 3) to deal with.

## Prerequisites

1. You are a member of `ua-6028-databricks`: `USE CATALOG dbr_retraining_ua6028_1` works and the smoke test in `00`
   can create a folder under the storage base (external location `dbr_retraining_ua6028_dl_1`). `00` also needs
   `CREATE VOLUME` on `ochube_bronze` for the scratch volume (you own the schema, so you have it).
2. For `03`, set `secret_scope=ochube-lab2` and `secret_key=eventhub-send-connection-string`. For `04`, use
   the same scope and `secret_key=eventhub-listen-connection-string`. Never put secret values in the repository.
3. Set `eventhub_namespace=evh-ua6028` and `eventhub_name=ochube-telemetry` in `03`/`04`; `05` already passes them.
4. Compute: **serverless** (notebooks and job). Everything in `00`–`04` uses only serverless-available APIs
   (`spark`, `dbutils.fs/secrets/widgets`, `%pip`, `%run`, Structured Streaming with `availableNow`);
   `04` only *tries* to set the state-store confs and prints a note when the platform manages them. The optional
   `azure-eventhubs-spark` connector (JVM access) needs a classic single-user cluster and is documentation only.
   `00` is pure `pandas` + `dbutils.fs` on a UC volume (no `file:/tmp`, which serverless `dbutils.fs` refuses), needs
   outbound HTTPS to `archive.ics.uci.edu` on the first download and installs
   `openpyxl` with `%pip`.

## Step-by-step run (Databricks Repos, branch `lab2`)

Attach every notebook to *Serverless*. Durations are rough (serverless scales the batches; the first run of `00`
also pays for the `%pip install`).

| # | Notebook, widgets | What happens | Expect | Time |
|---|-------------------|--------------|--------|------|
| 0 | `00_generate_files` — run the first cells up to the **Parameters** cell | `%pip install openpyxl`, `%run ./config`, `check_storage()`, `ensure_volume()` | `[config] storage OK: abfss://unity-catalog@…/ochube` + listing, then `[config] scratch volume dbr_retraining_ua6028_1.ochube_bronze.lab2_scratch -> /Volumes/…` — if either raises, fix the grants first | 1 min |
| 1 | `00_generate_files` — `wave=1`, everything else default (`rows_per_file=1500`). First run only: the source is downloaded and cached in the volume | UCI Excel → volume → parquet cache; files staged in the volume and copied to `wave_01/` | verification cell lists the files and shows the OLD header | Several minutes on the first run; faster with the cache |
| 2 | `01_autoloader_ingest` — set `table=orders_autoloader_full`, `rescue_table=orders_autoloader_rescue_full`, `trigger_mode=availableNow`, `max_files_per_trigger=100`, `run_rescue_demo=true` | initial wave ingested in 3 batches, rescue table created with the same frozen schema | listener table shows 3 batches; `_rescued_data` all NULL; `printSchema` has 8 data columns + metadata | 3–5 min |
| 3 | `00` `wave=2` → `01` | 210 more files, no schema change | files per wave = 206 / 210, no restart | 1 + 2 min |
| 4 | `00` `wave=3` → `01` | first batch fails with `UnknownFieldException`, the notebook restarts the query once | columns `Invoice`, `Price`, `Customer_ID` appear; for waves 1–2 they are NULL, for wave 3 `InvoiceNo`/`UnitPrice`/`CustomerID` are NULL. Rescue table: `rescued_Invoice` = rows of wave 3 | 1 + 3 min |
| 5 | `00` `wave=4` → `01` | one more restart, `ingest_batch` added | `ingest_batch_not_null` = rows of wave 4 only | 1 + 3 min |
| 6 | `00` `wave=5` → `01` | no schema change; type mismatches rescued | `_rescued_data` non-null only in wave 5: `{"Customer ID":"17850.0",…}` in every 3rd file, `{"Quantity":"1,200",…}` for large quantities in every 5th file | 1 + 2 min |
| 7 | optional: `01` `trigger_mode=processingTime`, `run_seconds=90` while `00` generates a wave (e.g. `reset_landing=false`, `wave=5` after deleting `wave_05/`) | continuous query, one batch per 10 s | progress JSON shows `numFilesOutstanding` dropping to 0, then empty batches | 2 min |
| 8 | `02_checkpoint_reload` `reload_mode=keep` | stop + restart on the same checkpoint | `rows` unchanged, `files_ingested_twice = 0` | 1–2 min |
| 9 | optional demonstration on an isolated target: `02` `reload_mode=reset_checkpoint_only` | checkpoint deleted, table kept | existing files are appended again; do not run on the completed table | 4–6 min |
| 10 | `02` `reload_mode=full_reload` (`table_reset=truncate`) | truncate + delete checkpoint & schema, re-ingest (with evolution restarts) | `rows` back to the source count, `files_ingested_twice = 0`; `DESCRIBE HISTORY` shows `TRUNCATE` then `STREAMING UPDATE`s | 5–8 min |
| 11 | optional: `02` `reload_mode=backfill` | full directory listing instead of incremental | nothing new ingested, `files_ingested_twice` unchanged | 1–2 min |
| 12 | optional: set `RUN_MERGE_DEMO = True` in the last cell of `02` | `foreachBatch` sink with `txnAppId`/`txnVersion` + insert-only MERGE into `orders_autoloader_merge` | `duplicate row_keys: 0`; deleting only `_checkpoints/…/orders_autoloader_merge` and re-running does not double the table | 5–8 min |
| 13 | `03_eventhub_producer` — use the Send key and hub widgets from prerequisites; `events_total=100` | 100 synthetic JSON envelopes | producer run succeeds | 2 min |
| 14 | `04_eventhub_consumer` — use the Listen key and same hub widgets (`availableNow`, `dedupe=true`) | Kafka-protocol read → `ochube_bronze.events`, `dropDuplicatesWithinWatermark` on `event_id` | 100 events and 0 duplicate `event_id`; the small sample had no duplicate to drop | 2–3 min |
| 15 | optional: `04` `trigger_mode=processingTime` + `03` running in a second tab | live micro-batches | `maxOffsetsBehindLatest` > 0 while the producer runs, then 0 | 2–3 min |
| 16 | job from `05_streaming_job.json`, *Run now* | both tasks on serverless job compute | run succeeds, nothing left running; schedule remains paused | 5–8 min |

Shortcut: `00` with `wave=all` (≈ 6–8 min) and a single `01` run show everything at once, but the evolution steps
are easier to understand one wave at a time. Re-generating a wave rewrites its source files; plan checkpoint and
table recovery before doing so. `reset_landing` and `full_reload` remove data/state and must not be run casually.

## "Done" criteria

- [x] `landing/retail_org/orders/` contains 1,003 files in 5 wave folders.
- [x] `ochube_bronze.orders_autoloader_full` has the expected source row count and distinct `source_file` count, columns
      `Invoice`, `Price`, `Customer_ID`, `ingest_batch` added by evolution, `_rescued_data` non-null only for wave-5 rows.
- [x] `ochube_bronze.orders_autoloader_rescue_full` keeps the wave-1 (OLD) schema; `_rescued_data` holds
      `Invoice` / `Price` / `Customer ID` for waves 3–5 and `ingest_batch` for waves 4–5.
- [x] Listener table / `recentProgress` show rows and `triggerExecution` per batch; the per-`ingested_at`
      query shows files per batch.
- [x] `02` demonstrates restart with the existing checkpoint without re-ingesting known files. Destructive reset and
      full-reload modes were not run against the completed tables.
- [x] `ochube_bronze.events` receives producer events with `event_type`, `kafka_partition`, `kafka_offset`,
      `enqueued_at`, `ingested_at`, and `load_date`; repeat with the existing checkpoint retained 100 rows and no duplicate IDs.
- [ ] Job `lab2_ochube_bronze_streaming` exists and finished a manual run. The configured 30-minute schedule is paused;
      a scheduled run remains to be demonstrated if required.

## Triggers

| Trigger | Behaviour | Cost / when to use |
|---------|-----------|--------------------|
| `processingTime="0 seconds"` (**default** when no trigger is given) | next micro-batch starts as soon as the previous one ends | cluster runs 24/7 and polls the source continuously even when it is empty (directory listings / Kafka fetches are billed as API calls + cluster time); only for second-level latency |
| `processingTime="10 seconds"` | micro-batch every N seconds, skipped if the previous one is still running | 24/7 cluster, but fewer empty polls; typical for a continuously running bronze stream |
| `availableNow=True` | processes **everything available** at start in several rate-limited micro-batches (`maxFilesPerTrigger` / `maxOffsetsPerTrigger` respected) and **stops** | used in `05_streaming_job.json`: serverless job compute lives only for the backlog; latency = schedule interval + start-up |
| `once=True` | single micro-batch with the whole backlog, **ignores rate limits** → one huge batch, OOM/timeout risk; **deprecated since DBR 11.3** | kept in `01` only for comparison — use `availableNow` |
| `continuous="1 second"` | experimental low-latency mode, no Delta sink, limited operators | not applicable to this lab |
| Real-time mode (DBR 16.4+, `spark.databricks.streaming.realTimeMode.enabled`) | sub-second latency, update/append to Kafka-like sinks only, no Delta target, no stateful dedup | not applicable to bronze Delta ingestion |

## Scheduled job (`05_streaming_job.json`)

Why `availableNow` on a schedule instead of a 24/7 stream: serverless job compute is started, drains the backlog
(files or offsets) and is released; between runs nothing is billed. Latency becomes "schedule interval +
start-up" (≈ 30 min + < 1 min on serverless) — acceptable for bronze. A continuous `processingTime` stream
would be the choice only for second-level latency requirements.

Settings in the definition:

- **serverless compute**: no `job_clusters` / `new_cluster` in the JSON — tasks without a cluster reference run on
  serverless job compute; `performance_target: STANDARD` (cheaper, slower start than `PERFORMANCE_OPTIMIZED`);
  no `%pip` is needed by the two job notebooks, so no `environment` spec is required;
- `max_concurrent_runs: 1` + `queue` so a slow run never overlaps the next trigger;
- `timeout_seconds` below the schedule interval, `max_retries: 2` (covers the `addNewColumns` restart);
- `base_parameters` carry `catalog` and `base_path` explicitly (a job cannot `%run` `config.py` for its parameters —
  the notebooks still `%run` it for the helper functions).

The job reads notebooks from the `lab2` Git branch and passes the tested target table and Event Hub settings.
Its schedule is created paused. The event producer is not a task in this job; the job only consumes existing events.

Create via CLI (Databricks CLI ≥ 0.2xx):

```bash
databricks jobs create --json @LAB_2/05_streaming_job.json
databricks jobs run-now --job-id <id>
databricks jobs list-runs --job-id <id> --limit 5
# later changes:
databricks jobs reset --job-id <id> --json @LAB_2/05_streaming_job.json
```

Create via UI: *Workflows → Create job → "..." → Edit as JSON* and paste the file, or add the two notebook
tasks manually with the same base parameters, leave *Compute = Serverless*, set the schedule
(every 30 min, Europe/Kiev) and the failure e-mail.

## Semantics: exactly-once vs at-least-once, checkpointing, fault tolerance

**Checkpoint** (`checkpointLocation`) is the source of truth for progress: an offsets log (what each
micro-batch *intends* to read — Kafka offsets per partition, or the list of files for Auto Loader, stored in
RocksDB), a commits log (what was *confirmed* written) and operator state (dedup/watermark). On restart
Spark re-plans the last uncommitted batch from the offsets log and replays it. Sources only need to be
**replayable** (files are; Event Hubs are, within retention) — no "ack" is sent back to them, which is why
`kafka.group.id` offsets are never committed.

**Why `schemaLocation` is separate from the checkpoint**: the checkpoint is owned by one query and describes
*progress*; the schema describes the *source directory* and may be shared read-only by several queries
(`01` main + rescue stream, `02` MERGE demo). Resetting one without the other is a legitimate operation
(`02`: `reset_checkpoint_only` vs `full_reload`).

**At-least-once** is what replay alone gives: a batch that was written but whose commit marker was not
persisted (driver died in between) is executed again. With a non-transactional sink that means duplicates.

**Exactly-once** in Structured Streaming = replayable source + checkpoint + **idempotent sink**. The Delta
sink is idempotent: each streaming commit records `(queryId, epochId)` in the Delta log and a replayed
batch with an already-committed epoch is skipped. Hence `01`/`04` are exactly-once *as long as the
checkpoint lineage is intact*. Things that break the guarantee and fall back to at-least-once or worse:

- deleting/moving the checkpoint (new `queryId`) → full replay → duplicates (shown in `02`,
  `reset_checkpoint_only`);
- producers that retry and send the same message twice — the pipeline is exactly-once per *message received*,
  not per *business event*. `03` reproduces this (the same envelope is sent twice for ~1 % of events) and `04`
  removes them with `withWatermark("enqueued_at", "10 minutes").dropDuplicatesWithinWatermark(["event_id"])`
  — bounded state (RocksDB state store, `spark.sql.shuffle.partitions=8` pinned before the first run), visible
  in `stateOperators` (`numRowsTotal`, `numDroppedDuplicateRows`, `numRowsDroppedByWatermark`). Late
  duplicates (> 10 min) are handled in silver with `MERGE`;
- `foreachBatch` with non-idempotent writes (plain `append` to a non-Delta sink, HTTP calls) — the function
  *will* be called twice for the same `batch_id` after a failure. `02` shows the idempotent pattern:
  `isEmpty()` guard, `cache()` when the batch is used twice, `spark.databricks.delta.write.txnAppId` /
  `txnVersion = batch_id` so Delta skips a replayed batch, insert-only `MERGE` on a row key as the second line
  of defence;
- `failOnDataLoss=false` with expired Event Hubs retention — data between the checkpointed offset and the
  oldest available one is silently lost (we accept this for the lab; production should alert instead).

**Fault tolerance in practice**: with `availableNow` in a Job, any failure (spot eviction, schema evolution,
transient throttling) is handled by task retry — the next attempt resumes from the checkpoint. Keep
checkpoint, schema location and the target table as one unit; never share a checkpoint between two queries;
when you must change the query in an incompatible way (stateful operators added/removed, different source),
do a full reload (`02`, `full_reload`) rather than "fixing" the checkpoint by hand.

**Backfill / missed files**: in directory-listing mode Auto Loader lists incrementally (only lexically newer
paths) once it detects ordered names; `cloudFiles.useIncrementalListing=false` forces a full listing that is
reconciled against the RocksDB file log (`02`, `backfill`). `cloudFiles.backfillInterval` serves the same
purpose in *file-notification* mode (lost notifications) and has no effect in listing mode.

## Troubleshooting

| Symptom | Cause / fix |
|---------|-------------|
| smoke test in `00` raises `Storage base … is not accessible` | you are not in `ua-6028-databricks`, or external location `dbr_retraining_ua6028_dl_1` does not cover `…/unity-catalog/ochube/` — check *Catalog → External Data → External Locations → Permissions* |
| `03`/`04` report a missing secret | Set the `secret_scope` and `secret_key` widgets to the separate Send/Listen keys listed in prerequisites; notebook defaults differ from the verified configuration. |
| `04` prints `note: spark.sql.shuffle.partitions cannot be set on this compute` | expected on serverless; state-store settings are platform-managed |
| `ensure_schema` prints `MANAGED LOCATION not accepted` | the group lacks CREATE MANAGED STORAGE on the external location; schema is created in the catalog default storage — harmless for the lab |
| `00` fails downloading from `archive.ics.uci.edu` | compute has no outbound internet; upload the two UCI zips manually into the volume folder `raw/online_retail/` (names `online_retail.zip`, `online_retail_ii.zip`, Catalog Explorer → Volumes → Upload) and rerun |
| `00` fails with `LocalFilesystemAccessDeniedException: Cannot access non /Workspace local filesystem path: file:/tmp/…` | older revision of `00` used `/tmp`; serverless `dbutils.fs` only accepts `/Workspace` local paths — the current `00` uses the UC volume `lab2_scratch` for all scratch files |
| `00` fails in `ensure_volume` with `PERMISSION_DENIED` / `CREATE VOLUME` | you need `CREATE VOLUME` on `ochube_bronze` (schema owner has it); or point the `scratch_volume` widget to an existing volume you can write to |
| `00` fails with `TypeError: Object of type PlanMetrics is not JSON serializable` | you are on an older revision of `00` that used `spark.read.csv(...).toPandas()`; on serverless (Spark Connect) that call breaks — the current `00` is pure `pandas` + `dbutils.fs` and never touches Spark |
| `00` slow on wave 3/4 | xlsx parsing of Online Retail II takes 3–5 min the first time; the parquet cache makes later waves fast |
| `UnknownFieldException` and the run stops | expected in `addNewColumns`; rerun (notebook does it automatically, jobs via retry) |
| second run ingests nothing | correct — files are tracked in the checkpoint; generate the next wave or use `02` |
| `Concurrent update to the log` / "another streaming query is running" | a `processingTime` query is still active — run the cleanup cell |
| `Found invalid character(s) among ' ,;{}()\n\t='` | a column with a space reached Delta — `normalize_columns` missing in a custom stream |
| Kafka `SaslAuthenticationException` | wrong secret, missing *Listen* right, or namespace widget ≠ connection-string namespace |
| Kafka timeout on connect | port 9093 blocked from the cluster VNet, or Basic-tier namespace (no Kafka endpoint) |
| `_rescued_data` always NULL in wave 5 | `cloudFiles.inferColumnTypes` not set → everything is STRING and nothing is rescued |
| `04` fails with "number of state partitions changed" | `spark.sql.shuffle.partitions` differs from the value frozen into the checkpoint (e.g. checkpoint created on a classic cluster with 8, now serverless) — start a new checkpoint |
| schema differs after `full_reload` | expected — re-inference samples current files, see `02` idempotency note 3 |

## Lab 3 compatibility note

Lab 3 (`LAB_3/01_silver_design.py`, `clean_orders`) was written against the synthetic bronze columns
(`order_id, customer_id, product_id, order_ts, quantity, unit_price/price, country, status, payment_method`).
With the real dataset bronze exposes `InvoiceNo`/`Invoice`, `StockCode`, `Description`, `Quantity`,
`InvoiceDate`, `UnitPrice`/`Price`, `CustomerID`/`Customer_ID`, `Country`, `ingest_batch`; there is no natural
`order_id` (one invoice = many lines). The silver mapping has to coalesce old/new names, derive a line key and
treat `C…` invoices as cancellations — this is left for the Lab 3 branch and is not changed here.

## Attribution

Chen, D. (2015). *Online Retail* [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5BW33
Chen, D. (2019). *Online Retail II* [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5CG6D
Both datasets are licensed under a Creative Commons Attribution 4.0 International (CC BY 4.0) licence.
