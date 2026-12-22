# LAB 2 — Incremental & streaming ingestion on Azure Databricks

Builds on Lab 1 (ADLS Gen2 `datalakeua6028dbx`, container `ochube`, Unity Catalog external location
`ochube_ext_loc`, schemas `ochube_bronze` / `ochube_silver` / `ochube_gold` in catalog `dbr_retraining_ua6028`,
Key Vault-backed secret scope `ochube-kv-scope`).

Lab 2 adds two bronze ingestion paths:

| Path | Source | Target | Notebook |
|------|--------|--------|----------|
| files | ≈ 990 small daily CSV files (UCI *Online Retail*) in `landing/retail_org/orders/` | `ochube_bronze.orders_autoloader` (+ `_rescue` variant) | `01_autoloader_ingest` |
| events | cohort Azure Event Hub (Kafka endpoint) | `ochube_bronze.events` | `04_eventhub_consumer` |

All notebooks are plain `.py` sources in Databricks notebook format (`# COMMAND ----------`, `# MAGIC %md`).
Clone the repo as a Git folder (*Workspace → Repos → Add Repo*, branch `lab2`) or import them one by one.
Every notebook is parameterised through widgets; defaults match the Lab 1 naming, so only the Event Hub
namespace / name must be filled in.

## Layout

```
LAB_2/
├── 00_generate_files.py       UCI Online Retail -> ~990 daily CSV files in 5 waves (schema changes in waves 3-5)
├── 01_autoloader_ingest.py    Auto Loader -> bronze, addNewColumns + rescue, triggers, stats
├── 02_checkpoint_reload.py    keep / reset checkpoint / full reload / backfill + idempotent foreachBatch sink
├── 03_eventhub_producer.py    azure-eventhub SDK producer (synthetic orders or Wikipedia SSE)
├── 04_eventhub_consumer.py    Structured Streaming Kafka-protocol consumer -> bronze.events (dedup within watermark)
├── 05_streaming_job.json      Jobs API 2.1 definition: scheduled availableNow run, small job cluster
└── README.md
```

Storage conventions under `abfss://ochube@datalakeua6028dbx.dfs.core.windows.net/`:

```
raw/online_retail/<zip>, parquet/<source>/data.parquet       cached source downloads (re-runs skip the download)
landing/retail_org/orders/wave_0N/orders_w0N_<date>_pK.csv   Auto Loader input, one file per invoice day (chunked above rows_per_file)
_checkpoints/ochube_bronze/<table>/                          one checkpoint per streaming sink
_schemas/ochube_bronze/<table>/                              Auto Loader schemaLocation per table
```

## Dataset: UCI Online Retail / Online Retail II

Real transactions of a UK-based online gift retailer (Chen, D., UCI Machine Learning Repository, licence
**CC BY 4.0**):

| Source | Period used | Rows | Header |
|--------|-------------|------|--------|
| [Online Retail](https://archive.ics.uci.edu/dataset/352/online+retail) (UCI id 352; also shipped as `/databricks-datasets/online_retail/data-001/data.csv`) | 2010-12-01 … 2011-12-09 | 541 909 | `InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,CustomerID,Country` (**OLD**) |
| [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) (UCI id 502), xlsx sheet *Year 2009-2010* | 2009-12-01 … 2010-12-09 | 525 461 | `Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country` (**NEW**) |

`00_generate_files` reads the sources on the driver (Databricks dataset first, otherwise HTTP download of the UCI
zip → `pandas.read_excel(engine="openpyxl")`), caches zip + parquet under `raw/online_retail/`, and writes **one
CSV per invoice day** (days above `rows_per_file=1500` rows are split into `_p1`, `_p2`, …):

| Wave | Source rows | Header written | What Auto Loader sees | ≈ files |
|------|-------------|----------------|-----------------------|---------|
| `wave_01` | Online Retail 2010-12-01 … 2011-05-31 | OLD | baseline; schema inferred: `Quantity INT`, `UnitPrice DOUBLE`, `CustomerID INT`, `InvoiceDate TIMESTAMP` (hint) | ~230 |
| `wave_02` | Online Retail 2011-06-01 … 2011-10-31 | OLD | nothing new — plain incremental load | ~200 |
| `wave_03` | Online Retail II 2009-12-01 … 2010-05-31 | NEW | **renames** `InvoiceNo→Invoice`, `UnitPrice→Price`, `CustomerID→Customer ID` = 3 new columns (old ones NULL); `rescue` mode puts them into `_rescued_data` | ~220 |
| `wave_04` | Online Retail II 2010-06-01 … 2010-12-09 | NEW + `ingest_batch` | **added column** `ingest_batch = "wave_04"` | ~230 |
| `wave_05` | Online Retail 2011-11-01 … 2011-12-09 | NEW + `ingest_batch` | **bad types** derived from the real data: every 3rd file writes `Customer ID` as float text (`17850.0`), every 5th writes `Quantity ≥ 1000` with a thousands separator (`"1,200"`) → `_rescued_data` | ~110 |

Total ≈ 990 files / ≈ 770 000 rows (exact numbers are printed by the verification cell of `00`).
Column `Customer ID` contains a space, which Delta does not accept without column mapping — the streams
rename it to `Customer_ID` (`normalize_columns` in `01`/`02`).

The data is used as-is: negative `Quantity` (cancellations, invoices starting with `C`), missing `CustomerID`
(~25 % of lines) and ~5 000 exact duplicate lines are real properties of the dataset and are left for the
silver layer (Lab 3) to deal with.

## Prerequisites

1. Lab 1 complete: external location covers the container root, you can `CREATE TABLE` in `ochube_bronze`.
2. Secret `eventhub-connection-string` in Key Vault `kv-ochube-ua6028` (visible through scope `ochube-kv-scope`):
   either a namespace-level or a hub-level SAS connection string with *Send* + *Listen*.
   Check with `dbutils.secrets.list("ochube-kv-scope")`.
3. Cohort Event Hub namespace and hub name (widgets `eventhub_namespace`, `eventhub_name`).
4. Cluster: DBR 14.3 LTS+ (15.4 LTS used in the job). Single-user or shared access mode both work for
   notebooks 00–04; the optional `azure-eventhubs-spark` connector needs single-user. `00` needs outbound
   HTTPS to `archive.ics.uci.edu` (only when the Databricks dataset copy is not available) and installs
   `openpyxl` with `%pip`.

## Step-by-step run (Databricks Repos, branch `lab2`)

Attach every notebook to the same all-purpose cluster (set auto-termination to 10–15 min). Durations are for
a single-node `Standard_DS3_v2`.

| # | Notebook, widgets | What happens | Expect | Time |
|---|-------------------|--------------|--------|------|
| 1 | `00_generate_files` — `wave=1`, everything else default (`rows_per_file=1500`, `parallelism=16`). First run only: the sources are downloaded and cached | `/databricks-datasets` CSV → parquet cache; ~230 files in `wave_01/` | verification cell lists `wave_01` with ~230 files; header of the sample file is the OLD one | 2–4 min (first run), 1 min after |
| 2 | `01_autoloader_ingest` — defaults (`trigger_mode=availableNow`, `max_files_per_trigger=100`, `run_rescue_demo=true`) | table `orders_autoloader` created; 3 micro-batches (100/100/~30 files); rescue table created with the same frozen schema | listener table shows 3 batches; `_rescued_data` all NULL; `printSchema` has 8 data columns + metadata | 3–5 min |
| 3 | `00` `wave=2` → `01` | +~200 files, no schema change | 2 more batches, `files` per wave = ~230 / ~200, no restart | 1 + 2 min |
| 4 | `00` `wave=3` → `01` | first batch fails with `UnknownFieldException`, the notebook restarts the query once | columns `Invoice`, `Price`, `Customer_ID` appear; for waves 1–2 they are NULL, for wave 3 `InvoiceNo`/`UnitPrice`/`CustomerID` are NULL. Rescue table: `rescued_Invoice` = rows of wave 3 | 1 + 3 min |
| 5 | `00` `wave=4` → `01` | one more restart, `ingest_batch` added | `ingest_batch_not_null` = rows of wave 4 only | 1 + 3 min |
| 6 | `00` `wave=5` → `01` | no schema change; type mismatches rescued | `_rescued_data` non-null only in wave 5: `{"Customer ID":"17850.0",…}` in every 3rd file, `{"Quantity":"1,200",…}` for large quantities in every 5th file | 1 + 2 min |
| 7 | optional: `01` `trigger_mode=processingTime`, `run_seconds=90` while `00` generates a wave (e.g. `reset_landing=false`, `wave=5` after deleting `wave_05/`) | continuous query, one batch per 10 s | progress JSON shows `numFilesOutstanding` dropping to 0, then empty batches | 2 min |
| 8 | `02_checkpoint_reload` `reload_mode=keep` | stop + restart on the same checkpoint | `rows` unchanged, `files_ingested_twice = 0` | 1–2 min |
| 9 | `02` `reload_mode=reset_checkpoint_only` | checkpoint deleted, table kept | `rows` doubled, `files_ingested_twice` = all ~990 files | 4–6 min |
| 10 | `02` `reload_mode=full_reload` (`table_reset=truncate`) | truncate + delete checkpoint & schema, re-ingest (with evolution restarts) | `rows` back to ≈ 770 000, `files_ingested_twice = 0`; `DESCRIBE HISTORY` shows `TRUNCATE` then `STREAMING UPDATE`s | 5–8 min |
| 11 | optional: `02` `reload_mode=backfill` | full directory listing instead of incremental | nothing new ingested, `files_ingested_twice` unchanged | 1–2 min |
| 12 | optional: set `RUN_MERGE_DEMO = True` in the last cell of `02` | `foreachBatch` sink with `txnAppId`/`txnVersion` + insert-only MERGE into `orders_autoloader_merge` | `duplicate row_keys: 0`; deleting only `_checkpoints/…/orders_autoloader_merge` and re-running does not double the table | 5–8 min |
| 13 | `03_eventhub_producer` — fill `eventhub_namespace`, `eventhub_name`; `events_total=5000` | 5 000 JSON envelopes (~1 % exact duplicates) | `DONE sent=5000 failed=0` | 2 min |
| 14 | `04_eventhub_consumer` — same hub widgets, defaults (`availableNow`, `dedupe=true`) | Kafka-protocol read → `ochube_bronze.events`, `dropDuplicatesWithinWatermark` on `event_id` | stats cell prints `stateOperators` with `numDroppedDuplicateRows ≈ 50`; result cell shows 0 duplicate `event_id` | 2–3 min |
| 15 | optional: `04` `trigger_mode=processingTime` + `03` running in a second tab | live micro-batches | `maxOffsetsBehindLatest` > 0 while the producer runs, then 0 | 2–3 min |
| 16 | job from `05_streaming_job.json` (replace `<user@domain>`, `<cohort-namespace>`, `<cohort-eventhub>`), *Run now* | both tasks on a single-node job cluster | run succeeds, cluster terminated afterwards | 8–10 min |

Shortcut: `00` with `wave=all` (≈ 6–8 min) and a single `01` run show everything at once, but the evolution steps
are easier to understand one wave at a time. To start over: `00` with `reset_landing=true` and `wave=all`, then
`02` with `full_reload`.

## "Done" criteria

- [ ] `landing/retail_org/orders/` contains ≈ 990 files in 5 wave folders (verification cell in `00`).
- [ ] `ochube_bronze.orders_autoloader` has ≈ 770 000 rows, ≈ 990 distinct `source_file`, columns
      `Invoice`, `Price`, `Customer_ID`, `ingest_batch` added by evolution, `_rescued_data` non-null only for wave-5 rows.
- [ ] `ochube_bronze.orders_autoloader_rescue` keeps the wave-1 (OLD) schema; `_rescued_data` holds
      `Invoice` / `Price` / `Customer ID` for waves 3–5 and `ingest_batch` for waves 4–5.
- [ ] Listener table / `recentProgress` show rows and `triggerExecution` per batch; the per-`ingested_at`
      query shows files per batch.
- [ ] `02` demonstrates: restart with checkpoint → no file ingested twice; checkpoint reset → every file twice;
      full reload → clean table.
- [ ] `ochube_bronze.events` receives producer events with `event_type`, `kafka_partition`, `kafka_offset`,
      `enqueued_at`, `ingested_at`, `load_date`; invalid JSON rows are kept with `is_valid=false`;
      `stateOperators` metrics show the dropped duplicates.
- [ ] Job `lab2_ochube_bronze_streaming` exists, is scheduled every 30 min, finished at least one run, and
      no all-purpose cluster is left running.

## Triggers

| Trigger | Behaviour | Cost / when to use |
|---------|-----------|--------------------|
| `processingTime="0 seconds"` (**default** when no trigger is given) | next micro-batch starts as soon as the previous one ends | cluster runs 24/7 and polls the source continuously even when it is empty (directory listings / Kafka fetches are billed as API calls + cluster time); only for second-level latency |
| `processingTime="10 seconds"` | micro-batch every N seconds, skipped if the previous one is still running | 24/7 cluster, but fewer empty polls; typical for a continuously running bronze stream |
| `availableNow=True` | processes **everything available** at start in several rate-limited micro-batches (`maxFilesPerTrigger` / `maxOffsetsPerTrigger` respected) and **stops** | used in `05_streaming_job.json`: job cluster lives only for the backlog; latency = schedule interval + cluster start |
| `once=True` | single micro-batch with the whole backlog, **ignores rate limits** → one huge batch, OOM/timeout risk; **deprecated since DBR 11.3** | kept in `01` only for comparison — use `availableNow` |
| `continuous="1 second"` | experimental low-latency mode, no Delta sink, limited operators | not applicable to this lab |
| Real-time mode (DBR 16.4+, `spark.databricks.streaming.realTimeMode.enabled`) | sub-second latency, update/append to Kafka-like sinks only, no Delta target, no stateful dedup | not applicable to bronze Delta ingestion |

## Scheduled job (`05_streaming_job.json`)

Why `availableNow` on a schedule instead of a 24/7 stream: the job cluster is created, drains the backlog
(files or offsets) and is released; between runs nothing is billed. Latency becomes "schedule interval +
cluster start-up" (≈ 30 min + 4–5 min here) — acceptable for bronze. A continuous `processingTime` stream
would be the choice only for second-level latency requirements.

Cost-related settings in the definition:

- single-node job cluster (`num_workers: 0`, `Standard_DS3_v2`), spot with on-demand fallback for the driver;
- `max_concurrent_runs: 1` + `queue` so a slow run never overlaps the next trigger;
- `timeout_seconds` below the schedule interval, `max_retries: 2` (covers the `addNewColumns` restart);
- job clusters terminate automatically when the run ends — `autotermination_minutes` exists only for
  all-purpose clusters; if you run the notebooks interactively, set it to 10–15 min on that cluster.

Before creating the job replace `<user@domain>` in the notebook paths and `<cohort-namespace>` /
`<cohort-eventhub>` in the base parameters.

Create via CLI (Databricks CLI ≥ 0.2xx):

```bash
databricks jobs create --json @LAB_2/05_streaming_job.json
databricks jobs run-now --job-id <id>
databricks jobs list-runs --job-id <id> --limit 5
# later changes:
databricks jobs reset --job-id <id> --json @LAB_2/05_streaming_job.json
```

Create via UI: *Workflows → Create job → "..." → Edit as JSON* and paste the file, or add the two notebook
tasks manually with the same base parameters, pick *Job cluster → Single node*, set the schedule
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
| `00` fails downloading from `archive.ics.uci.edu` | cluster has no outbound internet; upload the two UCI zips manually to `raw/online_retail/` (names `online_retail.zip`, `online_retail_ii.zip`) and rerun |
| `00` slow on wave 3/4 | xlsx parsing of Online Retail II takes 3–5 min the first time; the parquet cache makes later waves fast |
| `UnknownFieldException` and the run stops | expected in `addNewColumns`; rerun (notebook does it automatically, jobs via retry) |
| second run ingests nothing | correct — files are tracked in the checkpoint; generate the next wave or use `02` |
| `Concurrent update to the log` / "another streaming query is running" | a `processingTime` query is still active — run the cleanup cell |
| `Found invalid character(s) among ' ,;{}()\n\t='` | a column with a space reached Delta — `normalize_columns` missing in a custom stream |
| Kafka `SaslAuthenticationException` | wrong secret, missing *Listen* right, or namespace widget ≠ connection-string namespace |
| Kafka timeout on connect | port 9093 blocked from the cluster VNet, or Basic-tier namespace (no Kafka endpoint) |
| `_rescued_data` always NULL in wave 5 | `cloudFiles.inferColumnTypes` not set → everything is STRING and nothing is rescued |
| `04` fails with "number of state partitions changed" | `spark.sql.shuffle.partitions` differs from the value frozen into the checkpoint — keep 8 or start a new checkpoint |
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
