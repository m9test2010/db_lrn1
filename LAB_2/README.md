# LAB 2 — Incremental & streaming ingestion on Azure Databricks

Builds on Lab 1 (ADLS Gen2 `datalakeua6028dbx`, container `ochube`, Unity Catalog external location
`ochube_ext_loc`, schemas `ochube_bronze` / `ochube_silver` / `ochube_gold` in catalog `dbr_retraining_ua6028`,
Key Vault-backed secret scope `ochube-kv-scope`).

Lab 2 adds two bronze ingestion paths:

| Path | Source | Target | Notebook |
|------|--------|--------|----------|
| files | ~1000 small CSV/JSON files in `landing/retail_org/orders/` | `ochube_bronze.orders_autoloader` (+ `_rescue` variant) | `01_autoloader_ingest` |
| events | cohort Azure Event Hub (Kafka endpoint) | `ochube_bronze.events` | `04_eventhub_consumer` |

All notebooks are plain `.py` sources in Databricks notebook format (`# COMMAND ----------`, `# MAGIC %md`).
Import them with *Workspace → Import* or clone the repo as a Git folder. Every notebook is parameterised
through widgets; defaults match the Lab 1 naming, so only the Event Hub namespace / name must be filled in.

## Layout

```
LAB_2/
├── 00_generate_files.py       generate landing files in 5 waves (schema changes in waves 3-5)
├── 01_autoloader_ingest.py    Auto Loader -> bronze, addNewColumns + rescue, triggers, stats
├── 02_checkpoint_reload.py    keep / reset checkpoint / full reload / backfill + idempotency notes
├── 03_eventhub_producer.py    azure-eventhub SDK producer (synthetic orders or Wikipedia SSE)
├── 04_eventhub_consumer.py    Structured Streaming Kafka-protocol consumer -> bronze.events
├── 05_streaming_job.json      Jobs API 2.1 definition: scheduled availableNow run, small job cluster
└── README.md
```

Storage conventions under `abfss://ochube@datalakeua6028dbx.dfs.core.windows.net/`:

```
landing/retail_org/orders/wave_0N/orders_w0N_0001.csv   input files
_checkpoints/ochube_bronze/<table>/                      one checkpoint per streaming sink
_schemas/ochube_bronze/<table>/                          Auto Loader schemaLocation per table
```

## Prerequisites

1. Lab 1 complete: external location covers the container root, you can `CREATE TABLE` in `ochube_bronze`.
2. Secret `eventhub-connection-string` in Key Vault `kv-ochube-ua6028` (visible through scope `ochube-kv-scope`):
   either a namespace-level or a hub-level SAS connection string with *Send* + *Listen*.
   Check with `dbutils.secrets.list("ochube-kv-scope")`.
3. Cohort Event Hub namespace and hub name (widgets `eventhub_namespace`, `eventhub_name`).
4. Cluster: DBR 14.3 LTS+ (15.4 LTS used in the job). Single-user or shared access mode both work for
   notebooks 00–04; the optional `azure-eventhubs-spark` connector needs single-user.

## Run order

| Step | Notebook / widgets | Expected result |
|------|--------------------|-----------------|
| 1 | `00_generate_files` `wave=1` | 200 files in `wave_01/` |
| 2 | `01_autoloader_ingest` (defaults: `availableNow`, `maxFilesPerTrigger=100`) | table created, 2 batches × 100 files, schema inferred, `_rescued_data` all NULL |
| 3 | `00` `wave=2` → `01` | +4000 rows, no schema change, listener shows 2 more batches |
| 4 | `00` `wave=3` → `01` | query fails once with `UnknownFieldException`, auto-restarts, `payment_method` column appears |
| 5 | `00` `wave=4` → `01` | `price` column added, `unit_price` NULL for wave 4; rescue table: `price` inside `_rescued_data` |
| 6 | `00` `wave=5` → `01` | ~5 % of wave-5 rows have `_rescued_data = {"quantity":"N/A", "_file_path": …}` |
| 7 | `01` with `trigger_mode=processingTime` while generating another wave | batches every 10 s, backlog metrics drop to 0 |
| 8 | `02_checkpoint_reload` `reload_mode=keep` | rows unchanged, 0 duplicates (idempotent restart) |
| 9 | `02` `reload_mode=reset_checkpoint_only` | rows doubled, `duplicate_order_ids` > 0 |
| 10 | `02` `reload_mode=full_reload` | rows back to 20 000, 0 duplicates, schema re-inferred in one go |
| 11 | `03_eventhub_producer` `events_total=5000` | `DONE sent=5000 failed=0`, partition sequence numbers grow |
| 12 | `04_eventhub_consumer` `availableNow` | `ochube_bronze.events` with event types, 0 duplicate `event_id` (dedupe on) |
| 13 | `04` with `processingTime` + `03` running in parallel | live batches, lag metrics (`maxOffsetsBehindLatest`) |
| 14 | create the job from `05_streaming_job.json`, run once manually | both tasks succeed, cluster terminates after the run |

Shortcut: `00` with `wave=all` and a single `01` run shows everything at once, but the evolution steps are
easier to understand one wave at a time.

## "Done" criteria

- [ ] `landing/retail_org/orders/` contains 1000 files in 5 wave folders (verification cell in `00`).
- [ ] `ochube_bronze.orders_autoloader` has 20 000 rows, 1000 distinct `source_file`, columns
      `payment_method` and `price` added by evolution, `_rescued_data` non-null only for wave-5 rows.
- [ ] `ochube_bronze.orders_autoloader_rescue` keeps the wave-1 schema; `_rescued_data` holds
      `payment_method` / `price` for waves 3–5.
- [ ] Listener table / `recentProgress` show rows and `triggerExecution` per batch; the per-`ingested_at`
      query shows files per batch.
- [ ] `02` demonstrates: restart with checkpoint → no duplicates; checkpoint reset → duplicates;
      full reload → clean table.
- [ ] `ochube_bronze.events` receives producer events with `event_type`, `kafka_partition`, `kafka_offset`,
      `enqueued_at`, `ingested_at`, `load_date`; invalid JSON rows are kept with `is_valid=false`.
- [ ] Job `lab2_ochube_bronze_streaming` exists, is scheduled every 30 min, finished at least one run, and
      no all-purpose cluster is left running.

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

**At-least-once** is what replay alone gives: a batch that was written but whose commit marker was not
persisted (driver died in between) is executed again. With a non-transactional sink that means duplicates.

**Exactly-once** in Structured Streaming = replayable source + checkpoint + **idempotent sink**. The Delta
sink is idempotent: each streaming commit records `(queryId, epochId)` in the Delta log and a replayed
batch with an already-committed epoch is skipped. Hence `01`/`04` are exactly-once *as long as the
checkpoint lineage is intact*. Things that break the guarantee and fall back to at-least-once or worse:

- deleting/moving the checkpoint (new `queryId`) → full replay → duplicates (shown in `02`,
  `reset_checkpoint_only`);
- producers that send the same business event twice with a new message id — the pipeline is exactly-once
  per *message*, not per *business event*; dedupe on `event_id` within a watermark in `04`, and do the final
  dedup in silver with `MERGE`;
- `foreachBatch` with non-idempotent writes (plain `append` to a non-Delta sink, HTTP calls) — make the
  batch function idempotent (`MERGE` on a key, or `txnAppId`/`txnVersion` options) because it *will* be
  called twice for the same `batch_id` after a failure;
- `failOnDataLoss=false` with expired Event Hubs retention — data between the checkpointed offset and the
  oldest available one is silently lost (we accept this for the lab; production should alert instead).

**Fault tolerance in practice**: with `availableNow` in a Job, any failure (spot eviction, schema evolution,
transient throttling) is handled by task retry — the next attempt resumes from the checkpoint. Keep
checkpoint, schema location and the target table as one unit; never share a checkpoint between two queries;
when you must change the query in an incompatible way, do a full reload (`02`, `full_reload`) rather than
"fixing" the checkpoint by hand.

## Troubleshooting

| Symptom | Cause / fix |
|---------|-------------|
| `UnknownFieldException` and the run stops | expected in `addNewColumns`; rerun (notebook does it automatically, jobs via retry) |
| second run ingests nothing | correct — files are tracked in the checkpoint; generate the next wave or use `02` |
| `Concurrent update to the log` / "another streaming query is running" | a `processingTime` query is still active — run the cleanup cell |
| Kafka `SaslAuthenticationException` | wrong secret, missing *Listen* right, or namespace widget ≠ connection-string namespace |
| Kafka timeout on connect | port 9093 blocked from the cluster VNet, or Basic-tier namespace (no Kafka endpoint) |
| `_rescued_data` always NULL in wave 5 | `cloudFiles.inferColumnTypes` not set → everything is STRING and nothing is rescued |
| schema differs after `full_reload` | expected — re-inference samples current files, see `02` idempotency note 3 |
