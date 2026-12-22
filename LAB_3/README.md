# LAB 3 — Silver layer: MERGE, SCD, schema governance, data quality, maintenance

Builds on Lab 1 (bronze `customers`, Unity Catalog setup) and Lab 2 (bronze `orders_autoloader` from Auto Loader,
bronze `events` from Event Hub). Catalog `dbr_retraining_ua6028_1`, schemas `ochube_bronze` → `ochube_silver`
(→ `ochube_gold` for DQ metrics), storage base `abfss://unity-catalog@datalakeua6028dbx1.dfs.core.windows.net/ochube/`.
Same notebook style as Lab 2: `.py` sources in Databricks notebook format, widgets for every parameter.

**Configuration** is shared with Lab 2: `01_silver_design`, `04` and `06` start with `%run ../LAB_2/config`
(`02`/`03`/`05` get it through `%run ./01_silver_design`), so catalog / storage base / user e-mail live in
`LAB_2/config.py` only. Schemas are created on demand with `ensure_schema()` (`CREATE SCHEMA IF NOT EXISTS …
MANAGED LOCATION <base>/<schema>`, fallback to the catalog default storage). Workspace:
https://adb-7405608636763979.19.azuredatabricks.net/, Git folder `/Workspace/Users/ochube@softserve.academy/db_lrn1`,
compute: serverless.

## Layout

```
LAB_3/
├── 01_silver_design.py                 DDL + constraints, shared cleaning/dedup/hash functions (imported by %run)
├── 02_silver_merge_pipeline.py         incremental bronze->silver MERGE (stream/foreachBatch or batch/watermark), idempotency proof
├── 03_scd_merge.py                     SCD1 customers + SCD2 dim_customers via MERGE, test scenario with assertions
├── 04_schema_enforcement_evolution.py  rejected writes, mergeSchema, autoMerge, type widening, column mapping, data contract
├── 05_data_quality.py                  CHECK constraints, quarantine table, expectations, gold.dq_metrics, DLT mapping
├── 06_table_maintenance.py             OPTIMIZE, VACUUM, Liquid Clustering vs ZORDER vs partitioning, predictive optimization
├── 07_silver_job.json                  Jobs API 2.1 definition with task dependencies, serverless job compute
└── README.md
```

Tables created:

| Table | Kind | Key | Created by |
|-------|------|-----|------------|
| `ochube_silver.orders` | silver fact, Liquid Clustering `(order_date, customer_id)` | `order_id` | 01 / loaded by 02 |
| `ochube_silver.order_events` | silver fact | `event_id` | 01 / loaded by 02 |
| `ochube_silver.customers` | SCD Type 1 | `customer_id` | 01 / loaded by 03 |
| `ochube_silver.dim_customers` | SCD Type 2 | `customer_id` + `effective_from` | 01 / loaded by 03 |
| `ochube_silver._pipeline_watermarks` | control table (batch mode) | `pipeline` | 02 |
| `ochube_silver.orders_quarantine` | rejected rows + `failed_rules` | — | 05 |
| `ochube_gold.dq_metrics` | one row per expectation per run | — | 05 |
| `ochube_silver.schema_lab_orders`, `*_test`, `*_demo_*` | scratch, dropped by default | — | 03 / 04 / 06 |

Every silver table carries `ingested_at`, `processed_at`, `source_file`, `batch_id`, `record_hash`.

## Prerequisites

- Lab 2 bronze tables populated: `ochube_bronze.orders_autoloader` (ideally all 5 waves, so that
  `payment_method`/`price`/`_rescued_data` exist), optionally `ochube_bronze.events` (producer + consumer run once).
  **Note:** Lab 2 now ingests the real UCI Online Retail data (`InvoiceNo`/`Invoice`, `StockCode`, `Quantity`,
  `InvoiceDate`, `UnitPrice`/`Price`, `CustomerID`/`Customer_ID`, …); `clean_orders` in `01` still targets the former
  synthetic columns and needs a follow-up mapping — see *Lab 3 compatibility note* in `LAB_2/README.md`.
- Lab 1 `ochube_bronze.customers` (retail_org `customers.csv`). `01` tolerates missing attribute columns.
- Serverless compute for notebooks and the job (Liquid Clustering, `array_compact`, `try_cast`, Delta type widening
  are all available there). `03`/`05` need `delta.tables.DeltaTable`, i.e. not a SQL warehouse.

## Run order

| Step | Notebook / widgets | Expected result |
|------|--------------------|-----------------|
| 1 | `01_silver_design` (`run_demo=true`) | 4 silver tables with comments + CHECK constraints; demo shows clean/dedup output and the row_number dedup |
| 2 | `02_silver_merge_pipeline` `mode=stream`, `pipelines=orders` (+`order_events` if bronze events exist) | run 1 inserts ≈ 20 000 orders; run 2 `inserted=updated=0`; forced replay also 0/0; assertion "idempotency OK" |
| 3 | `02` again with `mode=batch` | watermark row appears in `_pipeline_watermarks`; MERGE 0/0 because nothing is newer |
| 4 | `03_scd_merge` | real `customers`/`dim_customers` loaded, re-run 0/0; test scenario prints `A ok … D ok`, SCD2 shows 3 versions for T001 |
| 5 | `04_schema_enforcement_evolution` | two `REJECTED (AnalysisException)` lines, then schema grows with `discount`, `channel`, widened types, `unit_price→price` rename, `discount` dropped with `numFiles` unchanged; contract gate fails on both breaches |
| 6 | `05_data_quality` | CHECK violation caught; quarantine count = wave-5 `"N/A"` rows; expectations table with pass/warn; `dq_metrics` has one row per check |
| 7 | `06_table_maintenance` `run_vacuum=dry_run` | `numFiles` drops after OPTIMIZE, second OPTIMIZE adds 0 files; layout comparison; VACUUM dry run list |
| 8 | create the job from `07_silver_job.json` and run it once | 5 tasks green in dependency order, cluster released afterwards |

## "Done" criteria

- [ ] `silver.orders`: 0 duplicate `order_id`, `COUNT(*)` ≈ distinct bronze `order_id`, all NOT NULL/CHECK constraints present in `SHOW TBLPROPERTIES` (`delta.constraints.*`).
- [ ] `DESCRIBE HISTORY silver.orders` shows at least one MERGE with `numTargetRowsInserted > 0` followed by MERGEs with `0/0` (re-run proof).
- [ ] `dim_customers`: exactly one `is_current = true` row per `customer_id`; `03` assertions all pass.
- [ ] `04` scratch table ends with `price DECIMAL(14,2)`, `quantity BIGINT`, no `discount`, `delta.columnMapping.mode = name`.
- [ ] `orders_quarantine` contains only rows with non-empty `failed_rules`; `gold.dq_metrics` has rows for the current `run_id` with no `fail` status (warnings allowed).
- [ ] `OPTIMIZE` reduced `numFiles`; `VACUUM … DRY RUN` executed; retention ≥ 168 h.
- [ ] Job `lab3_ochube_silver_pipeline` created with the dependency graph `design → (merge, scd) → dq → maintenance`.

## Re-run safety

Every notebook can be executed repeatedly:

- **DDL** uses `CREATE TABLE IF NOT EXISTS` and adds constraints only if absent.
- **MERGE** matches on the business key and updates only when `record_hash` differs and the incoming event time is
  not older — identical input ⇒ `numTargetRowsInserted = numTargetRowsUpdated = 0`. Sources are deduplicated per
  batch (Delta rejects multi-match MERGEs).
- **Stream mode** keeps progress in the checkpoint; `foreachBatch` may be invoked twice for one `batch_id` after a
  failure — harmless with a hash-conditioned MERGE. **Batch mode** advances the watermark only after a successful MERGE.
- **SCD2** uses the source `ingested_at` as `effective_from`, so reprocessing yields identical validity intervals; a
  second identical batch changes nothing (assertion step C).
- **Scratch/test tables** (`*_test`, `schema_lab_orders`, `*_demo_*`) are recreated with `DROP`/`CREATE OR REPLACE`
  and dropped at the end by default.
- `05` appends to the metrics/quarantine tables by design (history is the point); `run_id` separates runs.

## Theory in short

### SCD Type 1 vs Type 2
*Type 1* overwrites the attribute: one row per key, no history, cheap, right for corrections (typo in a name) and
for operational lookups. *Type 2* keeps every version with `effective_from`/`effective_to`/`is_current`: joins
with facts become "as of event time" (`fact.ts >= effective_from AND fact.ts < coalesce(effective_to, 'inf')`),
table grows with change rate, needs a surrogate key (`customer_sk`) because the business key is no longer unique.
Hash-based change detection (`record_hash` over tracked attributes) makes both idempotent and NULL-safe. Type 2 in
one MERGE requires the "doubled source" trick (rows with `merge_key = NULL` for changed keys) — see `03`.

### Schema enforcement vs schema evolution
Enforcement (default) protects consumers: a producer cannot silently add, retype or drop columns. Evolution flags
(`mergeSchema`, `autoMerge`, Auto Loader `addNewColumns`) move that risk downstream — fine for bronze, where you
want to keep everything, dangerous for silver/gold, where dashboards and ML features depend on the shape. Prefer
*additive, reviewed* evolution: explicit `ALTER TABLE` (add column, widen type with Delta type widening, rename/drop
through column mapping) executed as a migration step, never implicitly inside the load.

### Data contracts
A versioned YAML (schema, required/nullable, types, rules, SLA, owner) agreed between producer and consumer and
validated in the pipeline before the write (`enforce_contract()` in `04`). Structural breaches fail the task and
produce a PR that bumps the contract *and* the DDL together; content breaches go to quarantine. Contracts turn
schema changes from incidents into reviewed releases and are the natural source for generated DDL, DQ rules and
documentation.

### Maintenance trade-offs
- `OPTIMIZE` fixes small files; with Liquid Clustering it also clusters incrementally. Cheap to run often.
- `VACUUM` reclaims storage but destroys time travel and can break long-running streams / `RESTORE` below the
  retention; keep ≥ 7 days, dry-run first.
- Layout: partitioning only for low-cardinality, very large tables; ZORDER for legacy tables (full re-sort on each
  OPTIMIZE); **Liquid Clustering** by default — incremental, re-keyable, concurrency-friendly.
- Predictive optimization (UC managed tables) automates OPTIMIZE/VACUUM/ANALYZE; keep a manual task only for
  what it does not cover (specific `ANALYZE` columns, audits) or for external tables.

## Job (`07_silver_job.json`)

`silver_design → {silver_merge_orders_events, scd_customers} → data_quality → table_maintenance` (maintenance has
`run_if: ALL_DONE`, so compaction still happens when DQ fails). Hourly at :15 Europe/Kiev — after the Lab 2 bronze
job (every 30 min) — on serverless job compute (no cluster definition in the JSON, `performance_target: STANDARD`);
compute lives only for the run (~10 min). `data_quality` runs with `fail_on_error=true` and `max_retries: 0` (a DQ failure is a signal, not a
flake). VACUUM is dry-run in the hourly job; clone the job weekly with `run_vacuum=execute`, or enable predictive
optimization and drop the task.

Notebook paths and the failure e-mail already point to `ochube@softserve.academy`; then:

```bash
databricks jobs create --json @LAB_3/07_silver_job.json
databricks jobs run-now --job-id <id>
databricks jobs reset --job-id <id> --json @LAB_3/07_silver_job.json   # after edits
```

UI: *Workflows → Create job → Edit as JSON*, paste the file, save.

## Troubleshooting

| Symptom | Cause / fix |
|---------|-------------|
| `%run ./01_silver_design` fails: table not found | run `01` once on its own first; it creates schemas/tables |
| MERGE: "multiple source rows matched" | dedup step skipped — always pass the source through `dedupe_latest` |
| `DeltaInvariantViolationException` in `02` | a row violates a CHECK; route it through `05` `split_quarantine` before MERGE |
| `02` stream mode: "detected a data update … not supported" | bronze had a non-append commit; `skipChangeCommits=true` is set — recreate the silver checkpoint if it was created without it |
| `04` type widening falls back to rewrite | DBR < 15.4; expected, result is the same |
| `04` `DROP COLUMN` not supported | column mapping not enabled — rerun the `ALTER TABLE … columnMapping.mode` cell |
| `06` `ZORDER BY` on `silver.orders` rejected | table uses Liquid Clustering; ZORDER is only used on the demo copy |
| `VACUUM` with retention < 168 h refused | by design; use a scratch table and `retentionDurationCheck.enabled=false` only there |
