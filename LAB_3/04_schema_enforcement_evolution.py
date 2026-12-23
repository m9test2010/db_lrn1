# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 3 / 04 — Schema enforcement vs. schema evolution
# MAGIC
# MAGIC Delta Lake **enforces** the table schema on write by default (a mismatching DataFrame is rejected) and lets
# MAGIC you **evolve** it explicitly, per write (`mergeSchema`), per session (`autoMerge`) or by DDL.
# MAGIC
# MAGIC Walk-through on a scratch table `ochube_silver.schema_lab_orders`:
# MAGIC 1. rejected writes: extra column, incompatible type (`AnalysisException`);
# MAGIC 2. `mergeSchema` on append → new column;
# MAGIC 3. `spark.databricks.delta.schema.autoMerge.enabled` with `MERGE INTO` → new column from the source;
# MAGIC 4. widening `INT → BIGINT`, `DECIMAL(10,2) → DECIMAL(14,2)` (Delta type widening, with the rewrite fallback);
# MAGIC 5. column mapping (`delta.columnMapping.mode = name`) → `RENAME COLUMN`, `DROP COLUMN` without rewriting data;
# MAGIC 6. **data contracts** as the controlled alternative: YAML contract + validation step before the write.

# COMMAND ----------

# MAGIC %run ../LAB_2/config

# COMMAND ----------

dbutils.widgets.text("catalog", CATALOG, "Catalog")
dbutils.widgets.text("silver_schema", SILVER_SCHEMA, "Silver schema")
dbutils.widgets.text("lab_table", "schema_lab_orders", "Scratch table name")
dbutils.widgets.dropdown("drop_lab_table_at_end", "false", ["false", "true"], "Drop scratch table at the end")

catalog = dbutils.widgets.get("catalog")
silver_schema = dbutils.widgets.get("silver_schema")
LAB = f"{catalog}.{silver_schema}.{dbutils.widgets.get('lab_table')}"
drop_at_end = dbutils.widgets.get("drop_lab_table_at_end") == "true"

spark.sql(f"USE CATALOG {catalog}")
ensure_schema(catalog, silver_schema)
print("scratch table:", LAB)

# COMMAND ----------

from datetime import datetime
from decimal import Decimal

from pyspark.sql import functions as F

try:
    from pyspark.errors import AnalysisException
except ImportError:  # DBR < 13
    from pyspark.sql.utils import AnalysisException

BASE_SCHEMA = "order_id STRING, customer_id STRING, order_ts TIMESTAMP, quantity INT, unit_price DECIMAL(10,2), country STRING"


def base_rows(n: int, start: int = 0):
    return [(f"O{start+i:05d}", f"C{(start+i) % 7:05d}", datetime(2026, 12, 1, 10, i % 60), 1 + i % 5,
             Decimal(f"{10 + i}.50"), ["UA", "PL", "DE"][i % 3]) for i in range(n)]


spark.sql(f"DROP TABLE IF EXISTS {LAB}")
spark.createDataFrame(base_rows(100), BASE_SCHEMA).write.format("delta").saveAsTable(LAB)


def show_schema(label: str) -> None:
    print(f"--- {label}")
    for f in spark.table(LAB).schema.fields:
        print(f"    {f.name:<14} {f.dataType.simpleString()}")


show_schema("initial")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Enforcement: mismatching writes are rejected
# MAGIC
# MAGIC Delta compares the DataFrame schema with the table schema **before** writing anything.
# MAGIC Rules: no unknown columns; types must be identical or *safely* castable; missing columns are filled with NULL
# MAGIC (unless `NOT NULL`); column names are matched case-insensitively.

# COMMAND ----------

def try_append(df, label: str, **options) -> bool:
    try:
        df.write.format("delta").mode("append").options(**options).saveAsTable(LAB)
        print(f"[{label}] OK -> {spark.table(LAB).count()} rows")
        return True
    except AnalysisException as err:
        first_line = str(err).strip().splitlines()[0]
        print(f"[{label}] REJECTED (AnalysisException): {first_line[:220]}")
        return False


extra_col = spark.createDataFrame(base_rows(5, 100), BASE_SCHEMA).withColumn("discount", F.lit(Decimal("0.10")).cast("decimal(5,2)"))
assert not try_append(extra_col, "extra column 'discount'")

wrong_type = spark.createDataFrame(base_rows(5, 200), BASE_SCHEMA).withColumn("quantity", F.array(F.col("quantity")))
assert not try_append(wrong_type, "quantity as ARRAY<INT>")

# COMMAND ----------

# MAGIC %md
# MAGIC Caveat: a `STRING` column holding numbers is typically accepted — ANSI store-assignment casts it to `INT`
# MAGIC and fails only at runtime when a value is not numeric (`spark.sql.storeAssignmentPolicy=STRICT` would reject it
# MAGIC up front). Enforcement checks types, not content; content is the job of constraints (`01`) and
# MAGIC data-quality rules (`05`).

# COMMAND ----------

string_qty = spark.createDataFrame(base_rows(3, 300), BASE_SCHEMA).withColumn("quantity", F.col("quantity").cast("string"))
try_append(string_qty, "quantity as numeric STRING (silently cast)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Evolution per write: `mergeSchema`
# MAGIC Adds missing columns (and nested fields) to the table; existing rows get NULL. Only *additive* changes.

# COMMAND ----------

assert try_append(extra_col, "extra column with mergeSchema", mergeSchema="true")
show_schema("after mergeSchema")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Evolution per session: `spark.databricks.delta.schema.autoMerge.enabled` with `MERGE INTO`
# MAGIC `MERGE … UPDATE SET * / INSERT *` adds columns present in the source when the flag is on.
# MAGIC Set it only around the statement that needs it — left on, it lets *any* upstream change silently alter your tables.

# COMMAND ----------

from delta.tables import DeltaTable

src = (spark.createDataFrame(base_rows(3, 0), BASE_SCHEMA)           # 3 existing keys -> updates
       .unionByName(spark.createDataFrame(base_rows(2, 400), BASE_SCHEMA))  # 2 new keys -> inserts
       .withColumn("channel", F.lit("web")))

spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
try:
    (DeltaTable.forName(spark, LAB).alias("t")
     .merge(src.alias("s"), "t.order_id = s.order_id")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
finally:
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "false")

show_schema("after MERGE with autoMerge")
display(spark.table(LAB).filter("channel IS NOT NULL").orderBy("order_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Type widening: `INT → BIGINT`, `DECIMAL(10,2) → DECIMAL(14,2)`
# MAGIC
# MAGIC Narrowing is never allowed. Widening:
# MAGIC * **Delta type widening** (DBR 15.4 LTS+, table feature `typeWidening`): metadata-only
# MAGIC   `ALTER TABLE … ALTER COLUMN … TYPE`, old Parquet files are read with the new type; also triggers
# MAGIC   automatically from `mergeSchema` writes when `delta.enableTypeWidening=true`.
# MAGIC * **Fallback** on older runtimes: rewrite the table with `overwriteSchema=true` (full rewrite, breaks streaming readers).

# COMMAND ----------

def widen_types() -> None:
    try:
        spark.sql(f"ALTER TABLE {LAB} SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
        spark.sql(f"ALTER TABLE {LAB} ALTER COLUMN quantity TYPE BIGINT")
        spark.sql(f"ALTER TABLE {LAB} ALTER COLUMN unit_price TYPE DECIMAL(14,2)")
        print("widened with Delta type widening (metadata only)")
    except Exception as err:
        print(f"type widening not available ({str(err).splitlines()[0][:120]}); falling back to overwriteSchema rewrite")
        (spark.table(LAB)
         .withColumn("quantity", F.col("quantity").cast("bigint"))
         .withColumn("unit_price", F.col("unit_price").cast("decimal(14,2)"))
         .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(LAB))


widen_types()
show_schema("after widening")

big = spark.createDataFrame([("O_BIG", "C00001", datetime(2026, 12, 2), 5_000_000_000, Decimal("123456789012.99"), "UA")],
                            "order_id STRING, customer_id STRING, order_ts TIMESTAMP, quantity BIGINT, unit_price DECIMAL(14,2), country STRING")
assert try_append(big, "BIGINT quantity + DECIMAL(14,2) price")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Column mapping: rename and drop without rewriting data
# MAGIC
# MAGIC Without column mapping, Parquet files are addressed by column *name*, so `RENAME`/`DROP` would need a full
# MAGIC rewrite. `delta.columnMapping.mode = 'name'` stores a physical id/name per column in the Delta log, making both
# MAGIC operations **metadata-only**.
# MAGIC
# MAGIC Trade-offs: protocol upgrade (reader v2 / writer v5) — older clients and some external readers cannot read the table
# MAGIC anymore; it cannot be switched back off; `DROP COLUMN` leaves the bytes in the files until
# MAGIC `REORG TABLE … APPLY (PURGE)` + `VACUUM`; streaming reads over a renamed/dropped column need
# MAGIC `schemaTrackingLocation` (non-additive change) and a restart.

# COMMAND ----------

try:
    spark.sql(f"""
      ALTER TABLE {LAB} SET TBLPROPERTIES (
        'delta.columnMapping.mode' = 'name',
        'delta.minReaderVersion' = '2',
        'delta.minWriterVersion' = '5'
      )
    """)
except Exception as err:
    # Table already on a higher protocol (table features, e.g. after type widening): do not pass versions.
    print("explicit protocol versions rejected, enabling column mapping alone:", str(err).splitlines()[0][:120])
    spark.sql(f"ALTER TABLE {LAB} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")

files_before = spark.sql(f"DESCRIBE DETAIL {LAB}").first()["numFiles"]

spark.sql(f"ALTER TABLE {LAB} RENAME COLUMN unit_price TO price")
spark.sql(f"ALTER TABLE {LAB} DROP COLUMN discount")

files_after = spark.sql(f"DESCRIBE DETAIL {LAB}").first()["numFiles"]
show_schema("after RENAME + DROP")
print(f"numFiles before={files_before} after={files_after} (unchanged: no data rewritten)")
display(spark.sql(f"DESCRIBE HISTORY {LAB}").select("version", "operation", "operationParameters").orderBy(F.desc("version")).limit(6))

# physical bytes of the dropped column are removed only by REORG + VACUUM:
# spark.sql(f"REORG TABLE {LAB} APPLY (PURGE)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Data contracts — the controlled alternative
# MAGIC
# MAGIC Evolution flags make the *table* follow the *producer*. A **data contract** turns that around: the producer and
# MAGIC the consumer agree on a versioned schema + semantics, the pipeline **validates** incoming data against it and
# MAGIC fails (or quarantines) on violation instead of silently mutating the silver table. Schema changes then arrive as a
# MAGIC new contract version (reviewed in Git, like code), and the DDL migration is a deliberate step.
# MAGIC
# MAGIC Minimal contract for `silver.orders` (subset of the
# MAGIC [Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/) shape):

# COMMAND ----------

ORDERS_CONTRACT_YAML = """
apiVersion: v1
kind: DataContract
id: ochube.silver.orders
version: 1.2.0
owner: ochube@softserve.university
sla:
  freshness_hours: 2
  availability: "99.5%"
schema:
  table: ochube_silver.orders
  primary_key: [order_id]
  allow_extra_columns: false
  columns:
    - {name: order_id,       type: string,        required: true}
    - {name: customer_id,    type: string,        required: true}
    - {name: order_ts,       type: timestamp,     required: true}
    - {name: quantity,       type: bigint,        required: true,  rules: ["quantity > 0", "quantity <= 1000"]}
    - {name: price,          type: decimal(14,2), required: true,  rules: ["price > 0"]}
    - {name: country,        type: string,        required: true,  rules: ["country RLIKE '^[A-Z]{2}$'"]}
    - {name: channel,        type: string,        required: false, enum: [web, app, store]}
changelog:
  - {version: 1.2.0, change: "quantity widened int->bigint, unit_price renamed to price"}
  - {version: 1.1.0, change: "channel added (optional)"}
  - {version: 1.0.0, change: "initial"}
"""

import yaml

contract = yaml.safe_load(ORDERS_CONTRACT_YAML)
print(f"contract {contract['id']} v{contract['version']} — {len(contract['schema']['columns'])} columns")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validation step
# MAGIC Two levels: **structural** (columns, types, extras — cheap, one Spark schema comparison) and **content**
# MAGIC (required not null, enum, rules — one aggregation pass). Violations are returned as data so the pipeline can
# MAGIC decide: fail the run (structural) or quarantine rows (content, see `05_data_quality`).

# COMMAND ----------

def validate_structure(df, contract: dict) -> list[str]:
    spec = contract["schema"]
    actual = {f.name.lower(): f.dataType.simpleString() for f in df.schema.fields}
    problems = []
    for c in spec["columns"]:
        name, expected = c["name"].lower(), c["type"].lower()
        if name not in actual:
            if c.get("required", False):
                problems.append(f"missing required column {name}")
        elif actual[name] != expected:
            problems.append(f"type mismatch {name}: expected {expected}, got {actual[name]}")
    if not spec.get("allow_extra_columns", False):
        known = {c["name"].lower() for c in spec["columns"]}
        problems += [f"unexpected column {n}" for n in actual if n not in known]
    return problems


def validate_content(df, contract: dict) -> list[dict]:
    checks = []
    for c in contract["schema"]["columns"]:
        if c["name"] not in df.columns:
            continue
        col = F.col(c["name"])
        if c.get("required"):
            checks.append((f"{c['name']} not null", col.isNull()))
        if c.get("enum"):
            checks.append((f"{c['name']} in {c['enum']}", col.isNotNull() & ~col.isin(c["enum"])))
        for rule in c.get("rules", []):
            checks.append((f"{c['name']}: {rule}", col.isNotNull() & ~F.expr(rule)))
    if not checks:
        return []
    agg = df.agg(*[F.sum(cond.cast("int")).alias(f"c{i}") for i, (_, cond) in enumerate(checks)]).first()
    return [{"check": name, "violations": int(agg[f"c{i}"] or 0)} for i, (name, _) in enumerate(checks) if (agg[f"c{i}"] or 0) > 0]


def enforce_contract(df, contract: dict, max_content_violations: int = 0):
    """Gate before the silver write: structural problems always fail; content problems fail above a threshold."""
    structural = validate_structure(df, contract)
    if structural:
        raise ValueError(f"contract {contract['id']} v{contract['version']} violated (structure): {structural}")
    content = validate_content(df, contract)
    total = sum(v["violations"] for v in content)
    if total > max_content_violations:
        raise ValueError(f"contract {contract['id']} violated (content): {content}")
    print(f"contract {contract['id']} v{contract['version']} OK ({total} content violations within tolerance)")
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC Contract gate in action — the scratch table after all the evolution above matches contract v1.2.0 structurally;
# MAGIC then two deliberate breaches:

# COMMAND ----------

current = spark.table(LAB)
print("structure:", validate_structure(current, contract) or "OK")
print("content  :", validate_content(current, contract) or "OK")

breach_structure = current.withColumn("coupon_code", F.lit("X"))
try:
    enforce_contract(breach_structure, contract)
except ValueError as err:
    print("gate 1 ->", str(err)[:200])

breach_content = current.limit(5).withColumn("country", F.lit("ukr")).withColumn("quantity", F.lit(-1).cast("bigint"))
try:
    enforce_contract(breach_content, contract)
except ValueError as err:
    print("gate 2 ->", str(err)[:300])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Where this sits in the pipeline
# MAGIC
# MAGIC ```
# MAGIC bronze  ──clean/dedup──▶  enforce_contract(df, contract)  ──▶  MERGE INTO silver
# MAGIC                               │ structural breach: fail the task, page the owner, bump contract + DDL in one PR
# MAGIC                               └ content breach: route rows to quarantine (05), continue
# MAGIC ```
# MAGIC
# MAGIC Keep the contract file next to the DDL in Git (`contracts/silver/orders.yaml`), load it with `yaml.safe_load` in the
# MAGIC job (workspace file or `%run`), and treat `version` bumps like API versions: additive = minor, rename/drop/narrow = major
# MAGIC with a migration notebook (`04` sections 4–5 show the migration primitives).

# COMMAND ----------

if drop_at_end:
    spark.sql(f"DROP TABLE IF EXISTS {LAB}")
    print("dropped", LAB)
