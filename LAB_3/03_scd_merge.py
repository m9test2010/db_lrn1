# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 3 / 03 — Slowly Changing Dimensions with MERGE: SCD1 and SCD2
# MAGIC
# MAGIC Source: Lab 1 bronze `customers`. Targets (DDL in `01_silver_design`):
# MAGIC
# MAGIC | Type | Table | Behaviour on a changed attribute | Use |
# MAGIC |------|-------|----------------------------------|-----|
# MAGIC | SCD 1 | `ochube_silver.customers` | overwrite in place, history lost | operational lookups, "current address" |
# MAGIC | SCD 2 | `ochube_silver.dim_customers` | close the current version (`effective_to`, `is_current=false`) and insert a new one | analytics "as of order date", audit |
# MAGIC
# MAGIC Change detection is **hash based**: `record_hash = sha2(all tracked attributes)`. A row is "changed" iff the
# MAGIC hash differs — no column-by-column comparison, NULL-safe, and unchanged rows never touch the table (idempotent).
# MAGIC
# MAGIC Sections: 1) load the real tables from bronze; 2) a **test scenario** on cloned `*_test` tables:
# MAGIC insert, update, unchanged, re-run — with assertions.

# COMMAND ----------

# MAGIC %run ./01_silver_design $run_demo=false

# COMMAND ----------

dbutils.widgets.dropdown("load_from_bronze", "true", ["true", "false"], "1) Load real tables from bronze")
dbutils.widgets.dropdown("run_test_scenario", "true", ["true", "false"], "2) Run test scenario on *_test clones")
dbutils.widgets.dropdown("drop_test_tables", "true", ["true", "false"], "Drop *_test tables at the end")

load_from_bronze = dbutils.widgets.get("load_from_bronze") == "true"
run_test_scenario = dbutils.widgets.get("run_test_scenario") == "true"
drop_test_tables = dbutils.widgets.get("drop_test_tables") == "true"

SCD1_TABLE = f"{silver}.customers"
SCD2_TABLE = f"{silver}.dim_customers"

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 1
# MAGIC Plain upsert: matched + hash differs → `UPDATE SET *`; not matched → `INSERT *`.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def merge_metrics(table: str) -> dict:
    r = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    m = r["operationMetrics"] or {}
    return {"version": r["version"], "operation": r["operation"],
            "inserted": int(m.get("numTargetRowsInserted", 0)), "updated": int(m.get("numTargetRowsUpdated", 0)),
            "deleted": int(m.get("numTargetRowsDeleted", 0))}


def scd1_merge(source: DataFrame, target: str, batch_id: str) -> dict:
    src = add_silver_metadata(source, batch_id, CUSTOMER_BUSINESS_COLS)
    (
        DeltaTable.forName(spark, target).alias("t")
        .merge(src.alias("s"), "t.customer_id = s.customer_id")
        .whenMatchedUpdateAll(condition="t.record_hash <> s.record_hash")
        .whenNotMatchedInsertAll()
        .execute()
    )
    return merge_metrics(target)

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2
# MAGIC
# MAGIC One MERGE cannot both *update* the old version and *insert* the new one for the same key, so the classic
# MAGIC trick is used — the source is **doubled** for changed keys:
# MAGIC
# MAGIC 1. `merge_key = customer_id` rows — match the current version; if the hash differs → **close** it
# MAGIC    (`is_current=false`, `effective_to = new effective_from`).
# MAGIC 2. `merge_key = NULL` rows (only for keys that exist with a different hash) — never match → **insert** the new version.
# MAGIC 3. Brand-new keys match nothing with `merge_key = customer_id` → insert as first version.
# MAGIC
# MAGIC `effective_from` is the source `ingested_at` (when the system learned about the state), not the processing time,
# MAGIC so re-processing old data yields the same validity intervals.

# COMMAND ----------

def scd2_merge(source: DataFrame, target: str, batch_id: str) -> dict:
    src = add_silver_metadata(source, batch_id, CUSTOMER_BUSINESS_COLS).withColumn("effective_from", F.col("ingested_at"))
    current = spark.table(target).filter("is_current").select("customer_id", F.col("record_hash").alias("current_hash"))

    changed_keys = src.join(current, "customer_id").filter("record_hash <> current_hash").select("customer_id")

    staged = (
        src.withColumn("merge_key", F.col("customer_id"))
        .unionByName(src.join(changed_keys, "customer_id").withColumn("merge_key", F.lit(None).cast("string")))
    )

    insert_values = {c: f"s.{c}" for c in CUSTOMER_BUSINESS_COLS + ["ingested_at", "processed_at", "source_file", "batch_id", "record_hash", "effective_from"]}
    insert_values.update({
        "customer_sk": "sha2(concat_ws('||', s.customer_id, cast(s.effective_from as string)), 256)",
        "effective_to": "CAST(NULL AS TIMESTAMP)",
        "is_current": "true",
    })

    (
        DeltaTable.forName(spark, target).alias("t")
        .merge(staged.alias("s"), "t.customer_id = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(
            condition="t.record_hash <> s.record_hash",
            set={"is_current": "false", "effective_to": "s.effective_from", "processed_at": "s.processed_at", "batch_id": "s.batch_id"},
        )
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )
    return merge_metrics(target)


def scd2_assert_invariants(target: str) -> None:
    dim = spark.table(target)
    multi_current = dim.filter("is_current").groupBy("customer_id").count().filter("count > 1").count()
    open_not_current = dim.filter("effective_to IS NULL AND NOT is_current").count()
    assert multi_current == 0, f"{multi_current} customers with >1 current version"
    assert open_not_current == 0, f"{open_not_current} closed rows without effective_to"
    print(f"SCD2 invariants OK on {target}: one current version per key, every non-current row is closed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1) Load the real silver tables from bronze

# COMMAND ----------

if load_from_bronze:
    bronze_customers = clean_customers(spark.table(f"{bronze}.customers"))
    print("SCD1:", scd1_merge(bronze_customers, SCD1_TABLE, "scd-initial"))
    print("SCD2:", scd2_merge(bronze_customers, SCD2_TABLE, "scd-initial"))
    scd2_assert_invariants(SCD2_TABLE)
    print("rerun SCD1 (expect 0/0):", scd1_merge(bronze_customers, SCD1_TABLE, "scd-rerun"))
    print("rerun SCD2 (expect 0/0):", scd2_merge(bronze_customers, SCD2_TABLE, "scd-rerun"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2) Test scenario on cloned tables
# MAGIC
# MAGIC `*_test` tables are created from the same DDL as the real ones (identical columns, constraints and
# MAGIC properties, empty), then driven through four steps:
# MAGIC
# MAGIC | Step | Source batch | Expected SCD1 | Expected SCD2 |
# MAGIC |------|--------------|---------------|---------------|
# MAGIC | A initial | 3 customers | 3 inserted | 3 versions, all current |
# MAGIC | B changes | C1 city changed, C2 unchanged, C4 new | 1 updated, 1 inserted | C1: old closed + new current (2 rows), C4 inserted, C2 untouched → 5 rows |
# MAGIC | C re-run | same batch as B | 0 / 0 | 0 / 0, still 5 rows |
# MAGIC | D second change | C1 changes again | 1 updated | C1 has 3 versions, 1 current |

# COMMAND ----------

from datetime import datetime

SCD1_TEST = f"{SCD1_TABLE}_test"
SCD2_TEST = f"{SCD2_TABLE}_test"


def make_batch(rows: list[dict], ingested_at: datetime, batch_label: str) -> DataFrame:
    base = {c: None for c in CUSTOMER_ATTR_COLS}
    full = [{**base, **r, "ingested_at": ingested_at, "source_file": f"test://{batch_label}"} for r in rows]
    schema = ("customer_id STRING, customer_name STRING, state STRING, city STRING, postcode STRING, street STRING, "
              "region STRING, district STRING, loyalty_segment INT, units_purchased INT, lon DOUBLE, lat DOUBLE, "
              "ingested_at TIMESTAMP, source_file STRING")
    return spark.createDataFrame(full, schema)


def scd2_state(table: str) -> DataFrame:
    return (spark.table(table)
            .select("customer_id", "city", "effective_from", "effective_to", "is_current", "batch_id")
            .orderBy("customer_id", "effective_from"))


def create_empty_like(src_table: str, dst_table: str) -> None:
    """Re-run the designer DDL (01) under a different name: same columns, comments, constraints, properties."""
    spark.sql(f"DROP TABLE IF EXISTS {dst_table}")
    spark.sql(DDL[src_table].replace(src_table, dst_table))
    for name, expr in CHECK_CONSTRAINTS.get(src_table, {}).items():
        spark.sql(f"ALTER TABLE {dst_table} ADD CONSTRAINT {name}_test CHECK ({expr})")


if run_test_scenario:
    create_empty_like(SCD1_TABLE, SCD1_TEST)
    create_empty_like(SCD2_TABLE, SCD2_TEST)

    c1 = {"customer_id": "T001", "customer_name": "Alice", "city": "Kyiv", "state": "UA-30", "loyalty_segment": 1}
    c2 = {"customer_id": "T002", "customer_name": "Bob", "city": "Lviv", "state": "UA-46", "loyalty_segment": 2}
    c3 = {"customer_id": "T003", "customer_name": "Carol", "city": "Odesa", "state": "UA-51", "loyalty_segment": 3}
    c4 = {"customer_id": "T004", "customer_name": "Dan", "city": "Dnipro", "state": "UA-12", "loyalty_segment": 1}

    # --- A: initial load
    batch_a = make_batch([c1, c2, c3], datetime(2026, 12, 1, 8, 0), "A")
    m1, m2 = scd1_merge(batch_a, SCD1_TEST, "A"), scd2_merge(batch_a, SCD2_TEST, "A")
    assert (m1["inserted"], m1["updated"]) == (3, 0), m1
    assert (m2["inserted"], m2["updated"]) == (3, 0), m2
    print("A ok", m1, m2)

    # --- B: C1 updated, C2 unchanged, C3 absent (stays), C4 new
    batch_b = make_batch([{**c1, "city": "Kharkiv"}, c2, c4], datetime(2026, 12, 2, 8, 0), "B")
    m1, m2 = scd1_merge(batch_b, SCD1_TEST, "B"), scd2_merge(batch_b, SCD2_TEST, "B")
    assert (m1["inserted"], m1["updated"]) == (1, 1), m1
    assert (m2["inserted"], m2["updated"]) == (2, 1), m2          # new version of C1 + C4 inserted, old C1 closed
    assert spark.table(SCD2_TEST).count() == 5
    assert spark.table(SCD1_TEST).filter("customer_id = 'T001'").first()["city"] == "Kharkiv"
    print("B ok", m1, m2)

    # --- C: identical re-run -> no change
    m1, m2 = scd1_merge(batch_b, SCD1_TEST, "C"), scd2_merge(batch_b, SCD2_TEST, "C")
    assert (m1["inserted"], m1["updated"]) == (0, 0), m1
    assert (m2["inserted"], m2["updated"]) == (0, 0), m2
    assert spark.table(SCD2_TEST).count() == 5
    print("C ok (idempotent re-run)", m1, m2)

    # --- D: C1 changes again -> third version
    batch_d = make_batch([{**c1, "city": "Kharkiv", "loyalty_segment": 2}], datetime(2026, 12, 3, 8, 0), "D")
    m1, m2 = scd1_merge(batch_d, SCD1_TEST, "D"), scd2_merge(batch_d, SCD2_TEST, "D")
    assert (m1["inserted"], m1["updated"]) == (0, 1), m1
    assert (m2["inserted"], m2["updated"]) == (1, 1), m2
    c1_versions = spark.table(SCD2_TEST).filter("customer_id = 'T001'")
    assert c1_versions.count() == 3 and c1_versions.filter("is_current").count() == 1
    print("D ok", m1, m2)

    scd2_assert_invariants(SCD2_TEST)
    print("SCD1 state:")
    display(spark.table(SCD1_TEST).select("customer_id", "city", "loyalty_segment", "batch_id", "record_hash").orderBy("customer_id"))
    print("SCD2 state:")
    display(scd2_state(SCD2_TEST))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Point-in-time lookup on SCD2
# MAGIC "What was T001's city on 2026-12-02 12:00?" — the standard join predicate for facts against an SCD2 dimension.

# COMMAND ----------

if run_test_scenario:
    display(spark.sql(f"""
        SELECT customer_id, city, effective_from, effective_to
        FROM {SCD2_TEST}
        WHERE customer_id = 'T001'
          AND effective_from <= TIMESTAMP '2026-12-02 12:00:00'
          AND (effective_to IS NULL OR effective_to > TIMESTAMP '2026-12-02 12:00:00')
    """))

# COMMAND ----------

if run_test_scenario and drop_test_tables:
    spark.sql(f"DROP TABLE IF EXISTS {SCD1_TEST}")
    spark.sql(f"DROP TABLE IF EXISTS {SCD2_TEST}")
    print("test tables dropped")
