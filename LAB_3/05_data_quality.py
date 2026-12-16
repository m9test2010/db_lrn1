# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 3 / 05 — Data quality: constraints, quarantine, expectations, DQ metrics
# MAGIC
# MAGIC Three layers, from strictest to softest:
# MAGIC
# MAGIC | Layer | Mechanism | Reaction to a bad row | Where |
# MAGIC |-------|-----------|-----------------------|-------|
# MAGIC | storage | Delta `NOT NULL` / `CHECK` constraints (`01`) | the **whole write fails** (`DeltaInvariantViolationException`) | engine, cannot be bypassed |
# MAGIC | row-level | rule set applied before MERGE | row goes to `ochube_silver.orders_quarantine` with `failed_rules`, the rest continues | this notebook, `split_quarantine()` |
# MAGIC | table-level | expectations: count, null ratio, uniqueness, freshness, referential integrity | metric written to `ochube_gold.dq_metrics`; `fail` severity aborts the job | this notebook, `run_expectations()` |
# MAGIC
# MAGIC The row-level rules *mirror* the CHECK constraints (plus a few softer ones) so that constraint violations are
# MAGIC caught one step earlier and never abort the pipeline.

# COMMAND ----------

# MAGIC %run ./01_silver_design $run_demo=false

# COMMAND ----------

dbutils.widgets.text("freshness_hours", "48", "Freshness threshold (hours since max ingested_at)")
dbutils.widgets.text("min_rows", "1000", "Minimum expected rows in silver.orders")
dbutils.widgets.dropdown("fail_on_error", "false", ["false", "true"], "Raise at the end if any expectation failed")
dbutils.widgets.dropdown("write_quarantine", "true", ["true", "false"], "Write quarantine rows")

freshness_hours = int(dbutils.widgets.get("freshness_hours"))
min_rows = int(dbutils.widgets.get("min_rows"))
fail_on_error = dbutils.widgets.get("fail_on_error") == "true"
write_quarantine = dbutils.widgets.get("write_quarantine") == "true"

QUARANTINE = f"{silver}.orders_quarantine"
DQ_METRICS = f"{gold}.dq_metrics"

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {QUARANTINE} (
    order_id STRING, customer_id STRING, product_id STRING, order_ts TIMESTAMP, order_date DATE, quantity INT,
    unit_price DECIMAL(12,2), total_amount DECIMAL(14,2), country STRING, status STRING, payment_method STRING,
    ingested_at TIMESTAMP, source_file STRING,
    failed_rules ARRAY<STRING> NOT NULL COMMENT 'Names of quarantine rules the row violated',
    warnings     ARRAY<STRING>          COMMENT 'Names of warn-only rules the row violated',
    quarantined_at TIMESTAMP NOT NULL, batch_id STRING NOT NULL
  ) USING DELTA COMMENT 'Rows that failed row-level DQ rules on the way bronze -> silver.orders'
""")

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {DQ_METRICS} (
    run_id STRING NOT NULL, checked_at TIMESTAMP NOT NULL, table_name STRING NOT NULL,
    check_name STRING NOT NULL, check_type STRING NOT NULL,
    metric_value DOUBLE, threshold DOUBLE, comparator STRING,
    status STRING NOT NULL COMMENT 'pass | warn | fail', severity STRING NOT NULL COMMENT 'warn | fail',
    details STRING
  ) USING DELTA COMMENT 'Table-level data-quality expectations, one row per check per run'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Storage layer: a CHECK constraint rejects the whole write
# MAGIC One bad row in a 10 000-row batch fails the entire batch — correct for integrity, bad for availability.
# MAGIC That is exactly why the row-level layer exists.

# COMMAND ----------

from datetime import datetime
from decimal import Decimal

bad_row = spark.createDataFrame(
    [("DQ-TEST-1", "C00001", "P0001", datetime(2026, 12, 1, 10), datetime(2026, 12, 1).date(), 0, Decimal("9.99"),
      Decimal("0.00"), "UA", "paid", "card", datetime(2026, 12, 1, 11), datetime.now(), "test://dq", "dq-test", "x")],
    spark.table(f"{silver}.orders").schema,
)
try:
    bad_row.write.format("delta").mode("append").saveAsTable(f"{silver}.orders")
    raise AssertionError("the write should have been rejected")
except Exception as err:
    msg = str(err)
    assert "InvariantViolation" in msg or "CHECK constraint" in msg, msg[:300]
    print("rejected as expected:", msg.splitlines()[0][:200])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Row-level rules and the quarantine table
# MAGIC
# MAGIC A rule = name, boolean expression that must hold, action (`quarantine` | `warn`). All rules are evaluated in
# MAGIC **one pass** (no row is dropped at the first failure), so the quarantine row carries *every* violated rule —
# MAGIC essential for root-cause analysis. Referential integrity against `silver.customers` is a `warn` rule here: a
# MAGIC late customer record should not block revenue data.

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

ORDER_RULES = [
    # name,                      expression that must be TRUE,                                            action
    ("order_id_not_null",        "order_id IS NOT NULL AND order_id <> ''",                               "quarantine"),
    ("customer_id_not_null",     "customer_id IS NOT NULL",                                               "quarantine"),
    ("product_id_not_null",      "product_id IS NOT NULL",                                                "quarantine"),
    ("order_ts_not_null",        "order_ts IS NOT NULL",                                                  "quarantine"),
    ("order_ts_not_future",      "order_ts <= current_timestamp()",                                       "quarantine"),
    ("quantity_range",           "quantity IS NOT NULL AND quantity > 0 AND quantity <= 1000",            "quarantine"),
    ("unit_price_positive",      "unit_price IS NOT NULL AND unit_price > 0",                             "quarantine"),
    ("status_domain",            "status IN ('created','paid','shipped','delivered','cancelled')",         "quarantine"),
    ("country_iso2",             "country RLIKE '^[A-Z]{2}$'",                                            "quarantine"),
    ("payment_method_domain",    "payment_method IS NULL OR payment_method IN ('card','paypal','apple_pay','cash_on_delivery')", "warn"),
    ("customer_exists",          "customer_known",                                                        "warn"),
    ("amount_plausible",         "total_amount IS NULL OR total_amount < 100000",                         "warn"),
]


def apply_rules(df: DataFrame, rules: list[tuple]) -> DataFrame:
    """Adds failed_rules / warnings arrays; uses array_compact to drop the NULLs of passing rules."""
    def failed(action):
        return F.array_compact(F.array(*[
            F.when(~F.coalesce(F.expr(expr), F.lit(False)), F.lit(name)) for name, expr, act in rules if act == action
        ]))
    return df.withColumn("failed_rules", failed("quarantine")).withColumn("warnings", failed("warn"))


def split_quarantine(candidates: DataFrame, rules: list[tuple], batch_id: str):
    """candidates: cleaned+deduped rows (output of clean_orders). Returns (good, bad)."""
    known = spark.table(f"{silver}.customers").select("customer_id").withColumn("customer_known", F.lit(True))
    enriched = candidates.join(known, "customer_id", "left").fillna({"customer_known": False})
    tagged = apply_rules(enriched, rules)
    good = tagged.filter(F.size("failed_rules") == 0).drop("failed_rules", "warnings", "customer_known")
    bad = (tagged.filter(F.size("failed_rules") > 0).drop("customer_known")
           .withColumn("quarantined_at", F.current_timestamp()).withColumn("batch_id", F.lit(batch_id)))
    return good, bad

# COMMAND ----------

# MAGIC %md
# MAGIC Run the rules over all bronze orders (the pipeline in `02` would do this per batch, right after `clean_orders`
# MAGIC and before `MERGE`). Wave 5 of Lab 2 produced `quantity = "N/A"` rows → `quantity_range` failures.

# COMMAND ----------

import uuid

run_id = f"dq-{datetime.now():%Y%m%d%H%M%S}-{uuid.uuid4().hex[:6]}"
candidates = clean_orders(spark.table(f"{bronze}.orders_autoloader"))
good, bad = split_quarantine(candidates, ORDER_RULES, run_id)

n_good, n_bad = good.count(), bad.count()
print(f"candidates={n_good + n_bad}  pass={n_good}  quarantine={n_bad}")

display(bad.select(F.explode("failed_rules").alias("rule")).groupBy("rule").count().orderBy(F.desc("count")))
display(good.select(F.explode("warnings").alias("warning")).groupBy("warning").count().orderBy(F.desc("count")))

if write_quarantine and n_bad > 0:
    (bad.select(*[f.name for f in spark.table(QUARANTINE).schema.fields])
        .write.format("delta").mode("append").saveAsTable(QUARANTINE))
    print(f"{n_bad} rows appended to {QUARANTINE}")

# COMMAND ----------

# MAGIC %md
# MAGIC Quarantine is a **working queue**, not a graveyard: fix the source or the rule, then re-process. Rows re-enter
# MAGIC through the normal MERGE (business key + hash make that idempotent); only the quarantine rows themselves are deleted:

# COMMAND ----------

# Example re-processing of quarantined rows (shown, not executed): delete from quarantine what the MERGE accepted.
# reprocessed, still_bad = split_quarantine(spark.table(QUARANTINE).drop("failed_rules","warnings","quarantined_at","batch_id"), ORDER_RULES, run_id)
# ... merge_upsert(reprocessed) from 02 ...
# spark.sql(f"DELETE FROM {QUARANTINE} WHERE order_id IN (SELECT order_id FROM {silver}.orders)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Table-level expectations → `gold.dq_metrics`
# MAGIC
# MAGIC Each expectation computes a single metric and compares it with a threshold. Severity decides what happens:
# MAGIC `fail` = the job task fails (when `fail_on_error=true`), `warn` = recorded only. Every result is appended to the
# MAGIC metrics table, so trends (e.g. null ratio creeping up) are queryable and can drive alerts/dashboards.

# COMMAND ----------

from dataclasses import dataclass
from typing import Callable


@dataclass
class Expectation:
    name: str
    check_type: str
    table: str
    metric: Callable[[], float]
    threshold: float
    comparator: str       # ">=", "<=", "=="
    severity: str = "fail"
    details: str = ""


def null_ratio(table: str, column: str) -> Callable[[], float]:
    return lambda: spark.table(table).agg(F.avg(F.col(column).isNull().cast("double"))).first()[0] or 0.0


def duplicate_keys(table: str, *keys: str) -> Callable[[], float]:
    return lambda: float(spark.table(table).groupBy(*keys).count().filter("count > 1").count())


def hours_since_max(table: str, column: str) -> Callable[[], float]:
    def f():
        mx = spark.table(table).agg(F.max(column)).first()[0]
        return float("inf") if mx is None else (datetime.now() - mx).total_seconds() / 3600
    return f


def orphan_ratio(fact: str, dim: str, key: str) -> Callable[[], float]:
    def f():
        facts = spark.table(fact)
        orphans = facts.join(spark.table(dim).select(key).distinct(), key, "left_anti").count()
        total = facts.count()
        return orphans / total if total else 0.0
    return f


ORDERS = f"{silver}.orders"
EVENTS = f"{silver}.order_events"
CUSTOMERS = f"{silver}.customers"

EXPECTATIONS = [
    Expectation("orders_min_rows", "count", ORDERS, lambda: float(spark.table(ORDERS).count()), float(min_rows), ">="),
    Expectation("orders_unique_order_id", "uniqueness", ORDERS, duplicate_keys(ORDERS, "order_id"), 0, "=="),
    Expectation("orders_customer_id_nulls", "nulls", ORDERS, null_ratio(ORDERS, "customer_id"), 0.0, "<="),
    Expectation("orders_payment_method_nulls", "nulls", ORDERS, null_ratio(ORDERS, "payment_method"), 0.6, "<=", "warn",
                "NULL for waves 1-2 by design; alert only if the ratio grows"),
    Expectation("orders_freshness_hours", "freshness", ORDERS, hours_since_max(ORDERS, "ingested_at"), float(freshness_hours), "<=", "warn"),
    Expectation("orders_orphan_customers", "referential", ORDERS, orphan_ratio(ORDERS, CUSTOMERS, "customer_id"), 0.05, "<=", "warn",
                "share of orders whose customer_id is not in silver.customers"),
    Expectation("orders_quarantine_ratio", "quarantine", ORDERS,
                lambda: n_bad / (n_good + n_bad) if (n_good + n_bad) else 0.0, 0.10, "<=",
                details="quarantined share of the current candidate set"),
    Expectation("customers_unique_id", "uniqueness", CUSTOMERS, duplicate_keys(CUSTOMERS, "customer_id"), 0, "=="),
    Expectation("dim_customers_one_current", "uniqueness", f"{silver}.dim_customers",
                lambda: float(spark.table(f"{silver}.dim_customers").filter("is_current").groupBy("customer_id").count().filter("count > 1").count()),
                0, "=="),
]
if spark.catalog.tableExists(EVENTS) and spark.table(EVENTS).limit(1).count():
    EXPECTATIONS += [
        Expectation("events_unique_event_id", "uniqueness", EVENTS, duplicate_keys(EVENTS, "event_id"), 0, "=="),
        Expectation("events_freshness_hours", "freshness", EVENTS, hours_since_max(EVENTS, "enqueued_at"), float(freshness_hours), "<=", "warn"),
    ]

# COMMAND ----------

def evaluate(exp: Expectation) -> dict:
    try:
        value = float(exp.metric())
        ok = {">=": value >= exp.threshold, "<=": value <= exp.threshold, "==": value == exp.threshold}[exp.comparator]
        status = "pass" if ok else exp.severity
        details = exp.details
    except Exception as err:
        value, status, details = None, exp.severity, f"error: {str(err).splitlines()[0][:150]}"
    return {"run_id": run_id, "checked_at": datetime.now(), "table_name": exp.table, "check_name": exp.name,
            "check_type": exp.check_type, "metric_value": value, "threshold": float(exp.threshold),
            "comparator": exp.comparator, "status": status, "severity": exp.severity, "details": details}


def run_expectations(expectations: list[Expectation]) -> DataFrame:
    results = [evaluate(e) for e in expectations]
    df = spark.createDataFrame(results, spark.table(DQ_METRICS).schema)
    df.write.format("delta").mode("append").saveAsTable(DQ_METRICS)
    return df


results = run_expectations(EXPECTATIONS)
display(results.select("table_name", "check_name", "check_type", "metric_value", "comparator", "threshold", "status", "details"))

summary = {r["status"]: r["count"] for r in results.groupBy("status").count().collect()}
print(f"run {run_id}: {summary}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Trend query on the metrics table
# MAGIC The thing a dashboard or an alert (SQL alert on `status = 'fail'`) would read:

# COMMAND ----------

display(
    spark.table(DQ_METRICS)
    .groupBy("check_name")
    .agg(F.count("*").alias("runs"), F.sum((F.col("status") == "fail").cast("int")).alias("fails"),
         F.sum((F.col("status") == "warn").cast("int")).alias("warns"),
         F.last("metric_value").alias("last_value"), F.max("checked_at").alias("last_checked"))
    .orderBy("check_name")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## How this maps to Delta Live Tables expectations
# MAGIC
# MAGIC | This notebook | DLT |
# MAGIC |---------------|-----|
# MAGIC | `warn` rule (row kept, counted) | `@dlt.expect("name", "expr")` — row retained, violation counted in the event log |
# MAGIC | `quarantine` rule (row removed from the good set) | `@dlt.expect_or_drop("name", "expr")` — row dropped; a separate table with the negated expectation is the usual quarantine pattern |
# MAGIC | CHECK constraint / `fail` expectation | `@dlt.expect_or_fail("name", "expr")` — pipeline update fails |
# MAGIC | rule list in one pass | `@dlt.expect_all({...})`, `expect_all_or_drop`, `expect_all_or_fail` |
# MAGIC | `gold.dq_metrics` | the pipeline **event log** (`event_type = 'flow_progress'`, `details.flow_progress.data_quality.expectations`) |
# MAGIC
# MAGIC DLT expectations are row-level only; table-level checks (counts, freshness, uniqueness) are still custom code
# MAGIC or a downstream query on the event log — which is why a metrics table like the one above is useful either way.

# COMMAND ----------

failed = [r["check_name"] for r in results.filter("status = 'fail'").collect()]
if failed and fail_on_error:
    raise RuntimeError(f"data quality FAILED: {failed}")
print("failed checks:", failed or "none")
