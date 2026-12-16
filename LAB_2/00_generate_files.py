# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 2 / 00 — Generate landing files (retail orders)
# MAGIC
# MAGIC Produces ~1000 small CSV (or JSON Lines) files in the **landing** zone of the personal
# MAGIC `ochube` container, in several *waves*. Each wave lands in its own sub-folder, so you can
# MAGIC generate one wave, run `01_autoloader_ingest`, look at the result, generate the next wave, etc.
# MAGIC
# MAGIC | Wave | Schema change | What Auto Loader will show |
# MAGIC |------|---------------|----------------------------|
# MAGIC | 1 | baseline: `order_id, customer_id, order_ts, product_id, quantity, unit_price, country, status` | initial schema inference |
# MAGIC | 2 | same as wave 1 | plain incremental load (no evolution) |
# MAGIC | 3 | **new column** `payment_method` | `addNewColumns` → stream stops once, schema evolves, restart continues |
# MAGIC | 4 | **rename** `unit_price` → `price` | `price` is a new column, `unit_price` becomes NULL; in `rescue` mode `price` lands in `_rescued_data` |
# MAGIC | 5 | ~5 % rows with non-numeric `quantity` (`"N/A"`) | type mismatch → value goes to `_rescued_data` |
# MAGIC
# MAGIC Paths follow Lab 1 conventions:
# MAGIC `abfss://ochube@datalakeua6028dbx.dfs.core.windows.net/landing/retail_org/orders/wave_0N/orders_w0N_0001.csv`.
# MAGIC
# MAGIC Files are written from the driver with `dbutils.fs.put` (thread pool) instead of a Spark write:
# MAGIC this gives deterministic file names, exact control over headers / JSON types per wave and
# MAGIC no `_committed_*` side files. 1000 files × ~2 KB is small enough for that.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("storage_account", "datalakeua6028dbx", "Storage account")
dbutils.widgets.text("container", "ochube", "Container")
dbutils.widgets.text("landing_path", "landing/retail_org/orders", "Landing path (relative to container)")
dbutils.widgets.dropdown("file_format", "csv", ["csv", "json"], "File format")
dbutils.widgets.text("files_per_wave", "200", "Files per wave")
dbutils.widgets.text("rows_per_file", "20", "Rows per file")
dbutils.widgets.dropdown("wave", "1", ["1", "2", "3", "4", "5", "all"], "Wave to generate")
dbutils.widgets.text("seed", "42", "Random seed")
dbutils.widgets.text("parallelism", "16", "Upload threads")
dbutils.widgets.dropdown("reset_landing", "false", ["false", "true"], "Delete landing folder first")

storage_account = dbutils.widgets.get("storage_account")
container = dbutils.widgets.get("container")
landing_path = dbutils.widgets.get("landing_path").strip("/")
file_format = dbutils.widgets.get("file_format")
files_per_wave = int(dbutils.widgets.get("files_per_wave"))
rows_per_file = int(dbutils.widgets.get("rows_per_file"))
wave_param = dbutils.widgets.get("wave")
seed = int(dbutils.widgets.get("seed"))
parallelism = int(dbutils.widgets.get("parallelism"))
reset_landing = dbutils.widgets.get("reset_landing") == "true"

root = f"abfss://{container}@{storage_account}.dfs.core.windows.net"
landing_root = f"{root}/{landing_path}"
waves = [1, 2, 3, 4, 5] if wave_param == "all" else [int(wave_param)]

print(f"landing_root = {landing_root}")
print(f"file_format  = {file_format}")
print(f"waves        = {waves}  ({files_per_wave} files x {rows_per_file} rows each)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Row and file generators
# MAGIC
# MAGIC Pure-Python (no extra libraries) so the notebook runs on any cluster, including serverless.
# MAGIC The dict key order of a row defines the column order / CSV header for that wave.

# COMMAND ----------

import csv
import io
import json
import random
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

COUNTRIES = ["UA", "PL", "DE", "US", "GB", "FR", "ES", "IT"]
STATUSES = ["created", "paid", "shipped", "delivered", "cancelled"]
PAYMENT_METHODS = ["card", "paypal", "apple_pay", "cash_on_delivery"]


def wave_columns(wave: int) -> list[str]:
    cols = ["order_id", "customer_id", "order_ts", "product_id", "quantity",
            "price" if wave >= 4 else "unit_price",  # wave 4: RENAMED column
            "country", "status"]
    if wave >= 3:
        cols.append("payment_method")  # wave 3: NEW column
    return cols


def make_row(wave: int, rng: random.Random) -> dict:
    base_ts = datetime(2026, 12, 1) + timedelta(days=wave - 1)
    row = {
        "order_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "customer_id": f"C{rng.randint(1, 5000):05d}",
        "order_ts": (base_ts + timedelta(seconds=rng.randint(0, 86_399))).strftime("%Y-%m-%d %H:%M:%S"),
        "product_id": f"P{rng.randint(1, 300):04d}",
        "quantity": rng.randint(1, 10),
        "unit_price": round(rng.uniform(1.5, 499.0), 2),
        "country": rng.choice(COUNTRIES),
        "status": rng.choice(STATUSES),
    }
    if wave >= 3:
        row["payment_method"] = rng.choice(PAYMENT_METHODS)
    if wave >= 4:
        row["price"] = row.pop("unit_price")
    if wave >= 5 and rng.random() < 0.05:
        row["quantity"] = "N/A"  # wave 5: type mismatch -> _rescued_data
    return {c: row[c] for c in wave_columns(wave)}


def render_file(rows: list[dict], fmt: str) -> str:
    if fmt == "csv":
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
        return buf.getvalue()
    # JSON Lines: ints stay ints, "N/A" stays a string -> real mixed types for the rescue demo
    return "\n".join(json.dumps(r) for r in rows) + "\n"


def build_wave(wave: int) -> list[tuple[str, str]]:
    """Returns [(path, content), ...] for one wave; deterministic for a given seed."""
    rng = random.Random(seed * 100 + wave)
    wave_dir = f"{landing_root}/wave_{wave:02d}"
    files = []
    for i in range(1, files_per_wave + 1):
        rows = [make_row(wave, rng) for _ in range(rows_per_file)]
        files.append((f"{wave_dir}/orders_w{wave:02d}_{i:04d}.{file_format}", render_file(rows, file_format)))
    return files

# COMMAND ----------

# MAGIC %md
# MAGIC ## Upload waves

# COMMAND ----------

if reset_landing:
    print(f"Deleting {landing_root} ...")
    dbutils.fs.rm(landing_root, recurse=True)


def upload(file: tuple[str, str]) -> int:
    path, content = file
    dbutils.fs.put(path, content, overwrite=True)
    return len(content)


for wave in waves:
    files = build_wave(wave)
    started = datetime.now()
    with ThreadPoolExecutor(max_workers=parallelism) as pool:
        total_bytes = sum(pool.map(upload, files))
    elapsed = (datetime.now() - started).total_seconds()
    print(f"wave {wave}: {len(files)} files, {total_bytes/1024:.1f} KB, {elapsed:.1f}s, columns = {wave_columns(wave)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify landing zone

# COMMAND ----------

from pyspark.sql import functions as F

listing = (
    spark.createDataFrame(
        [(f.path, f.name, f.size) for w in dbutils.fs.ls(landing_root) for f in dbutils.fs.ls(w.path)],
        "path STRING, name STRING, size LONG",
    )
    .filter(F.col("name").endswith(f".{file_format}"))
    .withColumn("wave", F.regexp_extract("path", r"(wave_\d+)", 1))
)

display(listing.groupBy("wave").agg(F.count("*").alias("files"), F.sum("size").alias("bytes")).orderBy("wave"))
print(f"TOTAL files: {listing.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC Peek at the first lines of one file per wave to see the header / key differences:

# COMMAND ----------

for w in sorted(dbutils.fs.ls(landing_root), key=lambda f: f.name):
    sample = next(f for f in dbutils.fs.ls(w.path) if f.name.endswith(f".{file_format}"))
    print(f"--- {w.name}{sample.name}")
    print(dbutils.fs.head(sample.path, 300))
