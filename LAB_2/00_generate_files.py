# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 2 / 00 — Landing files from the UCI *Online Retail* datasets
# MAGIC
# MAGIC Real transactional data of a UK online retailer, split into ~900–1000 small **daily CSV files** in the landing
# MAGIC zone of the lab storage base (`…/ochube/landing`), in five *waves*. Waves are ordered so that Auto Loader meets the
# MAGIC **old** column names first and the **new** ones later (schema evolution), then an added column and bad-typed values.
# MAGIC
# MAGIC | Source (UCI, CC BY 4.0) | Period | Columns |
# MAGIC |---|---|---|
# MAGIC | [Online Retail](https://archive.ics.uci.edu/dataset/352/online+retail) (id 352) — also `/databricks-datasets/online_retail/` | 2010-12-01 … 2011-12-09, 541 909 rows | `InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country` |
# MAGIC | [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) (id 502), sheet *Year 2009-2010* | 2009-12-01 … 2010-12-09, 525 461 rows | `Invoice, StockCode, Description, Quantity, InvoiceDate, Price, Customer ID, Country` |
# MAGIC
# MAGIC | Wave | Source rows | Schema | What changes | ≈ files* |
# MAGIC |---|---|---|---|---|
# MAGIC | `wave_01` | Online Retail, 2010-12-01 … 2011-05-31 | OLD | baseline — schema inferred here | ~230 |
# MAGIC | `wave_02` | Online Retail, 2011-06-01 … 2011-10-31 | OLD | none — plain incremental load | ~200 |
# MAGIC | `wave_03` | Online Retail II (2009-10), 2009-12-01 … 2010-05-31 | NEW | **renames** `InvoiceNo→Invoice`, `UnitPrice→Price`, `CustomerID→Customer ID` → 3 new columns, old ones NULL; in `rescue` mode the new names land in `_rescued_data` | ~220 |
# MAGIC | `wave_04` | Online Retail II (2009-10), 2010-06-01 … 2010-12-09 | NEW + `ingest_batch` | **added column** `ingest_batch` | ~230 |
# MAGIC | `wave_05` | Online Retail, 2011-11-01 … 2011-12-09 | NEW + `ingest_batch` | **bad types** derived from the raw data: every 3rd file writes `Customer ID` as pandas float text (`17850.0`), every 5th file writes `Quantity ≥ 1000` with a thousands separator (`"1,200"`) → `_rescued_data` | ~110 |
# MAGIC
# MAGIC \* one file per invoice day, days with more than `rows_per_file` rows are chunked (`…_p2.csv`); the exact count
# MAGIC is printed at the end (≈ 990 with the default `rows_per_file = 1500`).
# MAGIC
# MAGIC Paths (relative to the storage base from `config`, `abfss://unity-catalog@datalakeua6028dbx1.dfs.core.windows.net/ochube/`):
# MAGIC `raw/online_retail/` — cached downloads (zip/xlsx) and a parquet copy per source; `landing/retail_org/orders/wave_0N/orders_w0N_<date>_pK.csv` — Auto Loader input.
# MAGIC
# MAGIC Attribution: Chen, D. (2015). *Online Retail* and (2019) *Online Retail II*, UCI Machine Learning Repository, CC BY 4.0.

# COMMAND ----------

# MAGIC %pip install openpyxl==3.1.* --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./config

# COMMAND ----------

# MAGIC %md
# MAGIC ## Smoke test — storage reachable?
# MAGIC Creates `_smoke_test/` under the base path and lists it. If this fails, fix the external location / grants
# MAGIC before spending minutes on the download.

# COMMAND ----------

check_storage(BASE_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("base_path", BASE_PATH, "Storage base path (abfss://...)")
dbutils.widgets.text("raw_path", "raw/online_retail", "Raw cache path (relative to base)")
dbutils.widgets.text("landing_path", "landing/retail_org/orders", "Landing path (relative to base)")
dbutils.widgets.text("rows_per_file", "1500", "Max rows per file (days above are chunked)")
dbutils.widgets.dropdown("wave", "1", ["1", "2", "3", "4", "5", "all"], "Wave to generate")
dbutils.widgets.text("parallelism", "16", "Upload threads")
dbutils.widgets.dropdown("reset_landing", "false", ["false", "true"], "Delete the whole landing folder first")
dbutils.widgets.dropdown("reset_raw_cache", "false", ["false", "true"], "Re-download sources (ignore raw cache)")

base_path = dbutils.widgets.get("base_path").rstrip("/")
raw_path = dbutils.widgets.get("raw_path").strip("/")
landing_path = dbutils.widgets.get("landing_path").strip("/")
rows_per_file = int(dbutils.widgets.get("rows_per_file"))
wave_param = dbutils.widgets.get("wave")
parallelism = int(dbutils.widgets.get("parallelism"))
reset_landing = dbutils.widgets.get("reset_landing") == "true"
reset_raw_cache = dbutils.widgets.get("reset_raw_cache") == "true"

root = base_path
raw_root = f"{root}/{raw_path}"
landing_root = f"{root}/{landing_path}"
waves = [1, 2, 3, 4, 5] if wave_param == "all" else [int(wave_param)]

print(f"raw_root     = {raw_root}")
print(f"landing_root = {landing_root}")
print(f"waves        = {waves}, rows_per_file = {rows_per_file}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Wave plan
# MAGIC Declared as data so the header table above, the README and the code cannot drift apart.

# COMMAND ----------

OLD_COLUMNS = ["InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate", "UnitPrice", "CustomerID", "Country"]
NEW_COLUMNS = ["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country"]
OLD_TO_NEW = {"InvoiceNo": "Invoice", "UnitPrice": "Price", "CustomerID": "Customer ID"}

WAVES = {
    # wave: source, date_from, date_to (inclusive), schema, extra ingest_batch column, bad-typed values
    1: dict(source="online_retail", date_from="2010-12-01", date_to="2011-05-31", schema="old", ingest_batch=False, bad_types=False),
    2: dict(source="online_retail", date_from="2011-06-01", date_to="2011-10-31", schema="old", ingest_batch=False, bad_types=False),
    3: dict(source="online_retail_ii_2009_2010", date_from="2009-12-01", date_to="2010-05-31", schema="new", ingest_batch=False, bad_types=False),
    4: dict(source="online_retail_ii_2009_2010", date_from="2010-06-01", date_to="2010-12-31", schema="new", ingest_batch=True, bad_types=False),
    5: dict(source="online_retail", date_from="2011-11-01", date_to="2011-12-31", schema="new", ingest_batch=True, bad_types=True),
}

SOURCES = {
    "online_retail": dict(
        dbfs_csv="/databricks-datasets/online_retail/data-001/data.csv",
        uci_zip="https://archive.ics.uci.edu/static/public/352/online+retail.zip",
        xlsx_member="Online Retail.xlsx", sheet=0,
    ),
    "online_retail_ii_2009_2010": dict(
        dbfs_csv=None,
        uci_zip="https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip",
        xlsx_member="online_retail_II.xlsx", sheet="Year 2009-2010",
    ),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Source loading with a raw cache in ADLS
# MAGIC
# MAGIC Order of preference per source: parquet cache in `raw/online_retail/parquet/<source>/` → `/databricks-datasets`
# MAGIC CSV (Online Retail only) → UCI zip (cached in `raw/online_retail/` after the first download, parsed with
# MAGIC `pandas` + `openpyxl`; the 525k-row xlsx sheet takes ~3–5 min to parse, which is exactly why the parquet cache exists).
# MAGIC All files go through the driver's local disk (`/tmp`) and `dbutils.fs.cp`, because `pandas` cannot open `abfss://` directly.

# COMMAND ----------

import io
import os
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import pandas as pd

LOCAL = "/tmp/lab2_online_retail"
os.makedirs(LOCAL, exist_ok=True)


def fs_exists(path: str) -> bool:
    try:
        dbutils.fs.ls(path)
        return True
    except Exception as err:
        if "FileNotFound" in str(err) or "does not exist" in str(err):
            return False
        raise


def normalize(pdf: pd.DataFrame) -> pd.DataFrame:
    """Canonical in-memory form (OLD names, proper types) for both sources."""
    rename = {v: k for k, v in OLD_TO_NEW.items()}  # NEW -> OLD
    pdf = pdf.rename(columns=rename)[OLD_COLUMNS].copy()
    pdf["InvoiceNo"] = pdf["InvoiceNo"].astype(str)
    pdf["StockCode"] = pdf["StockCode"].astype(str)
    pdf["Description"] = pdf["Description"].astype("string").str.strip()
    pdf["Quantity"] = pd.to_numeric(pdf["Quantity"], errors="coerce").astype("Int64")
    pdf["UnitPrice"] = pd.to_numeric(pdf["UnitPrice"], errors="coerce").astype("float64")
    pdf["CustomerID"] = pd.to_numeric(pdf["CustomerID"], errors="coerce").astype("Int64")
    if not pd.api.types.is_datetime64_any_dtype(pdf["InvoiceDate"]):
        # /databricks-datasets CSV uses "12/1/10 8:26"; xlsx already has datetimes
        parsed = pd.to_datetime(pdf["InvoiceDate"], format="%m/%d/%y %H:%M", errors="coerce")
        if parsed.isna().mean() > 0.01:  # unexpected format -> let pandas guess (slower)
            parsed = pd.to_datetime(pdf["InvoiceDate"], errors="coerce")
        pdf["InvoiceDate"] = parsed
    pdf = pdf.dropna(subset=["InvoiceDate"]).sort_values(["InvoiceDate", "InvoiceNo"]).reset_index(drop=True)
    return pdf


def download_uci_zip(source: str) -> str:
    """Returns local path of the xlsx inside the UCI zip; zip is cached in raw_root."""
    cfg = SOURCES[source]
    zip_name = cfg["uci_zip"].rsplit("/", 1)[-1].replace("+", "_")
    raw_zip = f"{raw_root}/{zip_name}"
    local_zip = f"{LOCAL}/{zip_name}"
    if fs_exists(raw_zip) and not reset_raw_cache:
        print(f"  raw cache hit: {raw_zip}")
        dbutils.fs.cp(raw_zip, f"file:{local_zip}")
    else:
        print(f"  downloading {cfg['uci_zip']} ...")
        req = urllib.request.Request(cfg["uci_zip"], headers={"User-Agent": "Mozilla/5.0 (Databricks lab)"})
        with urllib.request.urlopen(req, timeout=120) as resp, open(local_zip, "wb") as out:
            out.write(resp.read())
        dbutils.fs.cp(f"file:{local_zip}", raw_zip)
        print(f"  cached to {raw_zip}")
    with zipfile.ZipFile(local_zip) as zf:
        member = next(n for n in zf.namelist() if n.endswith(".xlsx"))
        zf.extract(member, LOCAL)
    return os.path.join(LOCAL, member)


def load_source(source: str) -> pd.DataFrame:
    cfg = SOURCES[source]
    parquet_dir = f"{raw_root}/parquet/{source}"
    local_parquet = f"{LOCAL}/{source}.parquet"

    if fs_exists(parquet_dir) and not reset_raw_cache:
        print(f"[{source}] parquet cache hit")
        dbutils.fs.cp(f"{parquet_dir}/data.parquet", f"file:{local_parquet}")
        return pd.read_parquet(local_parquet)

    if cfg["dbfs_csv"] and fs_exists(cfg["dbfs_csv"]):
        print(f"[{source}] reading {cfg['dbfs_csv']}")
        pdf = spark.read.option("header", "true").csv(cfg["dbfs_csv"]).toPandas()
    else:
        xlsx = download_uci_zip(source)
        print(f"[{source}] parsing {os.path.basename(xlsx)} sheet={cfg['sheet']!r} (several minutes) ...")
        started = datetime.now()
        pdf = pd.read_excel(xlsx, sheet_name=cfg["sheet"], engine="openpyxl")
        print(f"  parsed {len(pdf):,} rows in {(datetime.now() - started).total_seconds():.0f}s")

    pdf = normalize(pdf)
    pdf.to_parquet(local_parquet, index=False)
    dbutils.fs.cp(f"file:{local_parquet}", f"{parquet_dir}/data.parquet")
    print(f"[{source}] {len(pdf):,} rows, {pdf['InvoiceDate'].min():%Y-%m-%d} … {pdf['InvoiceDate'].max():%Y-%m-%d}; parquet cached at {parquet_dir}")
    return pdf

# COMMAND ----------

# MAGIC %md
# MAGIC ## Splitting a wave into daily files
# MAGIC
# MAGIC Pure functions (no Spark/dbutils) — unit-testable. `render_file` returns the CSV text for one chunk, applying the
# MAGIC wave's schema variant:
# MAGIC * `old` → original 2010–11 header; `new` → Online Retail II header (renamed columns);
# MAGIC * `ingest_batch` → extra trailing column `wave_0N`;
# MAGIC * `bad_types` → file index `% 3 == 0`: `Customer ID` as float text (`17850.0`, how pandas reads the xlsx);
# MAGIC   file index `% 5 == 0`: `Quantity` with a thousands separator for |Quantity| ≥ 1000 (`"1,200"`).

# COMMAND ----------

def wave_slice(pdf: pd.DataFrame, cfg: dict) -> pd.DataFrame:
    start, end = pd.Timestamp(cfg["date_from"]), pd.Timestamp(cfg["date_to"]) + pd.Timedelta(days=1)
    return pdf[(pdf["InvoiceDate"] >= start) & (pdf["InvoiceDate"] < end)]


def chunk_by_day(pdf: pd.DataFrame, max_rows: int):
    """Yields (date, part_no, chunk) — one file per invoice day, chunked when a day exceeds max_rows."""
    for day, day_df in pdf.groupby(pdf["InvoiceDate"].dt.date, sort=True):
        for part, start in enumerate(range(0, len(day_df), max_rows), start=1):
            yield day, part, day_df.iloc[start:start + max_rows]


def render_file(chunk: pd.DataFrame, cfg: dict, wave: int, file_index: int) -> str:
    out = chunk.copy()
    out["InvoiceDate"] = out["InvoiceDate"].dt.strftime("%Y-%m-%d %H:%M:%S")
    if cfg["bad_types"] and file_index % 3 == 0:
        out["CustomerID"] = out["CustomerID"].astype("Float64").map(lambda v: "" if pd.isna(v) else f"{v:.1f}")
    if cfg["bad_types"] and file_index % 5 == 0:
        out["Quantity"] = out["Quantity"].map(lambda q: "" if pd.isna(q) else (f"{q:,}" if abs(q) >= 1000 else str(q)))
    if cfg["schema"] == "new":
        out = out.rename(columns=OLD_TO_NEW)[NEW_COLUMNS]
    else:
        out = out[OLD_COLUMNS]
    if cfg["ingest_batch"]:
        out["ingest_batch"] = f"wave_{wave:02d}"
    buf = io.StringIO()
    out.to_csv(buf, index=False, lineterminator="\n")
    return buf.getvalue()


def build_wave_files(pdf: pd.DataFrame, wave: int, cfg: dict, max_rows: int) -> list[tuple[str, str]]:
    """[(file_name, csv_text), ...] for one wave."""
    files = []
    for i, (day, part, chunk) in enumerate(chunk_by_day(wave_slice(pdf, cfg), max_rows), start=1):
        name = f"orders_w{wave:02d}_{day:%Y-%m-%d}_p{part}.csv"
        files.append((name, render_file(chunk, cfg, wave, i)))
    return files

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate and upload
# MAGIC Each wave folder is removed and rewritten (idempotent per wave); `reset_landing=true` wipes the whole landing root first.
# MAGIC Uploads use `dbutils.fs.put` in a thread pool — deterministic file names, exact header control, no `_committed_*` side files.

# COMMAND ----------

if reset_landing:
    print(f"Deleting {landing_root} ...")
    dbutils.fs.rm(landing_root, recurse=True)

sources_cache: dict[str, pd.DataFrame] = {}
summary = []

for wave in waves:
    cfg = WAVES[wave]
    if cfg["source"] not in sources_cache:
        sources_cache[cfg["source"]] = load_source(cfg["source"])
    files = build_wave_files(sources_cache[cfg["source"]], wave, cfg, rows_per_file)

    wave_dir = f"{landing_root}/wave_{wave:02d}"
    dbutils.fs.rm(wave_dir, recurse=True)
    started = datetime.now()

    def upload(item):
        name, text = item
        dbutils.fs.put(f"{wave_dir}/{name}", text, overwrite=True)
        return len(text)

    with ThreadPoolExecutor(max_workers=parallelism) as pool:
        total_bytes = sum(pool.map(upload, files))

    rows = len(wave_slice(sources_cache[cfg["source"]], cfg))
    header = files[0][1].split("\n", 1)[0] if files else ""
    summary.append({"wave": f"wave_{wave:02d}", "files": len(files), "rows": rows, "kb": round(total_bytes / 1024),
                    "seconds": round((datetime.now() - started).total_seconds()), "header": header})
    print(summary[-1])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify landing zone

# COMMAND ----------

from pyspark.sql import functions as F

listing = spark.createDataFrame(
    [(f.path, f.name, f.size) for w in dbutils.fs.ls(landing_root) for f in dbutils.fs.ls(w.path) if f.name.endswith(".csv")],
    "path STRING, name STRING, size LONG",
).withColumn("wave", F.regexp_extract("path", r"(wave_\d+)", 1))

display(listing.groupBy("wave").agg(F.count("*").alias("files"), F.round(F.sum("size") / 1024 / 1024, 1).alias("MB")).orderBy("wave"))
print(f"TOTAL files in landing: {listing.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC First line (header) of one file per wave — this is what Auto Loader sees:

# COMMAND ----------

for w in sorted(dbutils.fs.ls(landing_root), key=lambda f: f.name):
    sample = next(f for f in dbutils.fs.ls(w.path) if f.name.endswith(".csv"))
    print(f"--- {w.name}{sample.name}")
    print(dbutils.fs.head(sample.path, 400))
