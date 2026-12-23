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
# MAGIC Paths: landing `<base>/landing/retail_org/orders/wave_0N/orders_w0N_<date>_pK.csv` (ADLS, the Auto Loader input;
# MAGIC `<base>` = `abfss://unity-catalog@datalakeua6028dbx1.dfs.core.windows.net/ochube`). Scratch space — downloads, parquet
# MAGIC cache, staging of each wave before upload — is the UC managed volume `dbr_retraining_ua6028_1.ochube_bronze.lab2_scratch`
# MAGIC (`/Volumes/.../lab2_scratch/raw/online_retail/`, `/Volumes/.../lab2_scratch/landing/`), created on demand.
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
dbutils.widgets.text("scratch_volume", SCRATCH_VOLUME_FQN, "Scratch volume (catalog.schema.volume)")
dbutils.widgets.text("landing_path", "landing/retail_org/orders", "Landing path (relative to base)")
dbutils.widgets.text("rows_per_file", "1500", "Max rows per file (days above are chunked)")
dbutils.widgets.dropdown("wave", "1", ["1", "2", "3", "4", "5", "all"], "Wave to generate")
dbutils.widgets.dropdown("reset_landing", "false", ["false", "true"], "Delete the whole landing folder first")
dbutils.widgets.dropdown("reset_raw_cache", "false", ["false", "true"], "Re-download sources (ignore raw cache)")

base_path = dbutils.widgets.get("base_path").rstrip("/")
scratch_volume = dbutils.widgets.get("scratch_volume").strip()
landing_path = dbutils.widgets.get("landing_path").strip("/")
rows_per_file = int(dbutils.widgets.get("rows_per_file"))
wave_param = dbutils.widgets.get("wave")
reset_landing = dbutils.widgets.get("reset_landing") == "true"
reset_raw_cache = dbutils.widgets.get("reset_raw_cache") == "true"

root = base_path
landing_root = f"{root}/{landing_path}"
waves = [1, 2, 3, 4, 5] if wave_param == "all" else [int(wave_param)]

SCRATCH = ensure_volume(scratch_volume, root)  # CREATE SCHEMA/VOLUME IF NOT EXISTS -> /Volumes/<catalog>/<schema>/<volume>
RAW = f"{SCRATCH}/raw/online_retail"
STAGING = f"{SCRATCH}/landing"
dbutils.fs.mkdirs(RAW)      # /Volumes paths are valid for dbutils.fs as well as for open()/pandas
dbutils.fs.mkdirs(STAGING)

print(f"scratch      = {SCRATCH} (raw cache: {RAW}, staging: {STAGING})")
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
        # The Databricks sample can contain only a subset of the dataset. Use UCI for all waves.
        dbfs_csv=None,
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
# MAGIC ## Source loading with a raw cache in the scratch volume
# MAGIC
# MAGIC Order of preference per source: parquet cache `<volume>/raw/online_retail/<source>.parquet` → UCI zip (downloaded
# MAGIC with `urllib` straight into the volume, parsed with `pandas` + `openpyxl`; the 525k-row xlsx sheet takes ~3–5 min,
# MAGIC which is exactly why the parquet cache exists). Incomplete Online Retail caches are rebuilt from UCI.
# MAGIC
# MAGIC Why a **UC volume** and not `/tmp`: `pandas`/`open()`/`zipfile` need a POSIX path, `dbutils.fs` needs a
# MAGIC DBFS-style path — `/Volumes/<catalog>/<schema>/<volume>/…` is both. On serverless compute `dbutils.fs` refuses
# MAGIC `file:/tmp` (`LocalFilesystemAccessDeniedException`), and the same code path works on classic clusters.
# MAGIC
# MAGIC **No Spark DataFrames in this notebook** — only `pandas` + `dbutils.fs` (+ the DDL in `ensure_volume`). On serverless
# MAGIC (Spark Connect) `spark.read.csv(...).toPandas()` fails with `TypeError: Object of type PlanMetrics is not JSON serializable`,
# MAGIC and a Spark session is not needed for 45 MB of CSV anyway.

# COMMAND ----------

import io
import os
import urllib.request
import zipfile
import shutil
from datetime import datetime

import pandas as pd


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
    """Returns the path of the xlsx inside the UCI zip; the zip is cached in the scratch volume."""
    cfg = SOURCES[source]
    zip_path = f"{RAW}/{cfg['uci_zip'].rsplit('/', 1)[-1].replace('+', '_')}"
    if os.path.exists(zip_path) and not reset_raw_cache:
        print(f"  raw cache hit: {zip_path}")
    else:
        print(f"  downloading {cfg['uci_zip']} -> {zip_path} ...")
        req = urllib.request.Request(cfg["uci_zip"], headers={"User-Agent": "Mozilla/5.0 (Databricks lab)"})
        with urllib.request.urlopen(req, timeout=120) as resp, open(zip_path, "wb") as out:
            shutil.copyfileobj(resp, out)
    with zipfile.ZipFile(zip_path) as zf:
        member = next(n for n in zf.namelist() if n.endswith(".xlsx"))
        zf.extract(member, RAW)
    return os.path.join(RAW, member)


def load_source(source: str) -> pd.DataFrame:
    cfg = SOURCES[source]
    parquet_path = f"{RAW}/{source}.parquet"

    if os.path.exists(parquet_path) and not reset_raw_cache:
        print(f"[{source}] parquet cache hit: {parquet_path}")
        cached = pd.read_parquet(parquet_path)
        if source != "online_retail" or cached["InvoiceDate"].max() >= pd.Timestamp("2011-12-01"):
            return cached
        print(f"[{source}] cache is incomplete (last date: {cached['InvoiceDate'].max()}); downloading full UCI dataset")

    if cfg["dbfs_csv"] and fs_exists(cfg["dbfs_csv"]):
        csv_path = f"{RAW}/{source}.csv"
        if not os.path.exists(csv_path) or reset_raw_cache:
            print(f"[{source}] copying dbfs:{cfg['dbfs_csv']} -> {csv_path}")
            dbutils.fs.cp(f"dbfs:{cfg['dbfs_csv']}", csv_path)
        print(f"[{source}] reading {csv_path} with pandas (latin-1)")
        pdf = pd.read_csv(csv_path, encoding="ISO-8859-1", dtype=str, keep_default_na=False, na_values=[""])
    else:
        xlsx = download_uci_zip(source)
        print(f"[{source}] parsing {os.path.basename(xlsx)} sheet={cfg['sheet']!r} (several minutes) ...")
        started = datetime.now()
        pdf = pd.read_excel(xlsx, sheet_name=cfg["sheet"], engine="openpyxl")
        print(f"  parsed {len(pdf):,} rows in {(datetime.now() - started).total_seconds():.0f}s")

    pdf = normalize(pdf)
    try:
        pdf.to_parquet(parquet_path, index=False)
        cache_note = f"parquet cached at {parquet_path}"
    except Exception as err:  # the cache is an optimisation only
        cache_note = f"parquet cache NOT written ({str(err).splitlines()[0][:120]})"
    print(f"[{source}] {len(pdf):,} rows, {pdf['InvoiceDate'].min():%Y-%m-%d} … {pdf['InvoiceDate'].max():%Y-%m-%d}; {cache_note}")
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
# MAGIC Files are rendered with plain Python into the scratch volume (`<volume>/landing/wave_0N/`) and uploaded to the
# MAGIC ADLS landing zone with **one** recursive `dbutils.fs.cp` per wave — deterministic file names, exact header control,
# MAGIC no `_committed_*` side files, no Spark and no threads (Spark Connect / serverless `dbutils` are not thread-safe).
# MAGIC If the recursive copy fails, the notebook falls back to sequential `dbutils.fs.put`. The staging folder is removed afterwards.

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
    if not files:
        dates = sources_cache[cfg["source"]]["InvoiceDate"]
        raise ValueError(
            f"wave_{wave:02d}: no rows for {cfg['date_from']} through {cfg['date_to']}; "
            f"source {cfg['source']} has {len(dates)} rows, dates {dates.min()} through {dates.max()}. "
            "Inspect the source and its parquet cache before retrying."
        )

    wave_dir = f"{landing_root}/wave_{wave:02d}"
    staging_dir = f"{STAGING}/wave_{wave:02d}"
    dbutils.fs.rm(wave_dir, recurse=True)
    shutil.rmtree(staging_dir, ignore_errors=True)
    os.makedirs(staging_dir, exist_ok=True)
    started = datetime.now()

    total_bytes = 0
    for name, text in files:
        with open(f"{staging_dir}/{name}", "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
        total_bytes += len(text.encode("utf-8"))

    try:
        dbutils.fs.cp(staging_dir, wave_dir, recurse=True)
        uploaded = sum(1 for f in dbutils.fs.ls(wave_dir) if f.name.endswith(".csv"))
        if uploaded != len(files):
            raise RuntimeError(f"recursive copy uploaded {uploaded} of {len(files)} files")
    except Exception as err:
        print(f"  recursive dbutils.fs.cp not usable ({str(err).splitlines()[0][:120]}); falling back to dbutils.fs.put per file")
        dbutils.fs.rm(wave_dir, recurse=True)
        for i, (name, text) in enumerate(files, 1):
            dbutils.fs.put(f"{wave_dir}/{name}", text, overwrite=True)
            if i % 50 == 0:
                print(f"  {i}/{len(files)} files uploaded")
    shutil.rmtree(staging_dir, ignore_errors=True)

    rows = len(wave_slice(sources_cache[cfg["source"]], cfg))
    header = files[0][1].split("\n", 1)[0] if files else ""
    summary.append({"wave": f"wave_{wave:02d}", "files": len(files), "rows": rows, "kb": round(total_bytes / 1024),
                    "seconds": round((datetime.now() - started).total_seconds()), "header": header})
    print(summary[-1])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify landing zone

# COMMAND ----------

listing = pd.DataFrame(
    [(w.name.rstrip("/"), f.name, f.size)
     for w in dbutils.fs.ls(landing_root) if w.name.startswith("wave_")
     for f in dbutils.fs.ls(w.path) if f.name.endswith(".csv")],
    columns=["wave", "name", "size"],
)
per_wave = listing.groupby("wave").agg(files=("name", "count"), MB=("size", lambda x: round(x.sum() / 1024 / 1024, 1))).reset_index()
display(per_wave)
print(f"TOTAL files in landing: {len(listing)}")

# COMMAND ----------

# MAGIC %md
# MAGIC First line (header) of one file per wave — this is what Auto Loader sees:

# COMMAND ----------

for w in sorted(dbutils.fs.ls(landing_root), key=lambda f: f.name):
    if not w.isDir() or not w.name.startswith("wave_"):
        continue
    entries = dbutils.fs.ls(w.path)
    sample = next((f for f in entries if f.name.endswith(".csv")), None)
    if sample is None:
        print(f"--- {w.name}: no CSV files directly in this folder; entries: {[f.name for f in entries]}")
        continue
    print(f"--- {w.name}{sample.name}")
    print(dbutils.fs.head(sample.path, 400))
