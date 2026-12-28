"""Download UCI datasets and verify wave generation against real source data."""
import io
import json
import tempfile
import urllib.request
import zipfile
from pathlib import Path
import pandas as pd
from local_checks import definitions

ctx = {"pd": pd, "io": io}
ctx.update(OLD_COLUMNS=["InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate", "UnitPrice", "CustomerID", "Country"],
           NEW_COLUMNS=["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country"],
           OLD_TO_NEW={"InvoiceNo": "Invoice", "UnitPrice": "Price", "CustomerID": "Customer ID"})
definitions("00_generate_files.py", ["normalize", "wave_slice", "chunk_by_day", "render_file", "build_wave_files"], ctx)
datasets = [
    ("https://archive.ics.uci.edu/static/public/352/online+retail.zip", 0,
     [(1, "2010-12-01", "2011-05-31", "old", False, False),
      (2, "2011-06-01", "2011-10-31", "old", False, False),
      (5, "2011-11-01", "2011-12-31", "new", True, True)]),
    ("https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip", "Year 2009-2010",
     [(3, "2009-12-01", "2010-05-31", "new", False, False),
      (4, "2010-06-01", "2010-12-31", "new", True, False)]),
]
with tempfile.TemporaryDirectory() as temp:
    for url, sheet, waves in datasets:
        archive = Path(temp) / "data.zip"
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Databricks lab local check"}), timeout=120) as response:
            archive.write_bytes(response.read())
        with zipfile.ZipFile(archive) as zf:
            member = next(name for name in zf.namelist() if name.endswith(".xlsx"))
            extracted = zf.extract(member, temp)
        df = ctx["normalize"](pd.read_excel(extracted, sheet_name=sheet, engine="openpyxl"))
        print(f"source rows={len(df)} dates={df.InvoiceDate.min()}..{df.InvoiceDate.max()}", flush=True)
        for wave, start, end, schema, batch, bad in waves:
            cfg = dict(date_from=start, date_to=end, schema=schema, ingest_batch=batch, bad_types=bad)
            files = ctx["build_wave_files"](df, wave, cfg, 1500)
            assert files, f"wave {wave} is empty"
            print(f"wave {wave}: rows={len(ctx['wave_slice'](df, cfg))} files={len(files)} header={files[0][1].splitlines()[0]}", flush=True)
print("PASS: all five waves generated from UCI datasets", flush=True)
