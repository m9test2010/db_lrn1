"""Local checks for portable notebook logic; Databricks services are not emulated."""
import ast
import json
import pathlib
import tempfile

import pandas as pd

ROOT = pathlib.Path(__file__).parent


def definitions(filename, names, context):
    tree = ast.parse((ROOT / filename).read_text(encoding="utf-8"))
    nodes = [node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names]
    assert {node.name for node in nodes} == set(names)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), filename, "exec"), context)


def check_generation():
    import io
    ctx = {"pd": pd, "io": io}
    ctx.update(OLD_COLUMNS=["InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate", "UnitPrice", "CustomerID", "Country"],
               NEW_COLUMNS=["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country"],
               OLD_TO_NEW={"InvoiceNo": "Invoice", "UnitPrice": "Price", "CustomerID": "Customer ID"})
    definitions("00_generate_files.py", ["normalize", "wave_slice", "chunk_by_day", "render_file", "build_wave_files"], ctx)
    sample = pd.DataFrame([["123", "X", "Item", 1200, "2011-06-02 12:00:00", 1.5, 42, "GB"]], columns=ctx["OLD_COLUMNS"])
    df = ctx["normalize"](sample)
    cfg = dict(date_from="2011-06-01", date_to="2011-10-31", schema="new", ingest_batch=True, bad_types=False)
    files = ctx["build_wave_files"](df, 4, cfg, 1500)
    assert len(files) == 1 and "Invoice,StockCode" in files[0][1] and "Customer ID,Country,ingest_batch" in files[0][1]
    assert "wave_04" in files[0][1]
    print("PASS: normalization, date filtering and evolved CSV generation")


def check_retry():
    class Query:
        def awaitTermination(self):
            raise RuntimeError("UnknownFieldException")
    ctx = {"time": __import__("time"), "trigger_mode": "availableNow"}
    definitions("01_autoloader_ingest.py", ["is_schema_evolution_failure", "run_until_done"], ctx)
    try:
        ctx["run_until_done"](lambda: Query(), max_restarts=2)
    except RuntimeError as err:
        assert "did not complete" in str(err)
    else:
        raise AssertionError("Schema evolution retry exhaustion must fail")
    print("PASS: exhausted schema evolution retries fail")


def check_job():
    job = json.loads((ROOT / "05_streaming_job.json").read_text(encoding="utf-8"))
    assert job["max_concurrent_runs"] == 1 and job["schedule"]["quartz_cron_expression"]
    assert all(t["notebook_task"]["base_parameters"]["trigger_mode"] == "availableNow" for t in job["tasks"])
    print("PASS: job JSON and availableNow configuration (Event Hub placeholders remain)")


def check_producer():
    import random
    import uuid
    from collections import defaultdict
    from datetime import datetime, timezone

    class EventData:
        def __init__(self, value):
            self.value = json.loads(value)
    class Batch:
        def __init__(self, key):
            self.key, self.items = key, []
        def add(self, data):
            if len(self.items) == 1:
                raise ValueError("full")
            self.items.append(data.value)
    class Client:
        def __init__(self):
            self.sent = []
        def create_batch(self, partition_key):
            return Batch(partition_key)
        def send_batch(self, batch):
            self.sent.append((batch.key, batch.items))

    ctx = dict(json=json, random=random, uuid=uuid, datetime=datetime, timezone=timezone,
               Iterator=__import__("typing").Iterator, defaultdict=defaultdict, EventData=EventData,
               PRODUCER_ID="test", SCHEMA_VERSION=1, COUNTRIES=["GB"], CURRENCIES={"GB": "GBP"},
               LIFECYCLE=["order_created", "order_paid", "order_shipped", "order_delivered"])
    definitions("03_eventhub_producer.py", ["now_iso", "envelope", "synthetic_events", "send_events"], ctx)
    gen = ctx["synthetic_events"](random.Random(7))
    events = [next(gen) for _ in range(100)]
    client = Client()
    assert ctx["send_events"](client, events, "synthetic") == len(events)
    assert all(item["payload"]["order_id"] == key for key, batch in client.sent for item in batch)
    assert sum(len(batch) for _, batch in client.sent) == 100
    print("PASS: synthetic events, partition keys and full-batch handling")


def check_reload_retry():
    class Expr:
        def alias(self, _): return self
    class Functions:
        def col(self, _): return Expr()
        def current_timestamp(self): return Expr()
        def current_date(self): return Expr()
    class Writer:
        def __init__(self, reader): self.reader = reader
        def format(self, *_): return self
        def option(self, *_): return self
        def outputMode(self, *_): return self
        def queryName(self, *_): return self
        def trigger(self, **_): return self
        def toTable(self, *_):
            if self.reader.loads == 1:
                raise RuntimeError("UnknownFieldException")
            return self
        def awaitTermination(self): pass
    class DataFrame:
        columns = ["Customer ID"]
        def __init__(self, reader): self.writeStream = Writer(reader)
        def withColumnRenamed(self, *_): return self
        def withColumn(self, *_): return self
    class Reader:
        loads = 0
        def format(self, *_): return self
        def option(self, *_): return self
        def load(self, *_):
            self.loads += 1
            return DataFrame(self)
    reader = Reader()
    spark = type("Spark", (), {"readStream": reader})()
    ctx = dict(spark=spark, F=Functions(), file_format="csv", schema_location="schema", max_files_per_trigger=10,
               landing_root="source", checkpoint="checkpoint", query_name="q", fqn="target")
    definitions("02_checkpoint_reload.py", ["run_ingest"], ctx)
    ctx["run_ingest"]()
    assert reader.loads == 2
    print("PASS: reload rebuilds source schema after evolution")


if __name__ == "__main__":
    check_generation()
    check_retry()
    check_job()
    check_producer()
    check_reload_retry()
