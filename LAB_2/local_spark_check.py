"""Exercise Structured Streaming file ingestion and checkpoint recovery with local Spark."""
import pathlib
import tempfile
import ast
from pyspark.sql import SparkSession
from pyspark.sql import types as T
from pyspark.sql import functions as F

spark = SparkSession.builder.master("local[2]").appName("lab2-local-check").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
notebook = pathlib.Path(__file__).with_name("04_eventhub_consumer.py")
tree = ast.parse(notebook.read_text(encoding="utf-8"))
nodes = [node for node in tree.body if
         (isinstance(node, ast.FunctionDef) and node.name == "parse_events") or
         (isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "envelope_schema" for t in node.targets))]
ctx = {"F": F, "T": T, "dedupe": False}
exec(compile(ast.Module(body=nodes, type_ignores=[]), str(notebook), "exec"), ctx)
spark.conf.set("spark.sql.ansi.enabled", "true")
input_schema = "value BINARY, key BINARY, partition INT, offset LONG, timestamp TIMESTAMP, topic STRING"
from datetime import datetime
raw = spark.createDataFrame([
    (b'{"event_id":"abc","event_ts":"not-a-date","payload":{"order_id":"1"}}', None, 0, 1, datetime(2026, 1, 1), "events"),
    (b'not-json', None, 0, 2, datetime(2026, 1, 1), "events"),
], input_schema)
parsed = ctx["parse_events"](raw).orderBy("kafka_offset").collect()
assert parsed[0].event_id == "abc" and parsed[0].event_ts is None and parsed[0].is_valid
assert parsed[0].payload and "order_id" in parsed[0].payload
assert not parsed[1].is_valid and parsed[1].event_id and parsed[1].value_raw == "not-json"
print("PASS: Event Hub envelope parsing, invalid timestamps and malformed JSON")
with tempfile.TemporaryDirectory() as temp:
    root = pathlib.Path(temp)
    source, output, checkpoint = (root / name for name in ("source", "output", "checkpoint"))
    source.mkdir()
    schema = T.StructType([T.StructField("id", T.IntegerType()), T.StructField("value", T.StringType())])
    def run():
        df = spark.readStream.schema(schema).json(str(source))
        q = (df.writeStream.format("parquet").option("path", str(output))
             .option("checkpointLocation", str(checkpoint)).trigger(availableNow=True).start())
        q.awaitTermination()
        return spark.read.parquet(str(output)).count()
    (source / "first.json").write_text('{"id":1,"value":"first"}\n')
    assert run() == 1
    assert run() == 1
    (source / "second.json").write_text('{"id":2,"value":"second"}\n')
    assert run() == 2
    print("PASS: first ingestion, checkpoint restart and incremental ingestion")
with tempfile.TemporaryDirectory() as temp:
    root = pathlib.Path(temp)
    source, output, checkpoint = (root / name for name in ("source", "output", "checkpoint"))
    source.mkdir()
    (source / "events.json").write_text(
        '{"message":"{\\"event_id\\":\\"same\\",\\"event_ts\\":\\"2026-01-01T00:00:00Z\\"}","offset":1}\n'
        '{"message":"{\\"event_id\\":\\"same\\",\\"event_ts\\":\\"2026-01-01T00:00:00Z\\"}","offset":2}\n'
        '{"message":"invalid","offset":3}\n')
    ctx["dedupe"] = True
    source_df = spark.readStream.schema("message STRING, offset LONG").json(str(source))
    kafka_like = source_df.select(F.col("message").cast("binary").alias("value"),
                                  F.lit(None).cast("binary").alias("key"), F.lit(0).alias("partition"),
                                  "offset", F.lit("2026-01-01 00:00:00").cast("timestamp").alias("timestamp"),
                                  F.lit("events").alias("topic"))
    def run_events():
        q = (ctx["parse_events"](kafka_like).writeStream.format("parquet").option("path", str(output))
             .option("checkpointLocation", str(checkpoint)).trigger(availableNow=True).start())
        q.awaitTermination()
    run_events()
    assert spark.read.parquet(str(output)).count() == 2
    run_events()
    assert spark.read.parquet(str(output)).count() == 2
    print("PASS: event deduplication, malformed event retention and checkpoint recovery")
spark.stop()
