"""Integration check: Spark + Delta + S3-compatible local object storage."""
from pyspark.sql import SparkSession
from pyspark.sql import types as T

spark = SparkSession.builder.appName("lab2-object-storage-check").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
root = "s3a://lab2-local-test/"
source, target, checkpoint = (root + p for p in ("landing", "bronze", "checkpoint"))
initial = T.StructType([T.StructField("id", T.IntegerType()), T.StructField("value", T.StringType())])
evolved = initial.add("new_column", T.StringType())

def run(schema):
    stream = spark.readStream.schema(schema).json(source)
    query = (stream.writeStream.format("delta").option("checkpointLocation", checkpoint)
             .option("mergeSchema", "true").trigger(availableNow=True).start(target))
    query.awaitTermination()
    return spark.read.format("delta").load(target)

first = run(initial)
assert first.count() == 1
assert run(initial).count() == 1

config = spark.sparkContext._jsc.hadoopConfiguration()
path = spark._jvm.org.apache.hadoop.fs.Path
fs = path(root).getFileSystem(config)
assert fs.rename(path(root + "staged/second.json"), path(source + "/second.json"))
final = run(evolved)
rows = {row.id: row.asDict() for row in final.collect()}
assert len(rows) == 2 and rows[1]["new_column"] is None and rows[2]["new_column"] == "added"
assert run(evolved).count() == 2
print("PASS: object storage, Delta schema merge and checkpoint restart")
spark.stop()
