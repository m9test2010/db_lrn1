# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 2 / 04 — Event Hub consumer (Structured Streaming → `ochube_bronze.events`)
# MAGIC
# MAGIC Reads the events produced by `03_eventhub_producer`, parses the JSON envelope, adds metadata and appends
# MAGIC to a Delta table with a checkpoint.
# MAGIC
# MAGIC **Default protocol: Kafka.** Every Event Hubs namespace (Standard tier and up) exposes a Kafka endpoint on
# MAGIC port 9093, so the built-in Spark `kafka` source works with no extra library, on all cluster types
# MAGIC (incl. shared access mode / serverless), supports `Trigger.AvailableNow` and gives Kafka-style lag metrics.
# MAGIC The two alternatives — SASL/OAUTHBEARER (service principal instead of a connection string) and the
# MAGIC `azure-eventhubs-spark` connector — are documented at the end of the notebook.

# COMMAND ----------

# MAGIC %run ./config

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("secret_scope", SECRET_SCOPE, "Secret scope")
dbutils.widgets.text("secret_key", SECRET_KEY, "Secret key (EH connection string)")
dbutils.widgets.text("eventhub_namespace", "", "Event Hub namespace (without .servicebus.windows.net)")
dbutils.widgets.text("eventhub_name", "", "Event Hub name")
dbutils.widgets.text("consumer_group", "$Default", "Consumer group (kafka.group.id)")
dbutils.widgets.text("catalog", CATALOG, "Catalog")
dbutils.widgets.text("bronze_schema", BRONZE_SCHEMA, "Bronze schema")
dbutils.widgets.text("table", "events", "Bronze table")
dbutils.widgets.text("base_path", BASE_PATH, "Storage base path (abfss://...)")
dbutils.widgets.dropdown("starting_offsets", "earliest", ["earliest", "latest"], "startingOffsets (first run only)")
dbutils.widgets.dropdown("trigger_mode", "availableNow", ["availableNow", "processingTime"], "Trigger")
dbutils.widgets.text("processing_time", "10 seconds", "processingTime interval")
dbutils.widgets.text("run_seconds", "120", "processingTime: seconds to keep the stream running")
dbutils.widgets.text("max_offsets_per_trigger", "20000", "maxOffsetsPerTrigger (per batch, all partitions)")
dbutils.widgets.dropdown("dedupe", "true", ["true", "false"], "Drop duplicate event_id within watermark")

secret_scope = dbutils.widgets.get("secret_scope")
secret_key = dbutils.widgets.get("secret_key")
eventhub_namespace = dbutils.widgets.get("eventhub_namespace").strip()
eventhub_name = dbutils.widgets.get("eventhub_name").strip()
consumer_group = dbutils.widgets.get("consumer_group")
catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")
table = dbutils.widgets.get("table")
base_path = dbutils.widgets.get("base_path").rstrip("/")
starting_offsets = dbutils.widgets.get("starting_offsets")
trigger_mode = dbutils.widgets.get("trigger_mode")
processing_time = dbutils.widgets.get("processing_time")
run_seconds = int(dbutils.widgets.get("run_seconds"))
max_offsets_per_trigger = int(dbutils.widgets.get("max_offsets_per_trigger"))
dedupe = dbutils.widgets.get("dedupe") == "true"

root = base_path
fqn = f"{catalog}.{bronze_schema}.{table}"
checkpoint = f"{root}/_checkpoints/{bronze_schema}/{table}"
query_name = f"eventhub_{table}"

spark.sql(f"USE CATALOG {catalog}")
ensure_schema(catalog, bronze_schema, root)
print(f"table={fqn}\ncheckpoint={checkpoint}\ntrigger={trigger_mode}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Connection (Kafka protocol, SASL/PLAIN with the connection string)
# MAGIC
# MAGIC With the Kafka endpoint the whole connection string is the SASL **password** and the username is the literal
# MAGIC `$ConnectionString`. Databricks ships a shaded Kafka client, hence the `kafkashaded.` prefix in the JAAS class.

# COMMAND ----------

import re

conn_str = get_secret(secret_scope, secret_key)  # clear error if the scope/key is missing in this workspace
parts = dict(kv.split("=", 1) for kv in conn_str.split(";") if "=" in kv)
endpoint_ns = re.sub(r"^sb://|\.servicebus\.windows\.net/?$", "", parts.get("Endpoint", ""))

eventhub_namespace = eventhub_namespace or endpoint_ns
eventhub_name = eventhub_name or parts.get("EntityPath", "")
if not eventhub_namespace or not eventhub_name:
    raise ValueError("eventhub_namespace / eventhub_name must be set via widgets or be present in the connection string")

bootstrap_servers = f"{eventhub_namespace}.servicebus.windows.net:9093"
jaas_config = (
    'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="$ConnectionString" password="{conn_str}";'
)

kafka_options = {
    "kafka.bootstrap.servers": bootstrap_servers,
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": jaas_config,
    "kafka.request.timeout.ms": "60000",
    "kafka.session.timeout.ms": "30000",
    "subscribe": eventhub_name,
    "startingOffsets": starting_offsets,  # only honoured when the checkpoint is empty
    "maxOffsetsPerTrigger": str(max_offsets_per_trigger),
    "failOnDataLoss": "false",  # Event Hubs retention (1-7 days) can expire offsets between lab sessions
}
if consumer_group:
    # Maps to an Event Hubs consumer group. Spark never commits offsets to it (progress lives in the
    # checkpoint), but it keeps this reader visible in the Event Hubs metrics under its own group.
    kafka_options["kafka.group.id"] = consumer_group

print(f"bootstrap={bootstrap_servers} topic={eventhub_name} group={consumer_group or '<spark-generated>'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schemas
# MAGIC
# MAGIC The envelope is parsed with an **explicit** schema (never infer schemas on a stream). `payload` is declared
# MAGIC as `STRING`, which makes Spark keep the nested object as raw JSON text — bronze stores it verbatim and the
# MAGIC silver layer decides how to parse it per `source`/`event_type` (`order_payload_schema` shows the retail case).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

envelope_schema = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("event_ts", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("producer", T.StringType()),
    T.StructField("schema_version", T.IntegerType()),
    T.StructField("payload", T.StringType()),
])

order_payload_schema = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("product_id", T.StringType()),
    T.StructField("quantity", T.IntegerType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("currency", T.StringType()),
    T.StructField("country", T.StringType()),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformation
# MAGIC
# MAGIC Everything here is native Spark SQL functions: `from_json`, `to_timestamp`, `sha2`, metadata columns.
# MAGIC **No UDF is used on purpose** — a Python UDF would serialise every row through the Python worker, lose
# MAGIC Catalyst optimisation and (for Kafka throughput) typically dominate batch time. A UDF would be justified only
# MAGIC for logic that has no native equivalent, e.g. decoding a proprietary binary payload with a Python-only
# MAGIC library or calling an external enrichment API — in that case use a *pandas* UDF (vectorised) and apply it
# MAGIC after filtering to the rows that need it.
# MAGIC
# MAGIC Kafka source columns: `key`, `value` (binary), `topic`, `partition`, `offset`, `timestamp` (= Event Hubs
# MAGIC *enqueued time*), `timestampType`, `headers`.

# COMMAND ----------

def parse_events(raw_df):
    df = (
        raw_df
        .select(
            F.col("value").cast("string").alias("value_raw"),
            F.col("key").cast("string").alias("kafka_key"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("enqueued_at"),
            F.col("topic").alias("eventhub_name"),
        )
        .withColumn("env", F.from_json("value_raw", envelope_schema))
        .select(
            "env.event_id", "env.event_type", "env.source", "env.producer", "env.schema_version",
            F.expr("try_to_timestamp(env.event_ts)").alias("event_ts"),
            F.col("env.payload").alias("payload"),
            "value_raw", "kafka_key", "kafka_partition", "kafka_offset", "enqueued_at", "eventhub_name",
        )
        # Malformed JSON -> from_json yields NULL struct; keep the row (bronze never drops) and flag it.
        .withColumn("is_valid", F.col("event_id").isNotNull())
        # Stable surrogate id for rows without event_id so dedup/joins downstream always have a key.
        .withColumn(
            "event_id",
            F.coalesce(
                F.col("event_id"),
                F.sha2(F.concat_ws("|", F.col("eventhub_name"), F.col("kafka_partition").cast("string"),
                                   F.col("kafka_offset").cast("string")), 256),
            ),
        )
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("load_date", F.current_date())
    )
    if dedupe:
        # Producer retries send the *same* envelope twice (~1 %). `dropDuplicatesWithinWatermark` keeps one row per
        # event_id for as long as the watermark allows (state is purged once the event time is older than the
        # watermark). Unlike `dropDuplicates`, the event-time column does NOT have to be part of the key, so two copies
        # with slightly different enqueue timestamps are still recognised as duplicates. Anything later than 10 min is
        # a silver-layer problem, not a bronze one.
        df = df.withWatermark("enqueued_at", "10 minutes").dropDuplicatesWithinWatermark(["event_id"])
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run

# COMMAND ----------

import time

# Stateful operator (dedup) settings — set BEFORE the query starts, they are frozen into the checkpoint:
# * shuffle.partitions = number of state store partitions; cannot be changed later without a new checkpoint.
#   200 (default) is far too many for a few partitions of Event Hubs traffic -> 8.
# * RocksDB state store keeps the dedup keys off-heap, with changelog checkpointing; default HDFS-backed store
#   holds everything in executor memory.
# On serverless compute these settings are managed by the platform (RocksDB + changelog checkpointing are the
# default there, shuffle partitions are auto-tuned) and `spark.conf.set` raises CONFIG_NOT_AVAILABLE — tolerated.
for _key, _val in [
    ("spark.sql.shuffle.partitions", "8"),
    ("spark.sql.streaming.stateStore.providerClass", "com.databricks.sql.streaming.state.RocksDBStateStoreProvider"),
    ("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true"),
]:
    try:
        spark.conf.set(_key, _val)
        print(f"set {_key} = {_val}")
    except Exception as _err:
        print(f"note: {_key} cannot be set on this compute (serverless manages it): {str(_err).splitlines()[0][:120]}")

raw_stream = spark.readStream.format("kafka").options(**kafka_options).load()
events = parse_events(raw_stream)

writer = (
    events.writeStream.format("delta")
    .option("checkpointLocation", checkpoint)
    .outputMode("append")
    .queryName(query_name)
)
writer = writer.trigger(availableNow=True) if trigger_mode == "availableNow" else writer.trigger(processingTime=processing_time)

query = writer.toTable(fqn)

if trigger_mode == "availableNow":
    query.awaitTermination()
else:
    time.sleep(run_seconds)
    query.stop()
    query.awaitTermination()

print("lastProgress:", query.lastProgress)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming stats
# MAGIC Kafka source progress carries per-partition `startOffset`/`endOffset` and lag metrics
# MAGIC (`avgOffsetsBehindLatest`, `maxOffsetsBehindLatest`, `minOffsetsBehindLatest`).
# MAGIC `stateOperators` shows the dedup state: `numRowsTotal` (keys kept), `numRowsUpdated`,
# MAGIC `numRowsDroppedByWatermark` (late events), and `customMetrics.numDroppedDuplicateRows` plus RocksDB memory/size metrics.

# COMMAND ----------

import json

for p in query.recentProgress:
    src = p["sources"][0] if p.get("sources") else {}
    state_ops = [
        {
            "operatorName": so.get("operatorName"),
            "numRowsTotal": so.get("numRowsTotal"),
            "numRowsUpdated": so.get("numRowsUpdated"),
            "numRowsRemoved": so.get("numRowsRemoved"),
            "numRowsDroppedByWatermark": so.get("numRowsDroppedByWatermark"),
            "numDroppedDuplicateRows": (so.get("customMetrics") or {}).get("numDroppedDuplicateRows"),
            "memoryUsedBytes": so.get("memoryUsedBytes"),
            "rocksdbTotalMemoryUsage": (so.get("customMetrics") or {}).get("rocksdbTotalMemoryUsage"),
        }
        for so in p.get("stateOperators", [])
    ]
    print(json.dumps({
        "batchId": p["batchId"],
        "numInputRows": p["numInputRows"],
        "triggerExecution_ms": p["durationMs"].get("triggerExecution"),
        "watermark": p.get("eventTime", {}).get("watermark"),
        "startOffset": src.get("startOffset"),
        "endOffset": src.get("endOffset"),
        "metrics": src.get("metrics"),
        "stateOperators": state_ops,
    }))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Result inspection

# COMMAND ----------

events_tbl = spark.table(fqn)
events_tbl.printSchema()

display(
    events_tbl.groupBy("source", "event_type")
    .agg(F.count("*").alias("events"), F.min("enqueued_at").alias("first"), F.max("enqueued_at").alias("last"),
         F.sum((~F.col("is_valid")).cast("int")).alias("invalid"))
    .orderBy("source", "event_type")
)

display(events_tbl.groupBy("kafka_partition").agg(F.count("*").alias("events"), F.max("kafka_offset").alias("max_offset")).orderBy("kafka_partition"))

print("duplicate event_ids in bronze:",
      events_tbl.groupBy("event_id").count().filter("count > 1").count())

# COMMAND ----------

# MAGIC %md
# MAGIC Silver preview — the retail payload parsed with its own schema (batch read, not part of the stream):

# COMMAND ----------

display(
    events_tbl.filter("source = 'synthetic'")
    .withColumn("o", F.from_json("payload", order_payload_schema))
    .select("event_id", "event_type", "event_ts", "o.*", "kafka_partition", "kafka_offset")
    .limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Alternative 1 — Kafka protocol with SASL/OAUTHBEARER (Entra ID service principal)
# MAGIC
# MAGIC Replaces the shared-access connection string by a service principal with the *Azure Event Hubs Data Receiver*
# MAGIC role. Secrets (`clientId`, `clientSecret`, `tenantId`) still come from the Key Vault scope.
# MAGIC
# MAGIC ```python
# MAGIC tenant_id = dbutils.secrets.get(secret_scope, "sp-tenant-id")
# MAGIC client_id = dbutils.secrets.get(secret_scope, "sp-client-id")
# MAGIC client_secret = dbutils.secrets.get(secret_scope, "sp-client-secret")
# MAGIC oauth_options = {
# MAGIC     "kafka.bootstrap.servers": bootstrap_servers,
# MAGIC     "kafka.security.protocol": "SASL_SSL",
# MAGIC     "kafka.sasl.mechanism": "OAUTHBEARER",
# MAGIC     "kafka.sasl.jaas.config": (
# MAGIC         "kafkashaded.org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required "
# MAGIC         f'clientId="{client_id}" clientSecret="{client_secret}" '
# MAGIC         f'scope="https://{eventhub_namespace}.servicebus.windows.net/.default" ssl.protocol="SSL";'
# MAGIC     ),
# MAGIC     "kafka.sasl.oauthbearer.token.endpoint.url": f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token",
# MAGIC     "kafka.sasl.login.callback.handler.class":
# MAGIC         "kafkashaded.org.apache.kafka.common.security.oauthbearer.secured.OAuthBearerLoginCallbackHandler",
# MAGIC     "subscribe": eventhub_name,
# MAGIC     "startingOffsets": starting_offsets,
# MAGIC }
# MAGIC raw_stream = spark.readStream.format("kafka").options(**oauth_options).load()
# MAGIC ```
# MAGIC The rest of the notebook (parsing, sink) is identical.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Alternative 2 — `azure-eventhubs-spark` connector (AMQP)
# MAGIC
# MAGIC Maven `com.microsoft.azure:azure-eventhubs-spark_2.12:2.3.22` installed on a **single-user** cluster
# MAGIC (not available on shared access mode / serverless). Gives native EH concepts (`enqueuedTime`-based starting
# MAGIC position, `sequenceNumber`, per-partition `maxEventsPerTrigger`), but no `AvailableNow` trigger and the
# MAGIC body arrives as binary.
# MAGIC
# MAGIC ```python
# MAGIC import json
# MAGIC conn_with_entity = conn_str if "EntityPath=" in conn_str else f"{conn_str};EntityPath={eventhub_name}"
# MAGIC eh_conf = {
# MAGIC     "eventhubs.connectionString": sc._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(conn_with_entity),  # needs a classic single-user cluster: no JVM access (sc._jvm) on serverless
# MAGIC     "eventhubs.consumerGroup": consumer_group,
# MAGIC     "eventhubs.startingPosition": json.dumps({"offset": "-1", "seqNo": -1, "enqueuedTime": None, "isInclusive": True}),
# MAGIC     "maxEventsPerTrigger": "5000",
# MAGIC }
# MAGIC raw_eh = (
# MAGIC     spark.readStream.format("eventhubs").options(**eh_conf).load()
# MAGIC     .select(F.col("body").cast("string").alias("value"), F.col("partitionKey").alias("key"),
# MAGIC             F.col("partition").cast("int"), F.col("sequenceNumber").alias("offset"),
# MAGIC             F.col("enqueuedTime").alias("timestamp"), F.lit(eventhub_name).alias("topic"))
# MAGIC )
# MAGIC events = parse_events(raw_eh)   # same downstream code
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup of running streams (processingTime mode)

# COMMAND ----------

for q in spark.streams.active:
    if q.name == query_name:
        q.stop()
        print(f"stopped {q.name}")
