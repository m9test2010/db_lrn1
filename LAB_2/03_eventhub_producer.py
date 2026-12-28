# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 2 / 03 — Event Hub producer
# MAGIC
# MAGIC Sends JSON events to the cohort's **Azure Event Hub** using the `azure-eventhub` SDK (AMQP).
# MAGIC
# MAGIC * connection string is read from the Lab 1 Key Vault-backed secret scope (`ochube-kv-scope`) — never pasted
# MAGIC   into the notebook;
# MAGIC * namespace / hub name are widgets, because they are provided per cohort;
# MAGIC * two sources: `synthetic` retail order events (default) and `wikipedia` — the public
# MAGIC   [recent-changes SSE stream](https://stream.wikimedia.org/v2/stream/recentchange) forwarded as-is.
# MAGIC
# MAGIC Every message uses one **envelope**, so a single consumer schema works for both sources:
# MAGIC ```json
# MAGIC {"event_id": "...", "event_type": "order_created", "event_ts": "2026-12-16T12:00:00.000Z",
# MAGIC  "source": "synthetic", "producer": "ochube-lab2", "schema_version": 1, "payload": {...}}
# MAGIC ```
# MAGIC Run it on a small single-node cluster (or serverless) while `04_eventhub_consumer` runs on another cluster/notebook.

# COMMAND ----------

# MAGIC %pip install azure-eventhub==5.12.* sseclient-py==1.8.0 requests --quiet

# COMMAND ----------

dbutils.library.restartPython()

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
dbutils.widgets.dropdown("source", "synthetic", ["synthetic", "wikipedia"], "Event source")
dbutils.widgets.text("events_total", "5000", "Total events to send")
dbutils.widgets.text("events_per_second", "50", "Target rate (events/s)")
dbutils.widgets.text("batch_size", "100", "Events per EH batch")
dbutils.widgets.text("duration_sec", "0", "Stop after N seconds (0 = until events_total)")
dbutils.widgets.text("seed", "7", "Random seed")

secret_scope = dbutils.widgets.get("secret_scope")
secret_key = dbutils.widgets.get("secret_key")
eventhub_namespace = dbutils.widgets.get("eventhub_namespace").strip()
eventhub_name = dbutils.widgets.get("eventhub_name").strip()
source = dbutils.widgets.get("source")
events_total = int(dbutils.widgets.get("events_total"))
events_per_second = float(dbutils.widgets.get("events_per_second"))
batch_size = int(dbutils.widgets.get("batch_size"))
duration_sec = int(dbutils.widgets.get("duration_sec"))
seed = int(dbutils.widgets.get("seed"))
if events_total < 0 or batch_size <= 0 or events_per_second < 0 or duration_sec < 0:
    raise ValueError("events_total, events_per_second and duration_sec must be non-negative; batch_size must be positive")

PRODUCER_ID = "ochube-lab2"
SCHEMA_VERSION = 1

# COMMAND ----------

# MAGIC %md
# MAGIC ## Connection string from the secret scope
# MAGIC
# MAGIC The secret may be a **namespace-level** policy (`Endpoint=sb://…;SharedAccessKeyName=…;SharedAccessKey=…`) —
# MAGIC then `eventhub_name` is mandatory — or a **hub-level** one that already contains `EntityPath=<hub>`.
# MAGIC Databricks redacts secret values in notebook output, but we still only print the parsed, non-secret parts.

# COMMAND ----------

import re

conn_str = get_secret(secret_scope, secret_key)  # clear error if the scope/key is missing in this workspace

parts = dict(kv.split("=", 1) for kv in conn_str.split(";") if "=" in kv)
endpoint_ns = re.sub(r"^sb://|\.servicebus\.windows\.net/?$", "", parts.get("Endpoint", ""))
entity_path = parts.get("EntityPath")

if entity_path and not eventhub_name:
    eventhub_name = entity_path
if not eventhub_name:
    raise ValueError("eventhub_name widget is empty and the connection string has no EntityPath")
if eventhub_namespace and endpoint_ns and eventhub_namespace != endpoint_ns:
    print(f"WARNING: widget namespace '{eventhub_namespace}' differs from connection string namespace '{endpoint_ns}'")

print(f"namespace   = {endpoint_ns or eventhub_namespace}")
print(f"eventhub    = {eventhub_name}")
print(f"policy      = {parts.get('SharedAccessKeyName')}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Event generators
# MAGIC
# MAGIC Both generators yield Python dicts in the common envelope. The synthetic one simulates an order lifecycle
# MAGIC (`order_created → order_paid → order_shipped → order_delivered`, with some `order_cancelled`) so that the
# MAGIC consumer has something to deduplicate / aggregate later.

# COMMAND ----------

import json
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Iterator

COUNTRIES = ["UA", "PL", "DE", "US", "GB", "FR", "ES", "IT"]
CURRENCIES = {"UA": "UAH", "PL": "PLN", "DE": "EUR", "US": "USD", "GB": "GBP", "FR": "EUR", "ES": "EUR", "IT": "EUR"}
LIFECYCLE = ["order_created", "order_paid", "order_shipped", "order_delivered"]


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def envelope(event_type: str, source_name: str, payload: dict, event_id: str | None = None) -> dict:
    return {
        "event_id": event_id or str(uuid.uuid4()),
        "event_type": event_type,
        "event_ts": now_iso(),
        "source": source_name,
        "producer": PRODUCER_ID,
        "schema_version": SCHEMA_VERSION,
        "payload": payload,
    }


def synthetic_events(rng: random.Random) -> Iterator[dict]:
    open_orders: list[dict] = []
    while True:
        # ~40 % new orders, ~60 % progress an existing order -> realistic mix of event types
        if open_orders and rng.random() < 0.6:
            order = rng.choice(open_orders)
            if rng.random() < 0.05:
                order["stage"] = len(LIFECYCLE)
                event_type = "order_cancelled"
            else:
                event_type = LIFECYCLE[order["stage"]]
                order["stage"] += 1
            if order["stage"] >= len(LIFECYCLE):
                open_orders.remove(order)
        else:
            country = rng.choice(COUNTRIES)
            order = {
                "order_id": str(uuid.uuid4()),
                "customer_id": f"C{rng.randint(1, 5000):05d}",
                "product_id": f"P{rng.randint(1, 300):04d}",
                "quantity": rng.randint(1, 10),
                "amount": round(rng.uniform(5, 2500), 2),
                "currency": CURRENCIES[country],
                "country": country,
                "stage": 1,
            }
            open_orders.append(order)
            event_type = LIFECYCLE[0]
        payload = {k: v for k, v in order.items() if k != "stage"}
        # ~1 % exact duplicates (same event_id AND same event_ts — the *same* envelope object is sent twice), which is
        # what an at-least-once producer retry looks like; the consumer dedups them by event_id within a watermark.
        evt = envelope(event_type, "synthetic", payload)
        yield evt
        if rng.random() < 0.01:
            yield evt


def wikipedia_events() -> Iterator[dict]:
    """Forwards Wikimedia recent changes. Needs outbound HTTPS from the cluster."""
    import requests
    from sseclient import SSEClient

    url = "https://stream.wikimedia.org/v2/stream/recentchange"
    headers = {"User-Agent": f"{PRODUCER_ID}/1.0 (Databricks lab; contact: course)", "Accept": "text/event-stream"}
    with requests.get(url, headers=headers, stream=True, timeout=(10, 60)) as resp:
        resp.raise_for_status()
        for sse in SSEClient(resp).events():
            if sse.event != "message" or not sse.data:
                continue
            try:
                change = json.loads(sse.data)
            except json.JSONDecodeError:
                continue
            payload = {
                "wiki": change.get("wiki"),
                "server_name": change.get("server_name"),
                "title": change.get("title"),
                "user": change.get("user"),
                "bot": change.get("bot"),
                "type": change.get("type"),
                "namespace": change.get("namespace"),
                "comment": change.get("comment"),
                "length_old": (change.get("length") or {}).get("old"),
                "length_new": (change.get("length") or {}).get("new"),
                "change_ts": change.get("timestamp"),
            }
            yield envelope("wiki_recentchange", "wikipedia", payload, event_id=change.get("meta", {}).get("id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Send loop
# MAGIC
# MAGIC * `create_batch()` packs events up to the 1 MB hub limit; `partition_key` keeps all events of one order on
# MAGIC   the same partition, which preserves per-order ordering for the consumer.
# MAGIC * The SDK retries transient failures; a failed send stops the run instead of silently losing events.
# MAGIC * Rate limiting is a simple sleep between batches.

# COMMAND ----------

from azure.eventhub import EventData, EventHubProducerClient
from collections import defaultdict

producer = EventHubProducerClient.from_connection_string(
    conn_str, eventhub_name=None if entity_path else eventhub_name
)

events_iter = synthetic_events(random.Random(seed)) if source == "synthetic" else wikipedia_events()
batch_interval = batch_size / events_per_second if events_per_second > 0 else 0

sent = failed = batches = 0
started = time.monotonic()
by_type: dict[str, int] = {}


def send_events(client, events, source_name):
    """Send per-key batches and return the number of successfully sent events."""
    groups = defaultdict(list)
    for event in events:
        key = event["payload"].get("order_id" if source_name == "synthetic" else "wiki")
        groups[key].append(event)

    sent_count = 0
    for key, group in groups.items():
        batch = client.create_batch(partition_key=key)
        batch_count = 0
        for event in group:
            data = EventData(json.dumps(event, separators=(",", ":")))
            data.content_type = "application/json"
            data.properties = {"event_type": event["event_type"], "source": event["source"]}
            try:
                batch.add(data)
            except ValueError:
                if batch_count == 0:
                    raise ValueError("An event exceeds the Event Hub batch size")
                client.send_batch(batch)
                sent_count += batch_count
                batch = client.create_batch(partition_key=key)
                batch_count = 0
                batch.add(data)
            batch_count += 1
        if batch_count:
            client.send_batch(batch)
            sent_count += batch_count
    return sent_count

try:
    with producer:
        while sent < events_total:
            if duration_sec and time.monotonic() - started > duration_sec:
                print("duration reached")
                break

            batch_events = [next(events_iter) for _ in range(min(batch_size, events_total - sent))]
            sent += send_events(producer, batch_events, source)
            batches += 1
            for evt in batch_events:
                by_type[evt["event_type"]] = by_type.get(evt["event_type"], 0) + 1

            if batches % 10 == 0:
                elapsed = time.monotonic() - started
                print(f"{datetime.now():%H:%M:%S} sent={sent} failed={failed} batches={batches} rate={sent/elapsed:.1f}/s")
            if batch_interval:
                time.sleep(batch_interval)
except KeyboardInterrupt:
    print("interrupted")

elapsed = time.monotonic() - started
print(f"DONE sent={sent} failed={failed} batches={batches} in {elapsed:.1f}s ({sent/max(elapsed,1e-6):.1f} ev/s)")
print("by event_type:", json.dumps(by_type, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional: check hub-side partition state
# MAGIC Uses the consumer client only for metadata — handy to confirm the events actually arrived
# MAGIC (compare `last_enqueued_sequence_number` before and after a run).

# COMMAND ----------

from azure.eventhub import EventHubConsumerClient

consumer = EventHubConsumerClient.from_connection_string(
    conn_str, consumer_group="$Default", eventhub_name=None if entity_path else eventhub_name
)
with consumer:
    for pid in consumer.get_partition_ids():
        props = consumer.get_partition_properties(pid)
        print(f"partition {pid}: last_seq={props['last_enqueued_sequence_number']} "
              f"last_enqueued={props['last_enqueued_time_utc']} empty={props['is_empty']}")
