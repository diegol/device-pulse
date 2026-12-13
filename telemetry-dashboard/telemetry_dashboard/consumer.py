"""Kafka consumption layer per capability ADR-0002.

Compacted state topics are read `earliest` (snapshot then follow);
append-only topics are tailed `latest`. Everything lands in SnapshotCache,
a thread-safe dict-of-dicts the Streamlit script renders.
"""
from __future__ import annotations

import collections
import json
import os
import sys
import threading

from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

# topic -> ("snapshot"|"tail", deserializer mode)
TOPIC_PLAN = {
    "device.state": ("snapshot", "json"),
    "alerts.state": ("snapshot", "json"),
    "alerts.events": ("tail", "json"),
    "metrics.aggregated": ("tail", "avro"),
    # pipeline inspector views (dev)
    "telemetry.raw": ("tail", "mixed"),
    "telemetry.validated": ("tail", "mixed"),
    "telemetry.dlq": ("tail", "json"),
    "telemetry.late": ("tail", "json"),
}


def _client_conf(group_id: str, offset: str) -> dict:
    conf = {
        "bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"],
        "group.id": group_id,
        "auto.offset.reset": offset,
        "enable.auto.commit": False,  # ADR-0002: offsets are disposable
        "log_level": 4,  # ADR-0006
    }
    key = os.environ.get("KAFKA_API_KEY")
    if key:
        conf.update({
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": key,
            "sasl.password": os.environ["KAFKA_API_SECRET"],
        })
    return conf


def _sr_client() -> SchemaRegistryClient | None:
    url = os.environ.get("SCHEMA_REGISTRY_URL")
    if not url:
        return None
    conf = {"url": url}
    key = os.environ.get("SCHEMA_REGISTRY_API_KEY")
    if key:
        conf["basic.auth.user.info"] = f"{key}:{os.environ['SCHEMA_REGISTRY_API_SECRET']}"
    return SchemaRegistryClient(conf)


class SnapshotCache:
    """Thread-safe read model: state maps + bounded event tails."""

    def __init__(self, tail_size: int = 500, hit_size: int = 50_000):
        self.lock = threading.Lock()
        self.state: dict[str, dict[str, dict]] = collections.defaultdict(dict)
        self.tails: dict[str, collections.deque] = collections.defaultdict(
            lambda: collections.deque(maxlen=tail_size))
        self.counts: dict[str, int] = collections.defaultdict(int)
        # ADR-0004: bounded per-topic Kafka message timestamps (ms) for rate chart
        self.hits: dict[str, collections.deque] = collections.defaultdict(
            lambda: collections.deque(maxlen=hit_size))
        # ADR-0007: latest observed position per device
        self.geo: dict[str, dict] = {}

    def put_state(self, topic: str, key: str, value: dict, ts: int | None = None):
        with self.lock:
            self.state[topic][key] = value
            self.counts[topic] += 1
            if ts:
                self.hits[topic].append(ts)

    def push_tail(self, topic: str, record: dict):
        with self.lock:
            self.tails[topic].append(record)
            self.counts[topic] += 1
            if record.get("ts"):
                self.hits[topic].append(record["ts"])
            value = record.get("value")
            if isinstance(value, dict):
                loc = value.get("location")
                dev = value.get("device_id")
                if isinstance(loc, dict) and dev:
                    self.geo[dev] = {"lat": loc.get("lat"), "lon": loc.get("lon"),
                                     "ts": record.get("ts")}

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "state": {t: dict(m) for t, m in self.state.items()},
                "tails": {t: list(d) for t, d in self.tails.items()},
                "counts": dict(self.counts),
                "hits": {t: list(d) for t, d in self.hits.items()},
                "geo": dict(self.geo),
            }


def decode_value(raw: bytes, mode: str, avro, ctx) -> dict | None:
    if mode in ("avro", "mixed") and avro:
        try:
            return avro(raw, ctx)
        except Exception:
            if mode == "avro":
                return None
    try:
        return json.loads(raw.decode("utf-8", "replace"))
    except Exception:
        return {"undecoded_hex": raw.hex(), "size": len(raw)}


class DashboardConsumers:
    """One consumer per topic class (snapshot vs tail), per ADR-0002."""

    def __init__(self, cache: SnapshotCache, group_id: str = "telemetry-dashboard"):
        self.cache = cache
        # Offsets are disposable (ADR-0002). A per-process group id prevents a
        # stale committed offset from overriding the requested reset policy.
        self.group_id = os.environ.get("DASH_GROUP_ID",
                                       f"{group_id}-{os.getpid()}")
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self.errors: collections.deque = collections.deque(maxlen=50)
        sr = _sr_client()
        self.avro = AvroDeserializer(sr) if sr else None

    def _loop(self, topics: list[str], offset: str, group_suffix: str):
        consumer = Consumer(_client_conf(f"{self.group_id}-{group_suffix}", offset) | {
            "client.id": f"telemetry-dashboard-{group_suffix}-reader"})
        consumer.subscribe(topics)
        ctxs = {t: SerializationContext(t, MessageField.VALUE) for t in topics}
        try:
            while not self._stop.is_set():
                msg = consumer.poll(0.5)
                if msg is None or msg.error():
                    continue
                mode = TOPIC_PLAN[msg.topic()][1]
                value = decode_value(msg.value(), mode, self.avro, ctxs[msg.topic()])
                if value is None:
                    continue
                key = (msg.key() or b"unknown").decode("utf-8", "replace")
                if TOPIC_PLAN[msg.topic()][0] == "snapshot":
                    self.cache.put_state(msg.topic(), key, value,
                                         ts=msg.timestamp()[1])
                else:
                    self.cache.push_tail(msg.topic(), {
                        "key": key, "ts": msg.timestamp()[1],
                        "partition": msg.partition(), "offset": msg.offset(),
                        "value": value})
        except Exception as e:
            self.errors.append(f"{group_suffix}:{topics}: {e!r}")
            print(f"consumer thread failed topics={topics}: {e!r}", file=sys.stderr)
        finally:
            consumer.close()

    def start(self):
        snapshot = [t for t, (m, _) in TOPIC_PLAN.items() if m == "snapshot"]
        tail = [t for t, (m, _) in TOPIC_PLAN.items() if m == "tail"]
        tail_offset = os.environ.get("DASH_TAIL_OFFSET", "latest")
        for topics, offset, suffix in ((snapshot, "earliest", "snapshot"),
                                      (tail, tail_offset, "tail")):
            if topics:
                th = threading.Thread(target=self._loop, args=(topics, offset, suffix),
                                      daemon=True)
                th.start()
                self._threads.append(th)

    def stop(self):
        self._stop.set()
        for th in self._threads:
            th.join(timeout=5)
