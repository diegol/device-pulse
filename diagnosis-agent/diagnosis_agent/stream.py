"""Kafka I/O for the diagnosis agent.

Snapshot loaders read runbooks, device.state, alerts.state, alerts.events and
metrics.aggregated from earliest into bounded in-memory stores. The trigger
reader consumes alerts.events (new group, earliest by default for POC replay)
and dedupes on trigger event_id.
"""

import datetime
import json

from confluent_kafka import Consumer, Producer


def _ms(v):
    """Avro timestamp-millis deserializes to datetime; normalize to epoch ms."""
    if isinstance(v, datetime.datetime):
        return int(v.timestamp() * 1000)
    return int(v)
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext


def make_sr(env):
    return SchemaRegistryClient({
        "url": env["SCHEMA_REGISTRY_URL"],
        "basic.auth.user.info": env["SCHEMA_REGISTRY_API_KEY"] + ":" + env["SCHEMA_REGISTRY_API_SECRET"],
    })


def consumer_conf(env, group_id, offset_reset="earliest"):
    return {
        "bootstrap.servers": env["BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": env["KAFKA_API_KEY"],
        "sasl.password": env["KAFKA_API_SECRET"],
        "group.id": group_id,
        "client.id": "diagnosis-agent",
        "auto.offset.reset": offset_reset,
        "enable.auto.commit": False,
    }


def producer_conf(env):
    return {
        "bootstrap.servers": env["BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": env["KAFKA_API_KEY"],
        "sasl.password": env["KAFKA_API_SECRET"],
        "client.id": "diagnosis-agent-producer",
        "acks": "all",
    }


def read_topic(env, topic, timeout_s=30, max_records=100000):
    """Read a whole topic from earliest; returns list of (key, value, partition, offset)."""
    sr = make_sr(env)
    deser = AvroDeserializer(sr)
    c = Consumer(consumer_conf(env, f"diagnosis-snapshot-{topic}", "earliest"))
    c.subscribe([topic])
    out, idle = [], 0
    while idle < timeout_s and len(out) < max_records:
        m = c.poll(2)
        if m is None:
            idle += 2
            continue
        idle = 0
        if m.error():
            continue
        k = deser(m.key(), SerializationContext(topic, MessageField.KEY)) if m.key() else None
        v = deser(m.value(), SerializationContext(topic, MessageField.VALUE)) if m.value() else None
        out.append((k, v, m.partition(), m.offset()))
    c.close()
    return out


def load_runbook_index(env, index):
    for k, v, part, off in read_topic(env, "runbooks"):
        if k is None:
            continue
        rid = k["runbook_id"]
        if v is None:
            index.tombstone(rid)
        else:
            index.upsert(rid, v)


def load_device_state(env):
    """device_id -> metric_name -> reading."""
    state = {}
    for k, v, _, _ in read_topic(env, "device.state"):
        if k is None or v is None:
            continue
        state.setdefault(k["device_id"], {})[k["metric_name"]] = {
            **v, "ts_device": _ms(v["ts_device"]), "ingested_at": _ms(v["ingested_at"])}
    return state


def load_alarm_states(env):
    """(device_id, rule_id) -> snapshot."""
    state = {}
    for k, v, _, _ in read_topic(env, "alerts.state"):
        if k is None or v is None:
            continue
        state[(k["device_id"], k["rule_id"])] = {
            **v, "updated_at": _ms(v["updated_at"]),
            "evaluation_start": _ms(v["evaluation_start"]),
            "evaluation_end": _ms(v["evaluation_end"])}
    return state


def load_connectivity(env):
    """device_id -> latest connectivity record (device.connectivity, compacted)."""
    conn = {}
    for k, v, _, _ in read_topic(env, "device.connectivity"):
        if k is None or v is None:
            continue
        conn[k["device_id"]] = {
            **v, "last_contact": _ms(v["last_contact"]),
            "last_transition_at": _ms(v["last_transition_at"])}
    return conn


def load_alert_events(env):
    events = []
    for k, v, _, _ in read_topic(env, "alerts.events"):
        if v is not None:
            events.append({**v, "device_id": k["device_id"],
                           "evaluated_at": _ms(v["evaluated_at"]),
                           "evaluation_start": _ms(v["evaluation_start"]),
                           "evaluation_end": _ms(v["evaluation_end"])})
    return events


def load_aggregates(env, device_id, lo, hi):
    """Recent aggregate history for a device within [lo, hi] evaluated window."""
    rows = []
    for k, v, _, _ in read_topic(env, "metrics.aggregated"):
        if k is None or v is None:
            continue
        if k.get("device_id") != device_id:
            continue
        we = _ms(v.get("window_end") or 0)
        if lo <= we <= hi:
            rows.append({"key": k, "value": v})
    return rows
