"""Kafka I/O: snapshot load of device.state + own device.connectivity (restart
dedupe), bounded tick loop, produces state/events on transitions only."""

import datetime

from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext


def _ms(v):
    if isinstance(v, datetime.datetime):
        return int(v.timestamp() * 1000)
    return int(v)


def make_sr(env):
    return SchemaRegistryClient({
        "url": env["SCHEMA_REGISTRY_URL"],
        "basic.auth.user.info": env["SCHEMA_REGISTRY_API_KEY"] + ":" + env["SCHEMA_REGISTRY_API_SECRET"],
    })


def consumer_conf(env, group_id):
    return {
        "bootstrap.servers": env["BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": env["KAFKA_API_KEY"],
        "sasl.password": env["KAFKA_API_SECRET"],
        "group.id": group_id,
        "client.id": "connectivity-monitor",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }


def producer_conf(env):
    return {
        "bootstrap.servers": env["BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": env["KAFKA_API_KEY"],
        "sasl.password": env["KAFKA_API_SECRET"],
        "client.id": "connectivity-monitor-producer",
        "acks": "all",
    }


def read_topic(env, topic, group_id, timeout_s=30):
    sr = make_sr(env)
    deser = AvroDeserializer(sr)
    c = Consumer(consumer_conf(env, group_id))
    c.subscribe([topic])
    out, idle = [], 0
    while idle < timeout_s:
        m = c.poll(2)
        if m is None:
            idle += 2
            continue
        idle = 0
        if m.error():
            continue
        k = deser(m.key(), SerializationContext(topic, MessageField.KEY)) if m.key() else None
        v = deser(m.value(), SerializationContext(topic, MessageField.VALUE)) if m.value() else None
        out.append((k, v))
    c.close()
    return out


def load_contacts(env, table, timestamp_field):
    """Fold all of device.state into the ContactTable."""
    for k, v in read_topic(env, "device.state", "connectivity-snapshot-input"):
        if k is None:
            continue
        if v is None:
            table.tombstone(k["device_id"])
            continue
        table.record(k["device_id"], _ms(v[timestamp_field]), v.get("tenant_id"))


def load_prior_states(env):
    """device_id -> latest connectivity record (restart dedupe)."""
    prior = {}
    for k, v in read_topic(env, "device.connectivity", "connectivity-snapshot-output"):
        if k is None:
            continue
        prior[k["device_id"]] = v
    return prior
