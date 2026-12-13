"""Kafka I/O: bounded consume of alerts.events, manual commits after
delivery outcomes, optional failure records to alerts.delivery-failures."""

import datetime

from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import (AvroDeserializer,
                                                  AvroSerializer)
from confluent_kafka.serialization import (MessageField,
                                           SerializationContext)


def _ms(v):
    if isinstance(v, datetime.datetime):
        return int(v.timestamp() * 1000)
    return int(v)


def make_sr(env):
    return SchemaRegistryClient({
        "url": env["SCHEMA_REGISTRY_URL"],
        "basic.auth.user.info": env["SCHEMA_REGISTRY_API_KEY"] + ":" +
        env["SCHEMA_REGISTRY_API_SECRET"],
    })


def consumer_conf(env, group_id, offset_reset="earliest"):
    return {
        "bootstrap.servers": env["BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": env["KAFKA_API_KEY"],
        "sasl.password": env["KAFKA_API_SECRET"],
        "group.id": group_id,
        "client.id": "pagerduty-connector",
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
        "client.id": "pagerduty-connector-producer",
        "acks": "all",
    }


def consume_events(env, group_id, max_events=None, idle_timeout_s=30,
                   offset_reset="earliest"):
    """Yield (key, value, message) — value timestamps normalized to ms."""
    sr = make_sr(env)
    deser = AvroDeserializer(sr)
    c = Consumer(consumer_conf(env, group_id, offset_reset))
    c.subscribe(["alerts.events"])
    seen, idle = 0, 0
    try:
        while idle < idle_timeout_s and (max_events is None
                                         or seen < max_events):
            m = c.poll(2)
            if m is None:
                idle += 2
                continue
            if m.error():
                continue
            raw = m.value()
            if raw is None:  # tombstone
                continue
            v = deser(raw, SerializationContext("alerts.events",
                                                MessageField.VALUE))
            if not isinstance(v, dict):
                continue
            idle = 0
            seen += 1
            for f in ("evaluated_at", "evaluation_start", "evaluation_end"):
                if v.get(f) is not None:
                    v[f] = _ms(v[f])
            yield m.key(), v, m
    finally:
        c.close()


def make_failure_producer(env, key_schema_path, value_schema_path):
    sr = make_sr(env)
    ks = AvroSerializer(sr, open(key_schema_path).read())
    vs = AvroSerializer(sr, open(value_schema_path).read())
    p = Producer(producer_conf(env))

    def send(rec):
        p.produce("alerts.delivery-failures",
                  key=ks({"event_id": rec["event_id"]},
                         SerializationContext("alerts.delivery-failures",
                                              MessageField.KEY)),
                  value=vs(rec,
                           SerializationContext("alerts.delivery-failures",
                                                MessageField.VALUE)))
    return p, send
