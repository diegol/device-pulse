"""Kafka I/O: bounded consume of alerts.events + upsert producer to
alerts.recent. Manual commit, no auto-commit; Avro via registered subjects."""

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
        "client.id": "alerts-recent-projector",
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
        "client.id": "alerts-recent-projector-producer",
        "acks": "all",
    }


def consume_events(env, group_id, max_events=None, idle_timeout_s=30,
                   offset_reset="earliest", follow=False):
    """Yield (key, value) pairs from alerts.events, timestamps as ms.
    follow=True consumes indefinitely (no idle exit)."""
    sr = make_sr(env)
    deser = AvroDeserializer(sr)
    c = Consumer(consumer_conf(env, group_id, offset_reset))
    c.subscribe(["alerts.events"])
    seen, idle = 0, 0
    try:
        while (follow or idle < idle_timeout_s) and (max_events is None
                                                     or seen < max_events):
            m = c.poll(2)
            if m is None:
                idle += 2
                continue
            if m.error():
                continue
            raw = m.value()
            if raw is None:
                continue
            v = deser(raw, SerializationContext("alerts.events",
                                                MessageField.VALUE))
            if not isinstance(v, dict):
                continue
            k = None
            if m.key():
                kd = deser(m.key(), SerializationContext(
                    "alerts.events", MessageField.KEY))
                if isinstance(kd, dict):
                    k = kd
            for f in ("evaluated_at", "evaluation_start", "evaluation_end"):
                if v.get(f) is not None:
                    v[f] = _ms(v[f])
            idle = 0
            seen += 1
            yield k, v
    finally:
        c.close()


def make_recent_producer(env, schemas_dir):
    sr = make_sr(env)
    ks = AvroSerializer(sr, open(f"{schemas_dir}/alerts.recent-key.avsc").read())
    vs = AvroSerializer(sr, open(f"{schemas_dir}/alerts.recent-value.avsc").read())
    p = Producer(producer_conf(env))

    def send(device_id, value):
        p.produce("alerts.recent",
                  key=ks({"device_id": device_id},
                         SerializationContext("alerts.recent",
                                              MessageField.KEY)),
                  value=vs(value, SerializationContext("alerts.recent",
                                                       MessageField.VALUE))
                  if value is not None else None)
    return p, send
