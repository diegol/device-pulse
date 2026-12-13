"""Kafka stream loop: consume runbooks.cdc, emit normalized runbooks / quarantine."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from .materialize import IGNORE, QUARANTINE, TOMBSTONE, UPSERT, MaterializerState, evaluate

LANDING_TOPIC = "runbooks.cdc"
NORMALIZED_TOPIC = "runbooks"
QUARANTINE_TOPIC = "runbooks.quarantine"


def _client_conf() -> dict:
    conf = {"bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"],
            "log_level": 4}
    key = os.environ.get("KAFKA_API_KEY")
    if key:
        conf.update({
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": key,
            "sasl.password": os.environ["KAFKA_API_SECRET"],
        })
    return conf


def _sr_client() -> SchemaRegistryClient:
    conf = {"url": os.environ["SCHEMA_REGISTRY_URL"]}
    key = os.environ.get("SCHEMA_REGISTRY_API_KEY")
    if key:
        conf["basic.auth.user.info"] = (
            f"{key}:{os.environ['SCHEMA_REGISTRY_API_SECRET']}")
    return SchemaRegistryClient(conf)


def run(*, schema_dir: str, group_id: str, max_events: int | None = None,
        offset_reset: str = "earliest", idle_timeout_seconds: float = 30):
    stats = {"consumed": 0, "upserted": 0, "tombstoned": 0, "ignored": 0,
             "quarantined": 0, "errors": 0}

    schemas = Path(schema_dir)
    registry = _sr_client()
    key_deser = AvroDeserializer(registry)
    val_deser = AvroDeserializer(registry)
    ser_conf = {"auto.register.schemas": False, "use.latest.version": True}
    out_key_ser = AvroSerializer(registry, (schemas / "runbooks-key.avsc").read_text(), conf=ser_conf)
    out_val_ser = AvroSerializer(registry, (schemas / "runbooks-value.avsc").read_text(), conf=ser_conf)
    q_key_ser = AvroSerializer(registry, (schemas / "runbooks.quarantine-key.avsc").read_text(), conf=ser_conf)
    q_val_ser = AvroSerializer(registry, (schemas / "runbooks.quarantine-value.avsc").read_text(), conf=ser_conf)

    consumer = Consumer(_client_conf() | {
        "client.id": "runbook-materializer-consumer",
        "group.id": group_id,
        "auto.offset.reset": offset_reset,
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    })
    producer = Producer(_client_conf() | {
        "client.id": "runbook-materializer-producer",
        "acks": "all",
        "enable.idempotence": True,
    })
    consumer.subscribe([LANDING_TOPIC])
    state = MaterializerState()
    out_key_ctx = SerializationContext(NORMALIZED_TOPIC, MessageField.KEY)
    out_val_ctx = SerializationContext(NORMALIZED_TOPIC, MessageField.VALUE)
    q_key_ctx = SerializationContext(QUARANTINE_TOPIC, MessageField.KEY)
    q_val_ctx = SerializationContext(QUARANTINE_TOPIC, MessageField.VALUE)

    def produce(topic, key, value):
        errors = []
        producer.produce(topic, key=key, value=value,
                         on_delivery=lambda error, message: errors.append(error) if error else None)
        if producer.flush(30):
            raise TimeoutError("output delivery did not finish; input offset not committed")
        if errors:
            raise RuntimeError("output delivery failed; input offset not committed")

    def quarantine(msg, key, raw_value, error_type, detail):
        if isinstance(key, dict) and key.get("runbook_id"):
            qkey = str(key["runbook_id"])
        else:
            qkey = "unparseable"
        try:
            payload = json.dumps(raw_value, default=str)
        except (ValueError, TypeError):
            payload = repr(raw_value)
        produce(QUARANTINE_TOPIC,
                q_key_ser({"key": qkey}, q_key_ctx),
                q_val_ser({"error_type": error_type, "error_detail": detail,
                           "source_topic": msg.topic(), "source_partition": msg.partition(),
                           "source_offset": msg.offset(), "failed_at_ms": int(time.time() * 1000),
                           "payload": payload}, q_val_ctx))

    idle_since = None
    ready = False
    eof_partitions = set()
    try:
        while max_events is None or stats["consumed"] < max_events:
            msg = consumer.poll(10)
            is_eof = msg is not None and msg.error() is not None and msg.error().code() == KafkaError._PARTITION_EOF
            if is_eof:
                eof_partitions.add(msg.partition())
            if not ready:
                assignment = consumer.assignment()
                if assignment and all(p.offset >= 0 or p.partition in eof_partitions
                                      for p in consumer.position(assignment)):
                    print("materializer ready: initial partition positions resolved", flush=True)
                    ready = True
            if is_eof:
                continue
            if msg is None:
                if idle_since is None:
                    idle_since = time.time()
                if max_events is not None and time.time() - idle_since > idle_timeout_seconds:
                    print("idle timeout — stopping")
                    break
                continue
            idle_since = None
            if msg.error():
                print(f"consume error: {msg.error()}")
                stats["errors"] += 1
                continue
            stats["consumed"] += 1

            try:
                key = key_deser(msg.key(), SerializationContext(msg.topic(), MessageField.KEY))
            except Exception as e:
                quarantine(msg, None, None, "DESERIALIZE", f"key deserialization failed: {e}")
                stats["quarantined"] += 1
                consumer.commit(msg, asynchronous=False)
                continue
            try:
                envelope = val_deser(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
            except Exception as e:
                quarantine(msg, key, None, "DESERIALIZE", f"value deserialization failed: {e}")
                stats["quarantined"] += 1
                consumer.commit(msg, asynchronous=False)
                continue

            action = evaluate(key, envelope, state)
            if action.kind == UPSERT:
                produce(NORMALIZED_TOPIC,
                        out_key_ser({"runbook_id": action.runbook_id}, out_key_ctx),
                        out_val_ser(action.value, out_val_ctx))
                stats["upserted"] += 1
            elif action.kind == TOMBSTONE:
                produce(NORMALIZED_TOPIC,
                        out_key_ser({"runbook_id": action.runbook_id}, out_key_ctx),
                        None)
                stats["tombstoned"] += 1
            elif action.kind == QUARANTINE:
                quarantine(msg, key, envelope, action.error_type, action.error_detail)
                stats["quarantined"] += 1
            else:
                stats["ignored"] += 1
            consumer.commit(msg, asynchronous=False)
    finally:
        consumer.close()
        producer.flush(30)
        print(f"materializer summary: {stats}")
    return stats
