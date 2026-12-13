"""Kafka stream loop: consume telemetry.raw, route per verdict."""
from __future__ import annotations

import json
import os
import time

from confluent_kafka import Consumer, KafkaError, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from .registry import DeviceRegistry
from .validator import DedupeWindow, Route, Verdict, dlq_record, enrich, late_record, route


def _client_conf() -> dict:
    conf = {"bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"],
            "log_level": 4}  # ADR-0006: warnings+errors only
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


def run(*, device_registry: DeviceRegistry, lateness_ms: int, dedupe_size: int, group_id: str,
        max_events: int | None = None, schema_path: str | None = None,
        device_state: bool = False, device_state_schema_dir: str | None = None,
        max_future_ms: int = 30_000, offset_reset: str = "earliest",
        idle_timeout_seconds: float = 30):
    stats = {"consumed": 0, "validated": 0, "late": 0, "dlq": 0, "dropped": 0}

    if not schema_path:
        raise ValueError("an Avro schema is required for telemetry.validated")
    from pathlib import Path
    registry = _sr_client()
    deser = AvroDeserializer(registry)
    serializer = AvroSerializer(registry, Path(schema_path).read_text(),
                                conf={"auto.register.schemas": False,
                                      "use.latest.version": True})
    state_key_ser = state_val_ser = None
    if device_state:
        if not device_state_schema_dir:
            raise ValueError("device.state Avro schemas are required when device_state is enabled")
        schema_dir = Path(device_state_schema_dir)
        state_key_ser = AvroSerializer(registry, (schema_dir / "device.state-key.avsc").read_text(),
                                       conf={"auto.register.schemas": False,
                                             "use.latest.version": True})
        state_val_ser = AvroSerializer(registry, (schema_dir / "device.state-value.avsc").read_text(),
                                       conf={"auto.register.schemas": False,
                                             "use.latest.version": True})

    consumer = Consumer(_client_conf() | {
        "client.id": "telemetry-validator-consumer",
        "group.id": group_id,
        "auto.offset.reset": offset_reset,
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    })
    producer = Producer(_client_conf() | {
        "client.id": "telemetry-validator-producer",
        "acks": "all",
        "enable.idempotence": True,
    })
    consumer.subscribe(["telemetry.raw"])
    dedupe = DedupeWindow(dedupe_size)
    raw_ctx = SerializationContext("telemetry.raw", MessageField.VALUE)
    val_ctx = SerializationContext("telemetry.validated", MessageField.VALUE)
    state_key_ctx = SerializationContext("device.state", MessageField.KEY)
    state_val_ctx = SerializationContext("device.state", MessageField.VALUE)

    def produce(topic, key, value):
        errors = []
        producer.produce(topic, key=key, value=value,
                         on_delivery=lambda error, message: errors.append(error) if error else None)
        if producer.flush(30):
            raise TimeoutError("output delivery did not finish; input offset not committed")
        if errors:
            raise RuntimeError("output delivery failed; input offset not committed")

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
                    print("validator ready: initial partition positions resolved", flush=True)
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
                continue
            stats["consumed"] += 1
            meta = {"ts_ingest": int(time.time() * 1000),
                    "source_topic": msg.topic(), "partition": msg.partition(),
                    "offset": msg.offset()}
            key = msg.key() or b"unknown"
            try:
                event = deser(msg.value(), raw_ctx)
            except Exception as e:  # not envelope-conformant at all
                produce("telemetry.dlq", key, json.dumps(dlq_record(
                    msg.value(), {"code": "DESERIALIZE", "stage": "schema",
                                  "message": str(e)}, meta)).encode())
                stats["dlq"] += 1
                consumer.commit(msg, asynchronous=False)
                continue

            enriched = device_registry.enrich(event)
            if enriched is None:
                verdict = Verdict(Route.DLQ, error={
                    "code": "DEVICE_METADATA_MISSING", "stage": "metadata",
                    "message": "tenant/device is not registered in the trusted POC inventory"})
            else:
                event = enriched
                verdict = route(event, lateness_ms=lateness_ms, dedupe=dedupe,
                                now_ms=meta["ts_ingest"], max_future_ms=max_future_ms)
            if verdict.route is Route.VALIDATED:
                out = enrich(event)
                v = serializer(out, val_ctx)
                produce("telemetry.validated", key, v)
                if device_state:
                    produce("device.state",
                            state_key_ser({"device_id": out["device_id"],
                                           "metric_name": out["metric_name"]}, state_key_ctx),
                            state_val_ser({"metric_value": out["metric_value"], "unit": out["unit"],
                                           "ts_device": out["ts_device"],
                                           "ingested_at": meta["ts_ingest"], "seq": out["seq"],
                                           "tenant_id": out["tenant_id"],
                                           "app": (out.get("labels") or {}).get("app"),
                                           "device_type": out.get("device_type"),
                                           "site_tag": out.get("site_tag")}, state_val_ctx))
                stats["validated"] += 1
            elif verdict.route is Route.LATE:
                produce("telemetry.late", key,
                        json.dumps(late_record(event, verdict, meta), default=str).encode())
                stats["late"] += 1
            elif verdict.route is Route.DLQ:
                produce("telemetry.dlq", key, json.dumps(dlq_record(
                    msg.value(), verdict.error, meta)).encode())
                stats["dlq"] += 1
            else:
                stats["dropped"] += 1
            consumer.commit(msg, asynchronous=False)
    finally:
        consumer.close()
        producer.flush(30)
        print(f"validator summary: {stats}")
    return stats
