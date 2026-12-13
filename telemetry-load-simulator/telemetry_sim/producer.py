"""Kafka producer wrapper — delivery semantics per capability ADR-0002."""
from __future__ import annotations

import json
from pathlib import Path


class Emitters:
    @staticmethod
    def dry_run():
        def emit(key, value, headers):
            if isinstance(value, bytes):
                value = value.decode("utf-8", "replace")
            print(json.dumps({"key": key, "headers": headers, "value": value}))
        return emit

    @staticmethod
    def kafka(bootstrap: str, topic: str, schema_registry: str | None,
              schema_path: str | None, delivered, failed):
        import os

        from confluent_kafka import Producer

        serializer = None
        if schema_registry and schema_path:
            from confluent_kafka.schema_registry import SchemaRegistryClient
            from confluent_kafka.schema_registry.avro import AvroSerializer
            from confluent_kafka.serialization import MessageField, SerializationContext

            sr_conf = {"url": schema_registry}
            sr_key = os.environ.get("SCHEMA_REGISTRY_API_KEY")
            if sr_key:
                sr_conf["basic.auth.user.info"] = (
                    f"{sr_key}:{os.environ['SCHEMA_REGISTRY_API_SECRET']}")
            sr = SchemaRegistryClient(sr_conf)
            schema = Path(schema_path).read_text(encoding="utf-8")
            avro = AvroSerializer(sr, schema, conf={
                "auto.register.schemas": False,
                "use.latest.version": True,
            })
            ctx = SerializationContext(topic, MessageField.VALUE)

            def serializer(v):
                return v if isinstance(v, bytes) else avro(v, ctx)

        conf = {
            "bootstrap.servers": bootstrap,
            "client.id": "telemetry-simulator-producer",
            "acks": "all",
            "enable.idempotence": True,
            "max.in.flight.requests.per.connection": 5,
            "linger.ms": 50,
            "batch.size": 65536,
            "retries": 2_147_483_647,
            "log_level": 4,  # ADR-0006: warnings+errors only
        }
        kafka_key = os.environ.get("KAFKA_API_KEY")
        if kafka_key:
            conf.update({
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": kafka_key,
                "sasl.password": os.environ["KAFKA_API_SECRET"],
            })
        producer = Producer(conf)
        stats = {"delivered": 0, "failed": 0}

        def on_delivery(err, msg):
            if err:
                stats["failed"] += 1
                print(f"delivery failed key={msg.key()}: {err}")
            else:
                stats["delivered"] += 1

        def emit(key, value, headers):
            v = serializer(value) if serializer else (
                value if isinstance(value, bytes) else json.dumps(value).encode()
            )
            producer.produce(topic, key=key.encode(), value=v,
                             headers=headers, on_delivery=on_delivery)
            producer.poll(0)

        emit.flush = lambda: (producer.flush(), print(
            f"producer summary: delivered={stats['delivered']} failed={stats['failed']}"))
        return emit
