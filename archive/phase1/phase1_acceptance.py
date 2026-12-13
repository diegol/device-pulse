import argparse
import json
import os
import time
import uuid
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--prepare-registry", help="write the trusted test inventory locally, then exit")
    parser.add_argument("--registry", help="previously prepared test inventory used by the running validator")
    parser.add_argument("--timeout-seconds", type=int, default=240)
    args = parser.parse_args()
    if args.prepare_registry:
        if args.execute:
            parser.error("prepare the registry before starting the validator and executing the test")
        namespace = "p1-" + uuid.uuid4().hex[:12]
        devices = [dict(tenant_id=tenant, device_id=namespace, site_id="poc-site",
                        device_type="opt", site_tag="outdoor") for tenant in ("tenant-a", "tenant-b")]
        group_id = "telemetry-ingest-validator-lineage-" + namespace
        Path(args.prepare_registry).write_text(json.dumps({
            "version": 1, "run_id": namespace, "validator_group_id": group_id, "devices": devices}, indent=2) + "\n")
        print("Prepared local test inventory; start the validator with --device-registry " + args.prepare_registry
              + " --group-id " + group_id)
        return
    if not args.execute or not args.registry:
        parser.error("--execute --registry PATH authorizes producing records for that prepared POC inventory")
    namespace = json.loads(Path(args.registry).read_text())["run_id"]

    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    required = ("BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET",
                "SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET")
    missing = [key for key in required if not os.environ.get(key)]
    if missing:
        parser.error("missing environment variables: " + ", ".join(missing))
    conf = {"bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"], "log_level": 4,
            "security.protocol": "SASL_SSL", "sasl.mechanisms": "PLAIN",
            "sasl.username": os.environ["KAFKA_API_KEY"],
            "sasl.password": os.environ["KAFKA_API_SECRET"]}
    sr = SchemaRegistryClient({
        "url": os.environ["SCHEMA_REGISTRY_URL"],
        "basic.auth.user.info": os.environ["SCHEMA_REGISTRY_API_KEY"] + ":" + os.environ["SCHEMA_REGISTRY_API_SECRET"],
    })
    root = Path(__file__).resolve().parents[2]
    serializer = AvroSerializer(sr, (root / "telemetry-load-simulator/schemas/telemetry_metric.avsc").read_text(),
                                conf={"auto.register.schemas": False, "use.latest.version": True})
    deserialize = AvroDeserializer(sr)
    consumer = Consumer(conf | {"client.id": "telemetry-test-output-reader",
                                "group.id": "phase1-acceptance-" + uuid.uuid4().hex,
                                "enable.auto.commit": False, "auto.offset.reset": "latest"})
    producer = Producer(conf | {"client.id": "telemetry-test-producer", "acks": "all", "enable.idempotence": True})
    topic = "metrics.aggregated"
    context = SerializationContext("telemetry.raw", MessageField.VALUE)
    errors = []
    now = time.time_ns() // 1_000_000_000 * 1000
    start = now // 60_000 * 60_000
    end = start + 60_000
    series = [("tenant-a", "app-a", "memory", [50, 60, 70]),
              ("tenant-a", "app-b", "memory", [20, 30, 40]),
              ("tenant-b", "app-a", "memory", [70, 80, 90]),
              ("tenant-a", "app-a", "cpu", [10, 20, 30]),
              ("tenant-a", "app-a", "disk_space", [80, 90, 100])]
    expected = {(tenant, app, metric): values for tenant, app, metric, values in series}
    sequence = 0

    def send(timestamp, progress=False):
        nonlocal sequence
        for tenant, app, metric, values in series:
            for index, value in enumerate([values[-1]] if progress else values):
                record = dict(event_id=f"{namespace}-{sequence}", device_id=namespace,
                              tenant_id=tenant, device_type="opt", site_id="poc-site",
                              site_tag="outdoor", labels={"app": app}, conn=None,
                              ts_device=timestamp + index, seq=sequence,
                              metric_name=metric, metric_value=float(value), unit="percent")
                sequence += 1
                producer.produce("telemetry.raw", key=namespace.encode(),
                                 value=serializer(record, context),
                                 on_delivery=lambda error, message: errors.append(error) if error else None)
                producer.poll(0)
        if producer.flush(30) or errors:
            raise RuntimeError("fixture delivery failed")

    try:
        metadata = consumer.list_topics(topic, timeout=30)
        info = metadata.topics[topic]
        if info.error:
            raise RuntimeError("output topic is not available")
        offsets = []
        for partition in info.partitions:
            item = TopicPartition(topic, partition)
            _, high = consumer.get_watermark_offsets(item, timeout=30)
            offsets.append(TopicPartition(topic, partition, high))
        consumer.assign(offsets)
        send(now)
        seen = set()
        progressed = False
        deadline = time.monotonic() + args.timeout_seconds
        while time.monotonic() < deadline:
            if not progressed and time.time_ns() // 1_000_000 >= end + 30_001:
                send(time.time_ns() // 1_000_000, progress=True)
                progressed = True
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError("output consumption failed")
            value = deserialize(message.value(), SerializationContext(topic, MessageField.VALUE))
            if not value or value["dimensions"].get("device_id") != namespace:
                continue
            window_start = int(value["window_start"].timestamp() * 1000)
            if window_start != start:
                continue
            key = deserialize(message.key(), SerializationContext(topic, MessageField.KEY))
            dims = value["dimensions"]
            identity = (dims["tenant_id"], dims["app"], value["metric_name"])
            values = expected[identity]
            assert identity not in seen, "duplicate result in this acceptance run"
            assert key == {"metric_name": identity[2], "period_seconds": 60, **dims}
            assert value["period_seconds"] == 60 and value["unit"] == "percent"
            assert int(value["window_end"].timestamp() * 1000) == end
            assert value["sample_count"] == 3
            assert value["avg"] == sum(values) / 3
            assert value["min"] == min(values) and value["max"] == max(values)
            assert value["sum"] is None and value["percentiles"] == {}
            seen.add(identity)
            if len(seen) == len(expected):
                print(json.dumps({"status": "passed", "groups": len(seen), "run": namespace,
                                  "coverage": ["raw-to-aggregate", "arithmetic", "metric/tenant/app isolation", "Avro key/value"],
                                  "not_covered": ["closed-window late routing", "recovery/replay", "load/cost", "device isolation across multiple IDs"]}))
                return
        raise TimeoutError(f"expected {len(expected)} groups; observed {len(seen)}")
    finally:
        consumer.close()
        producer.flush(30)


if __name__ == "__main__":
    main()
