import argparse
import json
import os
import time
import uuid
from pathlib import Path

from phase2_acceptance import OUTPUTS, SOURCE, fingerprint, normalize
from phase2_model import THRESHOLDS, evaluate, scalar_record


def verify(document, records):
    run = document["run_id"]
    case = run + "-case"
    raw = [row["value"] for row in records if row["topic"] == "telemetry.raw"]
    validated = [row["value"] for row in records if row["topic"] == "telemetry.validated"]
    scalars = []
    for metric, threshold in THRESHOLDS.items():
        samples = [row for row in raw if row["device_id"] == case and row["metric_name"] == metric]
        if len(samples) != 3 or len({row["ts_device"] // 60000 for row in samples}) != 1:
            raise AssertionError("retained raw arithmetic fixture is incomplete")
        start = samples[0]["ts_device"] // 60000 * 60000
        observed = sum(row["metric_value"] for row in samples) / 3
        if observed != float(threshold + 1):
            raise AssertionError("raw fixture differs from its approved arithmetic scenario")
        key, value = scalar_record(metric, case, 0, observed)
        scalars.append((key, value | {"window_start": start, "window_end": start + 60000, "sample_count": 3}))
    expected = {SOURCE: {fingerprint(value) for key, value in scalars},
                **{topic: {fingerprint(value) for value in values} for topic, values in zip(OUTPUTS, evaluate(scalars))}}
    actual = {topic: set() for topic in expected}
    for row in records:
        topic, value = row["topic"], row["value"]
        device = value.get("device_id") or value.get("dimensions", {}).get("device_id")
        if topic not in expected or device != case:
            continue
        identity = fingerprint(value)
        if identity not in expected[topic] or identity in actual[topic]:
            raise AssertionError("retained output differs from oracle or repeats an append record")
        wanted_key = next((key for key, v in scalars if v["metric_name"] == value["metric_name"]), None) if topic == SOURCE else {
            "rule_id": value["rule_id"], "device_id": case}
        if row["key"] != wanted_key:
            raise AssertionError("retained output key differs from exact schema contract")
        actual[topic].add(identity)
    raw_ids = {row["event_id"] for row in raw}
    validated_ids = {row["event_id"] for row in validated}
    all_validated = len(raw) == len(raw_ids) == document["publication_count"] and raw_ids == validated_ids and len(validated) == len(raw)
    flow_complete = all(actual[topic] == expected[topic] for topic in expected)
    return {"status": "passed" if all_validated and flow_complete else "incomplete", "all_raw_validated": all_validated,
            "case_flow_complete": flow_complete, "raw_count": len(raw), "validated_count": len(validated),
            "actual_case_counts": {topic: len(values) for topic, values in actual.items()},
            "expected_case_counts": {topic: len(values) for topic, values in expected.items()}}


def main():
    parser = argparse.ArgumentParser(description="Bounded read-only verification of a retained raw fixture; never writes Kafka or starts jobs.")
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    if args.evidence.exists():
        parser.error("refusing to overwrite evidence")
    document = json.loads(args.inventory.read_text())
    from confluent_kafka import Consumer, KafkaError, TopicPartition
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    sr = SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"], "basic.auth.user.info":
                               os.environ["SCHEMA_REGISTRY_API_KEY"] + ":" + os.environ["SCHEMA_REGISTRY_API_SECRET"]})
    decode = AvroDeserializer(sr)
    consumer = Consumer({"bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"], "security.protocol": "SASL_SSL",
                         "sasl.mechanisms": "PLAIN", "sasl.username": os.environ["KAFKA_API_KEY"],
                         "sasl.password": os.environ["KAFKA_API_SECRET"], "log_level": 4,
                         "client.id": "telemetry-phase2-retained-output-reader", "group.id": "p2-retained-" + uuid.uuid4().hex,
                         "enable.auto.commit": False, "enable.partition.eof": True, "isolation.level": "read_committed",
                         "allow.auto.create.topics": False})
    report = {"run_id": document["run_id"], "published": 0, "started_jobs": 0, "records": []}
    try:
        positions, ends = [], {}
        for topic in ("telemetry.raw", "telemetry.validated", SOURCE, *OUTPUTS):
            info = consumer.list_topics(topic, timeout=30).topics[topic]
            if info.error:
                raise RuntimeError("unavailable topic: " + topic)
            for partition in info.partitions:
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=30)
                if low < high:
                    positions.append(TopicPartition(topic, partition, low))
                    ends[(topic, partition)] = high
        consumer.assign(positions)
        deadline = time.monotonic() + 120
        while ends and time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            identity = message.topic(), message.partition()
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    raise RuntimeError("retained reader error")
                if message.offset() >= ends.get(identity, 10**30):
                    ends.pop(identity, None)
                continue
            if message.offset() + 1 >= ends.get(identity, 10**30):
                ends.pop(identity, None)
            if message.value() is None:
                continue
            topic = message.topic()
            if topic.startswith("telemetry.") and not (message.key() or b"").startswith(document["run_id"].encode()):
                continue
            value = normalize(decode(message.value(), SerializationContext(topic, MessageField.VALUE)), drop_clock=False)
            device = value.get("device_id") or value.get("dimensions", {}).get("device_id", "")
            if not device.startswith(document["run_id"]):
                continue
            key = message.key().decode() if topic.startswith("telemetry.") else decode(message.key(), SerializationContext(topic, MessageField.KEY))
            report["records"].append({"topic": topic, "key": key, "value": value, "partition": message.partition(), "offset": message.offset()})
        report["bounded_scan_complete"] = not ends
        report.update(verify(document, report["records"]))
        if ends:
            report["status"] = "incomplete"
    finally:
        consumer.close()
        with args.evidence.open("x") as output:
            json.dump(report, output, indent=2)
    print(json.dumps({key: value for key, value in report.items() if key != "records"}, indent=2))


if __name__ == "__main__":
    main()
