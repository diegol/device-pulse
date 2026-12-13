import argparse
import ast
import json
import os
import selectors
import subprocess
import sys
import time
import uuid
import zlib
from pathlib import Path

from phase2_acceptance import OUTPUTS, ROOT, SOURCE, fingerprint, normalize, wait_for_writers
from phase2_model import THRESHOLDS, evaluate, scalar_record


def inventory():
    run = "p2raw-" + uuid.uuid4().hex[:12]
    progress = {}
    for index in range(10000):
        device = run + "-progress-" + str(index)
        progress.setdefault(zlib.crc32(device.encode()) % 12, device)
        if len(progress) == 12:
            break
    if len(progress) != 12:
        raise ValueError("could not prepare partition progress identities")
    devices = [run + "-case", *progress.values()]
    return {"version": 1, "run_id": run, "publication_count": 45, "progress": list(progress.values()),
            "devices": [dict(tenant_id="t-1", device_id=device, device_type="opt", site_tag="outdoor", site_id="poc-site")
                        for device in devices]}


def case_records(document, start):
    rows = []
    expected = []
    for metric, threshold in THRESHOLDS.items():
        key, value = scalar_record(metric, document["run_id"] + "-case", 0, float(threshold + 1))
        expected.append((key, value | {"window_start": start, "window_end": start + 60000, "sample_count": 3}))
        for index, reading in enumerate((threshold, threshold + 1, threshold + 2)):
            rows.append((metric, document["run_id"] + "-case", start + 1000 + index, reading))
    return rows, expected


def execute(args, document):
    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext
    from flink_inspect import Flink

    report = {"run_id": document["run_id"], "status": "failed", "enqueued": 0, "published": 0,
              "budget": 45, "readiness_history": [], "decoded_output": [],
              "duplicates": [], "unexpected": [],
              "not_covered": ["late-after-watermark", "managed restart", "cold replay", "load/cost"]}
    consumer = producer = validator = None
    log = []
    collected = False
    try:
        wait_for_writers(Flink(), report["readiness_history"], scalar_running=True)
        validator = subprocess.Popen([sys.executable, "-m", "ingest_validator.cli", "--device-registry", str(args.inventory.resolve()),
                                      "--group-id", document["run_id"], "--offset-reset", "latest", "--max-events", "45",
                                      "--idle-timeout-seconds", "180"], cwd=ROOT / "telemetry-ingest-validator",
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        with selectors.DefaultSelector() as selector:
            selector.register(validator.stdout, selectors.EVENT_READ)
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                if selector.select(1):
                    line = validator.stdout.readline()
                    log.append(line.rstrip())
                    if "validator ready: initial partition positions resolved" in line:
                        break
                if validator.poll() is not None:
                    raise RuntimeError("validator exited before readiness")
            else:
                raise TimeoutError("validator readiness timed out")
        conf = {"bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"], "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN", "sasl.username": os.environ["KAFKA_API_KEY"],
                "sasl.password": os.environ["KAFKA_API_SECRET"], "log_level": 4, "allow.auto.create.topics": False}
        sr = SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"], "basic.auth.user.info":
                                   os.environ["SCHEMA_REGISTRY_API_KEY"] + ":" + os.environ["SCHEMA_REGISTRY_API_SECRET"]})
        serializer = AvroSerializer(sr, (ROOT / "telemetry-load-simulator/schemas/telemetry_metric.avsc").read_text(),
                                    conf={"auto.register.schemas": False, "use.latest.version": True})
        deserialize = AvroDeserializer(sr)
        consumer = Consumer(conf | {"client.id": "telemetry-phase2-raw-output-reader", "group.id": document["run_id"] + "-reader",
                                    "enable.auto.commit": False, "isolation.level": "read_committed"})
        producer = Producer(conf | {"client.id": "telemetry-phase2-raw-producer", "acks": "all", "enable.idempotence": True})
        metadata = consumer.list_topics(timeout=30)
        positions = []
        for topic in (SOURCE, *OUTPUTS):
            info = metadata.topics[topic]
            if info.error:
                raise RuntimeError("unavailable output: " + topic)
            for partition in info.partitions:
                _, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=30)
                positions.append(TopicPartition(topic, partition, high))
        consumer.assign(positions)
        minute = int(time.time() * 1000) // 60000 * 60000
        rows, scalars = case_records(document, minute)
        states, events, rejected = evaluate(scalars)
        expected = {SOURCE: {fingerprint(value) for key, value in scalars},
                    **{topic: {fingerprint(value) for value in values} for topic, values in zip(OUTPUTS, (states, events, rejected))}}
        actual = {topic: set() for topic in expected}
        errors = []

        def delivered(error, message):
            if error:
                errors.append(str(error))
            else:
                report["published"] += 1

        def send(metric, device, timestamp, reading):
            sequence = report["enqueued"]
            if sequence >= 45:
                raise ValueError("raw publication budget exhausted")
            event = dict(event_id=f"{document['run_id']}-{sequence}", device_id=device, tenant_id="t-1",
                         device_type="opt", site_id="poc-site", site_tag="outdoor", labels={"app": "pos-service"},
                         conn=None, ts_device=timestamp, seq=sequence, metric_name=metric, metric_value=float(reading), unit="percent")
            producer.produce("telemetry.raw", key=device.encode(), value=serializer(event, SerializationContext("telemetry.raw", MessageField.VALUE)),
                             on_delivery=delivered)
            report["enqueued"] += 1
            producer.poll(0)

        with args.inventory.with_suffix(".executed").open("x") as marker:
            marker.write(document["run_id"] + "\n")
        for row in rows:
            send(*row)
        if producer.flush(30) or errors:
            raise RuntimeError("raw publication failed; do not retry")
        for wave in range(3):
            while int(time.time() * 1000) < minute + wave * 60000 + 31000:
                time.sleep(1)
            for device in document["progress"]:
                send("cpu", device, int(time.time() * 1000), 10)
            if producer.flush(30) or errors:
                raise RuntimeError("progress publication failed; do not retry")
        deadline = time.monotonic() + 480
        matched = None
        while time.monotonic() < deadline:
            if matched is not None and time.monotonic() - matched >= 10:
                report["outputs_complete"] = True
                break
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError("output consumer error")
            topic = message.topic()
            value = deserialize(message.value(), SerializationContext(topic, MessageField.VALUE))
            if (value.get("device_id") or value.get("dimensions", {}).get("device_id")) != document["run_id"] + "-case":
                continue
            key = deserialize(message.key(), SerializationContext(topic, MessageField.KEY))
            wanted_key = next((k for k, v in scalars if v["metric_name"] == value["metric_name"]), None) if topic == SOURCE else {
                "rule_id": value["rule_id"], "device_id": document["run_id"] + "-case"}
            if key != wanted_key:
                raise AssertionError("output key differs from exact contract")
            identity = fingerprint(value)
            report["decoded_output"].append({"topic": topic, "key": key, "value": normalize(value, drop_clock=False)})
            if identity in actual[topic]:
                report["duplicates"].append({"topic": topic, "identity": identity})
                continue
            if identity not in expected[topic]:
                report["unexpected"].append({"topic": topic, "key": key, "value": normalize(value, drop_clock=False)})
                continue
            actual[topic].add(identity)
            if all(actual[t] == expected[t] for t in expected) and matched is None:
                matched = time.monotonic()
        if not report.get("outputs_complete"):
            raise TimeoutError("raw-to-alert outputs incomplete")
        stdout, _ = validator.communicate(timeout=60)
        collected = True
        log.extend(stdout.splitlines())
        report["validator_log"] = log
        summary = next(line.removeprefix("validator summary: ") for line in log if line.startswith("validator summary: "))
        report["validator_stats"] = ast.literal_eval(summary)
        if validator.returncode != 0 or report["validator_stats"] != {"consumed": 45, "validated": 45, "late": 0, "dlq": 0, "dropped": 0}:
            report["status"] = "failed"
            raise AssertionError("validator did not validate exactly the approved raw budget")
        report["actual_counts"] = {topic: len(values) for topic, values in actual.items()}
        report["status"] = "passed"
    except Exception as error:
        report["status"] = "failed"
        report["error"] = type(error).__name__ + ": " + str(error)
        raise
    finally:
        if validator is not None:
            if validator.poll() is None:
                validator.terminate()
            if not collected:
                stdout, _ = validator.communicate(timeout=30)
                log.extend(stdout.splitlines())
            report["validator_log"] = log
            summaries = [line.removeprefix("validator summary: ") for line in log if line.startswith("validator summary: ")]
            if summaries:
                report["validator_stats"] = ast.literal_eval(summaries[-1])
        if consumer is not None:
            consumer.close()
        if producer is not None:
            producer.flush(30)
        with args.evidence.open("x") as output:
            json.dump(report, output, indent=2)
    print(json.dumps({key: report[key] for key in ("run_id", "status", "published", "actual_counts", "not_covered")}, indent=2))


def main():
    parser = argparse.ArgumentParser(description="Prepare locally or execute one approved 45-record raw-to-alert run.")
    parser.add_argument("--prepare", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--inventory", type=Path)
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--budget", type=int)
    args = parser.parse_args()
    if args.prepare and not args.execute:
        document = inventory()
        with args.prepare.open("x") as output:
            json.dump(document, output, indent=2)
        print(json.dumps({"run_id": document["run_id"], "budget": 45, "published": 0}))
        return
    if not args.execute or not args.inventory or not args.evidence or args.budget != 45:
        parser.error("requires --execute --inventory PATH --evidence PATH --budget 45 and explicit approval")
    document = json.loads(args.inventory.read_text())
    if args.evidence.exists() or args.inventory.with_suffix(".executed").exists():
        parser.error("evidence/marker already exists; refusing another attempt")
    if document.get("version") != 1 or document.get("publication_count") != 45 or len(document["progress"]) != 12:
        parser.error("inventory does not match the approved scope")
    execute(args, document)


if __name__ == "__main__":
    main()
