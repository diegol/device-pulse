import argparse
import hashlib
import json
import os
import time
import uuid
import zlib
from datetime import datetime
from pathlib import Path

from phase2_model import THRESHOLDS, evaluate, scalar_record

ROOT = Path(__file__).resolve().parents[1]
SOURCE = "metrics.aggregated.scalar"
OUTPUTS = ("alerts.state", "alerts.events", "alerts.evaluation-rejections")


def fixture(run_id=None):
    run = run_id or "p2-" + uuid.uuid4().hex[:12]
    rows = []
    for device in (run + "-a", run + "-b"):
        for metric, threshold in THRESHOLDS.items():
            rows.extend(scalar_record(metric, device, i, v) for i, v in enumerate(
                (threshold, threshold + 1, threshold + 2, None, threshold - 1)))
    rows.append(scalar_record("cpu", run + "-first-breach", 0, 95.0))
    rows.append((dict(rows[0][0]), dict(rows[0][1])))
    rows.extend([scalar_record("cpu", run + "-conflict", 0, 91.0),
                 scalar_record("cpu", run + "-conflict", 0, 99.0)])
    key, value = scalar_record("cpu", run + "-wrong-tenant", 0, 95.0)
    key = key | {"tenant_id": "t-2"}
    rows.append((key, value | {"dimensions": value["dimensions"] | {"tenant_id": "t-2"}}))
    rows.append(scalar_record("cpu", run + "|pipe", 0, 95.0))
    for count in (0, -1):
        key, value = scalar_record("cpu", run + "-count-" + str(count), 0, 95.0)
        rows.append((key, value | {"sample_count": count}))
    rows.append(scalar_record("temperature", run + "-unrelated", 0, 30.0))
    base = (time.time_ns() // 1_000_000 // 60_000 - 60) * 60_000
    epoch = rows[0][1]["window_start"]
    for key, value in rows:
        value["window_start"] = base + value["window_start"] - epoch
        value["window_end"] = value["window_start"] + 60_000
    rows.sort(key=lambda item: item[1]["window_end"])
    return {"version": 1, "run_id": run, "partitions": 12, "records": rows,
            "publication_count": len(rows) + 12,
            "coverage": ["scalar-to-alert", "three thresholds", "two devices", "boundary equality", "first breach",
                         "null/nonpositive ignored", "identical duplicate", "conflicting duplicate", "invalid metadata",
                         "Avro key/value", "deterministic event IDs"],
            "not_covered": ["raw-to-scalar", "same-statement restart", "failure recovery", "cold rebuild",
                            "post-watermark late behavior", "load/cost", "production cutover"]}


def normalize(value, drop_clock=True):
    if isinstance(value, datetime):
        return int(value.timestamp() * 1000)
    if isinstance(value, dict):
        return {k: normalize(v, drop_clock) for k, v in value.items()
                if not drop_clock or k not in ("evaluated_at", "updated_at", "recorded_at")}
    if isinstance(value, list):
        return [normalize(v, drop_clock) for v in value]
    return value


def fingerprint(value):
    return json.dumps(normalize(value), sort_keys=True, ensure_ascii=False)


def wait_for_writers(client, history, scalar_running=False):
    started = time.monotonic()
    stable = 0
    while True:
        writers = {name: client.request("/statements/phase2-" + name + "-v1")
                   for name in ("scalar", "state", "events", "rejections")}
        phases = {name: data["status"]["phase"] for name, data in writers.items()}
        elapsed = time.monotonic() - started
        history.append({"elapsed_seconds": round(elapsed, 2), "phases": phases})
        if any(phase in ("FAILED", "COMPLETED") for phase in phases.values()):
            raise RuntimeError("unexpected terminal writer status: " + json.dumps(phases))
        ready = all(data["status"]["phase"] == ("STOPPED" if name == "scalar" and not scalar_running else "RUNNING")
                    and data["spec"].get("stopped", False) == (name == "scalar" and not scalar_running)
                    for name, data in writers.items())
        stable = stable + 1 if ready else 0
        if stable == 2:
            return phases
        if elapsed >= 120 or (elapsed >= 60 and "PENDING" in phases.values()):
            raise TimeoutError("writer readiness requires investigation: " + json.dumps(phases))
        time.sleep(2)


def execute(document, timeout, evidence, marker):
    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext
    from flink_inspect import Flink

    required = ("BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET", "SCHEMA_REGISTRY_URL",
                "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET")
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        raise ValueError("missing variable names: " + ", ".join(missing))
    client = Flink()
    history = []
    try:
        statuses = wait_for_writers(client, history)
    except Exception:
        with evidence.open("x") as output:
            json.dump({"run_id": document["run_id"], "status": "preflight_failed", "published": 0,
                       "enqueued": 0, "readiness_history": history}, output, indent=2)
        raise
    conf = {"bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"], "log_level": 4,
            "security.protocol": "SASL_SSL", "sasl.mechanisms": "PLAIN",
            "sasl.username": os.environ["KAFKA_API_KEY"], "sasl.password": os.environ["KAFKA_API_SECRET"]}
    sr = SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"], "basic.auth.user.info":
                               os.environ["SCHEMA_REGISTRY_API_KEY"] + ":" + os.environ["SCHEMA_REGISTRY_API_SECRET"]})
    serializer = {part: AvroSerializer(sr, (ROOT / f"schemas/{SOURCE}-{part}.avsc").read_text(),
                                      conf={"auto.register.schemas": False, "use.latest.version": False})
                  for part in ("key", "value")}
    deserialize = AvroDeserializer(sr)
    schema_ids = {subject: sr.get_latest_version(subject).schema_id for topic in (SOURCE, *OUTPUTS)
                  for subject in (topic + "-key", topic + "-value")}
    consumer = Consumer(conf | {"client.id": "telemetry-phase2-output-reader", "group.id": document["run_id"],
                                "enable.auto.commit": False, "auto.offset.reset": "latest", "isolation.level": "read_committed"})
    producer = Producer(conf | {"client.id": "telemetry-phase2-fixture-producer", "acks": "all", "enable.idempotence": True})
    report = {"run_id": document["run_id"], "status": "failed", "started_at": int(time.time() * 1000),
              "source": SOURCE, "outputs": OUTPUTS, "schema_ids": schema_ids, "statement_statuses": statuses,
              "publication_budget": document["publication_count"], "enqueued": 0, "published": 0, "coverage": document["coverage"],
              "not_covered": document["not_covered"], "input_sha256": hashlib.sha256(json.dumps(document, sort_keys=True).encode()).hexdigest()}
    actual = {topic: {} for topic in OUTPUTS}
    expected_rows = evaluate(document["records"])
    expected = {topic: {fingerprint(row): normalize(row) for row in values}
                for topic, values in zip(OUTPUTS, expected_rows)}
    expected_final = {(row["rule_id"], row["dimensions"]["device_id"]): fingerprint(row) for row in expected_rows[0]}
    actual_final = {}
    decoded_output = {topic: [] for topic in OUTPUTS}
    devices = {key["device_id"] for key, value in document["records"]}
    errors = []
    try:
        metadata = consumer.list_topics(timeout=30)
        if len(metadata.topics[SOURCE].partitions) != document["partitions"]:
            raise ValueError("fixture partition count differs from approved source")
        offsets = []
        for topic in OUTPUTS:
            info = metadata.topics[topic]
            if info.error:
                raise RuntimeError("output topic unavailable: " + topic)
            for partition in info.partitions:
                _, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=30)
                offsets.append(TopicPartition(topic, partition, high))
        consumer.assign(offsets)
        report["startup_offsets"] = [{"topic": p.topic, "partition": p.partition, "offset": p.offset} for p in offsets]
        source_context = {part: SerializationContext(SOURCE, MessageField.KEY if part == "key" else MessageField.VALUE)
                          for part in ("key", "value")}

        def delivered(error, message):
            if error:
                errors.append(str(error))
            else:
                report["published"] += 1

        def send(key, value, partition=None):
            if report["enqueued"] >= report["publication_budget"]:
                raise ValueError("approved publication budget exhausted")
            wire_key = serializer["key"](key, source_context["key"])
            wire_value = serializer["value"](value, source_context["value"])
            destination = zlib.crc32(wire_key) % document["partitions"] if partition is None else partition
            producer.produce(SOURCE, partition=destination, key=wire_key, value=wire_value, on_delivery=delivered)
            report["enqueued"] += 1
            producer.poll(0)

        report["readiness_history"] = history
        with marker.open("x") as guard:
            guard.write(document["run_id"] + "\n")
        for key, value in document["records"]:
            send(key, value)
        base = max(value["window_end"] for key, value in document["records"]) + 120_000
        for partition in range(document["partitions"]):
            key, value = scalar_record("cpu", document["run_id"] + "-barrier-" + str(partition), 0, 10.0)
            send(key, value | {"window_start": base, "window_end": base + 60_000}, partition)
        if producer.flush(30) or errors:
            raise RuntimeError("fixture publication failed; do not retry the consumed budget automatically")
        deadline = time.monotonic() + timeout
        matched_at = None
        while time.monotonic() < deadline:
            if matched_at is not None and time.monotonic() - matched_at >= 10:
                report["status"] = "passed"
                break
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError("output consumer error: " + str(message.error().code()))
            if message.value() is None:
                raise AssertionError("unexpected tombstone in controlled test output")
            topic = message.topic()
            value = deserialize(message.value(), SerializationContext(topic, MessageField.VALUE))
            key = deserialize(message.key(), SerializationContext(topic, MessageField.KEY))
            device = value.get("device_id") or value.get("dimensions", {}).get("device_id")
            if device not in devices:
                continue
            clock_field = "updated_at" if topic == "alerts.state" else "evaluated_at" if topic == "alerts.events" else "recorded_at"
            processing_time = normalize(value.get(clock_field))
            if not isinstance(processing_time, int) or not report["started_at"] - 5_000 <= processing_time <= int(time.time() * 1000) + 5_000:
                raise AssertionError("output processing timestamp is missing or outside the controlled run")
            expected_key = ({"metric_name": value["metric_name"], "device_id": device} if topic.endswith("rejections")
                            else {"rule_id": value["rule_id"], "device_id": device})
            if key != expected_key:
                raise AssertionError("output key differs from exact POC contract")
            identity = fingerprint(value)
            if identity in actual[topic]:
                raise AssertionError("duplicate output in the controlled no-failover fixture")
            actual[topic][identity] = normalize(value)
            decoded_output[topic].append({"key": key, "value": normalize(value, drop_clock=False),
                                          "partition": message.partition(), "offset": message.offset()})
            if not set(actual[topic]).issubset(expected[topic]):
                raise AssertionError("unexpected or conflicting decoded output")
            if topic == "alerts.state":
                actual_final[(value["rule_id"], device)] = identity
            complete = actual_final == expected_final and all(set(actual[t]) == set(expected[t]) for t in OUTPUTS[1:])
            if not complete:
                matched_at = None
            elif matched_at is None:
                matched_at = time.monotonic()
        if report["status"] != "passed":
            raise TimeoutError("not all expected schema-valid outputs were observed before the deadline")
    finally:
        consumer.close()
        producer.flush(30)
        report["finished_at"] = int(time.time() * 1000)
        report["reference_version_counts"] = {t: len(expected[t]) for t in OUTPUTS}
        report["expected_final_state_keys"] = len(expected_final)
        report["final_states_match"] = actual_final == expected_final
        report["state_intermediate_versions_may_be_coalesced"] = True
        report["actual_counts"] = {t: len(actual[t]) for t in OUTPUTS}
        report["decoded_output"] = decoded_output
        with evidence.open("x") as output:
            json.dump(report, output, indent=2)
            output.write("\n")
    print(json.dumps({k: report[k] for k in ("run_id", "status", "published", "actual_counts", "not_covered")}, indent=2))


def main():
    parser = argparse.ArgumentParser(description="Prepare locally; publishing requires an explicit newly approved budget.")
    parser.add_argument("--prepare-fixture", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--fixture", type=Path)
    parser.add_argument("--budget", type=int)
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--timeout-seconds", type=int, default=240)
    args = parser.parse_args()
    if args.prepare_fixture:
        if args.execute:
            parser.error("prepare locally first; do not publish in the preparation step")
        document = fixture()
        with args.prepare_fixture.open("x") as output:
            json.dump(document, output, indent=2)
            output.write("\n")
        states, events, rejected = evaluate(document["records"])
        print(json.dumps({"run_id": document["run_id"], "publication_count": document["publication_count"],
                          "reference_version_counts": [len(states), len(events), len(rejected)],
                          "expected_final_state_keys": len({(s["rule_id"], s["dimensions"]["device_id"]) for s in states}),
                          "published": 0}))
        return
    if not args.execute or not args.fixture or not args.evidence:
        parser.error("use --prepare-fixture PATH, or --execute --fixture PATH --budget N --evidence PATH")
    document = json.loads(args.fixture.read_text())
    actual_budget = len(document["records"]) + document["partitions"]
    if (document.get("version") != 1 or document["partitions"] != 12
            or args.budget != document["publication_count"] or args.budget != actual_budget
            or not 0 < args.budget <= 96):
        parser.error("budget must equal the actual and prepared publication count and must not exceed 96")
    if args.evidence.exists():
        parser.error("evidence path already exists; refusing to overwrite prior results")
    marker = args.fixture.with_suffix(".executed")
    if marker.exists():
        raise FileExistsError("fixture execution marker already exists")
    execute(document, args.timeout_seconds, args.evidence, marker)


if __name__ == "__main__":
    main()
