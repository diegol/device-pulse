"""Bounded live proof: raw -> validator(--device-state) -> device.state.

Publishes exactly 4 records to telemetry.raw for one registry device:
cpu twice (seq 1 then 2 — latest must win), memory, disk_space_used.
Then reads device.state from earliest and verifies the 3 expected keys.
"""
import argparse
import ast
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BUDGET = 4


def main():
    parser = argparse.ArgumentParser(description="Approved 4-record device.state live proof.")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    if not args.execute:
        parser.error("--execute requires explicit approval for a 4-record raw publication")
    if args.evidence.exists():
        parser.error("refusing to overwrite existing evidence")

    run_id = "p3ds-" + uuid.uuid4().hex[:12]
    report = {"run_id": run_id, "status": "failed", "budget": BUDGET,
              "published": 0, "kafka_publications": 0}
    sys.path.insert(0, str(ROOT / "scripts"))
    validator = None
    log = []
    try:
        validator = subprocess.Popen(
            [sys.executable, "-m", "ingest_validator.cli",
             "--device-registry", str(ROOT / "fixtures/phase1-device-registry.json"),
             "--group-id", run_id, "--offset-reset", "latest",
             "--max-events", str(BUDGET), "--idle-timeout-seconds", "60",
             "--device-state"],
            cwd=ROOT / "telemetry-ingest-validator",
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            line = validator.stdout.readline()
            if not line:
                if validator.poll() is not None:
                    raise RuntimeError("validator exited before readiness")
                continue
            log.append(line.rstrip())
            if "validator ready" in line:
                break
        else:
            raise TimeoutError("validator readiness timed out")

        from confluent_kafka import Consumer, Producer, TopicPartition
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
        from confluent_kafka.serialization import MessageField, SerializationContext

        conf = {"bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"], "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN", "sasl.username": os.environ["KAFKA_API_KEY"],
                "sasl.password": os.environ["KAFKA_API_SECRET"], "log_level": 4,
                "allow.auto.create.topics": False}
        sr = SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"], "basic.auth.user.info":
                                   os.environ["SCHEMA_REGISTRY_API_KEY"] + ":" + os.environ["SCHEMA_REGISTRY_API_SECRET"]})
        serializer = AvroSerializer(sr, (ROOT / "telemetry-load-simulator/schemas/telemetry_metric.avsc").read_text(),
                                    conf={"auto.register.schemas": False, "use.latest.version": True})
        deser = AvroDeserializer(sr)
        producer = Producer(conf | {"client.id": "telemetry-test-producer", "acks": "all",
                                    "enable.idempotence": True})
        errors = []
        base = int(time.time() * 1000)

        def send(seq, metric, value, ts_offset):
            event = dict(event_id=f"{run_id}-{seq}", device_id="dev-00000", tenant_id="t-phase1",
                         device_type="opt", site_id="s-0", site_tag="outdoor",
                         labels={"app": "pos-service"}, conn=None,
                         ts_device=base + ts_offset, seq=seq,
                         metric_name=metric, metric_value=float(value), unit="percent")
            producer.produce("telemetry.raw", key=b"dev-00000",
                             value=serializer(event, SerializationContext("telemetry.raw", MessageField.VALUE)),
                             on_delivery=lambda e, m: errors.append(str(e)) if e else None)
            report["enqueued"] = report.get("enqueued", 0) + 1

        send(1, "cpu", 50.0, 0)
        send(2, "memory", 60.0, 100)
        send(3, "disk_space_used", 70.0, 200)
        send(4, "cpu", 91.5, 300)
        report["kafka_publications"] = report["enqueued"]
        if producer.flush(30) or errors:
            raise RuntimeError("publication failed: " + str(errors))
        report["published"] = 4

        stdout, _ = validator.communicate(timeout=180)
        log.extend(stdout.splitlines())
        report["validator_log"] = log
        summary = next(line.removeprefix("validator summary: ") for line in log
                       if line.startswith("validator summary: "))
        report["validator_stats"] = ast.literal_eval(summary)
        if validator.returncode != 0 or report["validator_stats"] != {
                "consumed": 4, "validated": 4, "late": 0, "dlq": 0, "dropped": 0}:
            raise AssertionError("validator did not validate exactly the 4 records")

        consumer = Consumer(conf | {"client.id": "telemetry-test-output-reader",
                                    "group.id": run_id + "-reader", "enable.auto.commit": False,
                                    "auto.offset.reset": "earliest", "isolation.level": "read_committed"})
        meta = consumer.list_topics(timeout=30).topics["device.state"]
        consumer.assign([TopicPartition("device.state", p, 0) for p in meta.partitions])
        states = {}
        end = time.time() + 60
        while time.time() < end and len(states) < 3:
            m = consumer.poll(2)
            if m is None or m.error():
                continue
            k = deser(m.key(), SerializationContext("device.state", MessageField.KEY))
            v = deser(m.value(), SerializationContext("device.state", MessageField.VALUE)) if m.value() else None
            if k.get("device_id") == "dev-00000":
                states[k["metric_name"]] = {"key": k, "value": v}
        consumer.close()
        report["device_state"] = states
        cpu = states.get("cpu", {}).get("value") or {}
        if len(states) != 3 or cpu.get("metric_value") != 91.5 or cpu.get("seq") != 4:
            raise AssertionError("device.state snapshot mismatch: " + json.dumps(states, default=str)[:800])
        report["status"] = "passed"
    except Exception as error:
        report["error"] = type(error).__name__ + ": " + str(error)
        raise
    finally:
        if validator is not None:
            if validator.poll() is None:
                validator.terminate()
            if "validator_log" not in report:
                try:
                    stdout, _ = validator.communicate(timeout=15)
                    log.extend(stdout.splitlines())
                except Exception:
                    pass
                report["validator_log"] = log
        with args.evidence.open("x") as output:
            json.dump(report, output, indent=2, default=str)
            output.write("\n")
    print(json.dumps({k: report[k] for k in ("run_id", "status", "published")}, indent=2))


if __name__ == "__main__":
    main()
