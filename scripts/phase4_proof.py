"""Bounded live proof: runbooks.cdc -> materializer -> runbooks / runbooks.quarantine.

Publishes a synthetic Debezium-envelope fixture (11 records) onto runbooks.cdc —
this stands in for the local Connect/Debezium hop, which cannot run without
Docker. Then runs runbook-materializer and verifies normalized output:
5 upserts + 1 tombstone on `runbooks`, 1 quarantined record.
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
BUDGET = 11
SEED = json.loads((ROOT / "runbook-simulator/seeds/v1-runbooks-seed.json").read_text())


def _row(**over):
    base = {
        "runbook_id": "disk-capacity", "rule_id": "disk-high",
        "title": "Disk capacity trending high",
        "content": "Inspect volume growth and retention before selecting cleanup actions.",
        "recommended_actions": ["Check largest consumers", "Verify retention jobs"],
        "document_links": ["https://example.test/disk-runbook"],
        "device_state_conditions": json.dumps({"all": [
            {"metric_name": "disk_space_used", "unit": "percent", "op": "gte",
             "value": 95, "max_age_ms": 300000}]}),
        "alarm_state_conditions": json.dumps({"all": []}),
        "alarm_history_conditions": json.dumps({"all": []}),
    }
    base.update(over)
    return base


def _envelope(row, op, lsn, tx_id=800, seq_tail=1):
    return {
        "before": None,
        "after": row,
        "source": {"version": "2.7.3", "connector": "postgresql", "name": "runbook-simulator",
                   "ts_ms": int(time.time() * 1000), "snapshot": "true" if op == "r" else "false",
                   "db": "runbook_simulator", "sequence": json.dumps([lsn, seq_tail]),
                   "schema": "runbook_source", "table": "runbooks",
                   "txId": tx_id, "lsn": lsn, "xmin": None},
        "op": op, "ts_ms": int(time.time() * 1000), "transaction": None,
    }


def fixture_records():
    """(key, value) pairs mirroring a real Debezium stream: snapshot, c/u/d,
    passthrough tombstone, malformed op, stale-position replay."""
    records = []
    lsn = 900
    for seed in SEED["source_row_manifest"]:
        row = dict(seed)
        for f in ("device_state_conditions", "alarm_state_conditions", "alarm_history_conditions"):
            row[f] = json.dumps(row[f])
        records.append(({"runbook_id": row["runbook_id"]}, _envelope(row, "r", lsn)))
        lsn += 1
    records.append(({"runbook_id": "disk-capacity"}, _envelope(_row(), "c", lsn)))
    records.append(({"runbook_id": "memory-pressure"}, _envelope(_row(
        runbook_id="memory-pressure", rule_id="memory-high",
        title="Current memory pressure",
        content="Inspect current memory consumers; verify no recent deployment regressed footprint.",
        recommended_actions=["Inspect process memory use"],
        document_links=["https://www.postgresql.org/docs/current/runtime-config-resource.html"],
        device_state_conditions=json.dumps({"all": [
            {"metric_name": "memory", "unit": "percent", "op": "gte", "value": 92, "max_age_ms": 300000}]})),
        "u", lsn + 1)))
    records.append(({"runbook_id": "cpu-recurring"}, _envelope(None, "d", lsn + 2)))
    records.append(({"runbook_id": "cpu-recurring"}, None))  # source tombstone passthrough
    bad = _envelope(_row(runbook_id="rogue"), "x", lsn + 3)
    records.append(({"runbook_id": "rogue"}, bad))
    stale = _envelope(_row(runbook_id="cpu-thermal", rule_id="cpu-high",
                           title="STALE SHOULD NOT WIN"), "c", 100)
    records.append(({"runbook_id": "cpu-thermal"}, stale))
    return records


def main():
    parser = argparse.ArgumentParser(description="Approved 11-record runbooks.cdc live proof.")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    if not args.execute:
        parser.error("--execute requires explicit approval for an 11-record landing publication")
    if args.evidence.exists():
        parser.error("refusing to overwrite existing evidence")

    run_id = "p4rb-" + uuid.uuid4().hex[:12]
    report = {"run_id": run_id, "status": "failed", "budget": BUDGET,
              "note": "landing fixture stands in for Debezium (no Docker); real-CDC hop unproven"}
    materializer = None
    log = []
    try:
        materializer = subprocess.Popen(
            [str(ROOT / "runbook-materializer/.venv/bin/python"), "-m", "runbook_materializer.cli",
             "--group-id", run_id, "--offset-reset", "latest",
             "--max-events", str(BUDGET), "--idle-timeout-seconds", "60"],
            cwd=ROOT / "runbook-materializer",
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            line = materializer.stdout.readline()
            if not line:
                if materializer.poll() is not None:
                    raise RuntimeError("materializer exited before readiness")
                continue
            log.append(line.rstrip())
            if "materializer ready" in line:
                break
        else:
            raise TimeoutError("materializer readiness timed out")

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
        schemas = ROOT / "schemas"
        ser_conf = {"auto.register.schemas": False, "use.latest.version": True}
        key_ser = AvroSerializer(sr, (schemas / "runbooks.cdc-key.avsc").read_text(), conf=ser_conf)
        val_ser = AvroSerializer(sr, (schemas / "runbooks.cdc-value.avsc").read_text(), conf=ser_conf)
        deser = AvroDeserializer(sr)
        producer = Producer(conf | {"client.id": "runbook-test-producer", "acks": "all",
                                    "enable.idempotence": True})
        errors = []
        for key, value in fixture_records():
            producer.produce("runbooks.cdc",
                             key=key_ser(key, SerializationContext("runbooks.cdc", MessageField.KEY)),
                             value=val_ser(value, SerializationContext("runbooks.cdc", MessageField.VALUE))
                             if value is not None else None,
                             on_delivery=lambda e, m: errors.append(str(e)) if e else None)
        report["published"] = BUDGET
        if producer.flush(30) or errors:
            raise RuntimeError("publication failed: " + str(errors))

        stdout, _ = materializer.communicate(timeout=180)
        log.extend(stdout.splitlines())
        report["materializer_log"] = log
        summary = next(line.removeprefix("materializer summary: ") for line in log
                       if line.startswith("materializer summary: "))
        stats = ast.literal_eval(summary)
        report["materializer_stats"] = stats
        expected = {"consumed": 11, "upserted": 7, "tombstoned": 1, "ignored": 2,
                    "quarantined": 1, "errors": 0}
        if materializer.returncode != 0 or stats != expected:
            raise AssertionError(f"materializer stats {stats} != {expected}")

        consumer = Consumer(conf | {"client.id": "runbook-test-output-reader",
                                    "group.id": run_id + "-reader", "enable.auto.commit": False,
                                    "auto.offset.reset": "earliest", "isolation.level": "read_committed"})
        books, quarantine = {}, []
        for topic, bucket in (("runbooks", books), ("runbooks.quarantine", quarantine)):
            meta = consumer.list_topics(timeout=30).topics[topic]
            consumer.assign([TopicPartition(topic, p, 0) for p in meta.partitions])
            end = time.time() + 60
            while time.time() < end and (len(books) < 6 or not quarantine):
                m = consumer.poll(2)
                if m is None or m.error():
                    continue
                k = deser(m.key(), SerializationContext(m.topic(), MessageField.KEY))
                v = deser(m.value(), SerializationContext(m.topic(), MessageField.VALUE)) if m.value() else None
                if m.topic() == "runbooks":
                    books[k["runbook_id"]] = v
                else:
                    quarantine.append({"key": k, "value": v})
        consumer.close()
        report["runbooks"] = {k: {"tombstone": v is None,
                                  "rule_id": (v or {}).get("rule_id"),
                                  "title": (v or {}).get("title")}
                              for k, v in books.items()}
        report["quarantine"] = quarantine
        present = {k for k, v in books.items() if v is not None}
        if present != {"cpu-thermal", "cpu-memory", "memory-pressure",
                       "memory-recurring", "disk-capacity"}:
            raise AssertionError("normalized set mismatch: " + json.dumps(report["runbooks"]))
        if books.get("cpu-recurring") is not None:
            raise AssertionError("deleted runbook did not tombstone")
        if books["cpu-thermal"]["title"] == "STALE SHOULD NOT WIN":
            raise AssertionError("stale replay regressed normalized state")
        if books["memory-pressure"]["title"] != "Current memory pressure":
            raise AssertionError("update not applied")
        if len(quarantine) != 1 or quarantine[0]["value"]["error_type"] != "UNSUPPORTED_OP":
            raise AssertionError("quarantine mismatch: " + json.dumps(quarantine, default=str)[:500])
        report["status"] = "passed"
    except Exception as error:
        report["error"] = type(error).__name__ + ": " + str(error)
        raise
    finally:
        if materializer is not None:
            if materializer.poll() is None:
                materializer.terminate()
            if "materializer_log" not in report:
                try:
                    stdout, _ = materializer.communicate(timeout=15)
                    log.extend(stdout.splitlines())
                except Exception:
                    pass
                report["materializer_log"] = log
        with args.evidence.open("x") as output:
            json.dump(report, output, indent=2, default=str)
            output.write("\n")
    print(json.dumps({k: report[k] for k in ("run_id", "status", "published")}, indent=2))


if __name__ == "__main__":
    main()
