import argparse
import json
import time
import uuid
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def inventory(partitions=12):
    namespace = "p1late-" + uuid.uuid4().hex[:10]
    devices = {}
    index = 0
    while len(devices) < partitions:
        device_id = f"{namespace}-{index}"
        partition = zlib.crc32(device_id.encode()) % partitions
        devices.setdefault(partition, dict(tenant_id="phase1-late-proof", device_id=device_id,
                                          site_id="poc-site", device_type="opt", site_tag="outdoor"))
        index += 1
    return {"version": 1, "run_id": namespace, "partitions": partitions,
            "devices": [devices[p] for p in range(partitions)]}


class Probe:
    def __init__(self, document, group, budget):
        from confluent_kafka import Consumer, Producer, TopicPartition
        from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
        from confluent_kafka.serialization import MessageField, SerializationContext
        from ingest_validator.stream import _client_conf, _sr_client
        self.tp = TopicPartition
        self.context = SerializationContext
        self.field = MessageField
        self.document, self.group, self.budget = document, group, budget
        self.namespace = document["run_id"]
        self.sent, self.late, self.outputs, self.inputs = {}, {}, {}, {}
        self.delivery_errors, self.offsets, self.duplicates = [], {}, []
        self.stage = "setup"
        self.slow_open = False
        self.last_heartbeat = time.monotonic()
        sr = _sr_client()
        self.encode = AvroSerializer(sr, (ROOT / "telemetry-load-simulator/schemas/telemetry_metric.avsc").read_text(),
                                     conf={"auto.register.schemas": False, "use.latest.version": True})
        self.decode = AvroDeserializer(sr)
        self.producer = Producer(_client_conf() | {"client.id": "telemetry-late-proof-producer",
                                                  "acks": "all", "enable.idempotence": True})
        self.consumer = Consumer(_client_conf() | {"client.id": "telemetry-late-proof-output-reader",
                                                  "group.id": self.namespace + "-outputs", "enable.auto.commit": False})
        self.observer = Consumer(_client_conf() | {"client.id": "telemetry-late-proof-offset-observer",
                                                  "group.id": group, "enable.auto.commit": False})
        assignments = []
        self.topic_partitions = {}
        for topic in ("telemetry.raw", "telemetry.validated", "metrics.aggregated", "telemetry.late"):
            metadata = self.consumer.list_topics(topic, timeout=30).topics[topic]
            if metadata.error:
                raise RuntimeError(str(metadata.error))
            self.topic_partitions[topic] = len(metadata.partitions)
            if topic in ("telemetry.raw", "telemetry.validated") and len(metadata.partitions) != document["partitions"]:
                raise ValueError("fixture partition count differs from live input topic: " + topic)
            if topic == "telemetry.raw":
                continue
            for partition in metadata.partitions:
                tp = TopicPartition(topic, partition)
                tp.offset = self.consumer.get_watermark_offsets(tp, timeout=30)[1]
                assignments.append(tp)
        self.consumer.assign(assignments)

    def send(self, partition, timestamp, value, tag):
        if len(self.sent) >= self.budget:
            raise RuntimeError("approved raw-record budget exhausted")
        device = self.document["devices"][partition]
        event_id = f"{self.namespace}-{tag}-{len(self.sent)}"
        event = device | dict(event_id=event_id, ts_device=timestamp, seq=len(self.sent),
                              labels={"app": "late-proof", "probe": self.namespace},
                              conn={"transport": "phase1-late-proof", "gateway": None},
                              location={"lat": 40.125 + partition * 0.01, "lon": -70.25 - partition * 0.01},
                              metric_name="memory", metric_value=float(value), unit="percent")
        payload = self.encode(event, self.context("telemetry.raw", self.field.VALUE))
        self.sent[event_id] = event
        def delivered(error, message):
            if error:
                self.delivery_errors.append(str(error))
            else:
                self.offsets[message.partition()] = max(self.offsets.get(message.partition(), 0), message.offset() + 1)
        self.producer.produce("telemetry.raw", partition=partition, key=device["device_id"].encode(),
                              value=payload, on_delivery=delivered)
        if self.producer.flush(30) or self.delivery_errors:
            raise RuntimeError("raw delivery failed: " + str(self.delivery_errors))
        return event_id

    def poll(self):
        message = self.consumer.poll(0.5)
        if message is not None:
            if message.error():
                raise RuntimeError(str(message.error()))
            topic = message.topic()
            if topic == "telemetry.late":
                record = json.loads(message.value())
                original = record.get("original_event", {})
                event_id = original.get("event_id", "")
                if event_id in self.sent:
                    if original != self.sent[event_id]:
                        raise AssertionError("late original_event was changed: " + event_id + " " + json.dumps(original))
                    assert message.key().decode() == original["device_id"]
                    if record["reason"] != "WINDOW_CLOSED" or record["lateness_ms"] < 0:
                        raise AssertionError("invalid closed-window late envelope")
                    self.late[event_id] = record
            else:
                record = self.decode(message.value(), self.context(topic, self.field.VALUE))
                if topic == "telemetry.validated":
                    if record.get("event_id") in self.sent:
                        self.inputs[record["event_id"]] = message.partition()
                elif record["dimensions"].get("device_id", "").startswith(self.namespace):
                    key = self.decode(message.key(), self.context(topic, self.field.KEY))
                    assert key["device_id"] == record["dimensions"]["device_id"]
                    window = int(record["window_start"].timestamp() * 1000)
                    identity = (key["device_id"], window)
                    if identity in self.outputs:
                        self.duplicates.append(identity)
                    self.outputs[identity] = record
        if self.slow_open and time.monotonic() - self.last_heartbeat >= 5:
            self.last_heartbeat = time.monotonic()
            self.send(0, self.initial_time, 50, "slow-heartbeat")

    def until(self, predicate, timeout=45):
        deadline = time.monotonic() + timeout
        while not predicate():
            if time.monotonic() > deadline:
                raise TimeoutError("probe timed out during " + self.stage)
            self.poll()

    def committed(self):
        positions = self.observer.committed([self.tp("telemetry.raw", p) for p in self.offsets], timeout=10)
        return all(p.offset >= self.offsets[p.partition] for p in positions)

    def run(self):
        count = self.document["partitions"]
        self.stage = "align seed timestamps inside a minute"
        self.until(lambda: time.time() % 60 >= 35, timeout=40)
        self.initial_time = time.time_ns() // 1_000_000
        self.start = self.initial_time // 60_000 * 60_000
        self.end = self.start + 60_000
        self.slow_open = True
        self.stage = "seed all source partitions"
        seed = [self.send(p, self.initial_time, 50, "seed") for p in range(count)]
        self.until(lambda: all(e in self.inputs for e in seed))
        assert all(self.inputs[event] == p for p, event in enumerate(seed)), "validated key partitioning differs from fixture CRC32 mapping"
        self.stage = "hold one partition while advancing the others"
        self.until(lambda: time.time() * 1000 >= self.end + 1000, timeout=65)
        for p in range(1, count):
            self.send(p, self.end + 30_001, 70, "fast-progress")
        markers = [self.send(p, self.start - 120_000 + 1, 10, "barrier-one") for p in range(1, count)]
        self.until(lambda: all(e in self.late for e in markers), timeout=60)
        deadline = time.monotonic() + 2
        self.until(lambda: time.monotonic() >= deadline, timeout=5)
        assert not any(window == self.start for _, window in self.outputs), "window closed despite the active slow partition"
        self.stage = "out-of-order readings for the still-open global window"
        backdated = [self.send(p, self.start + 1000, 60, "open-window") for p in range(1, count)]
        markers += [self.send(p, self.start - 120_000 + 1, 10, "barrier-two") for p in range(1, count)]
        self.until(lambda: all(e in self.late for e in markers), timeout=60)
        wrongly_late = [e for e in backdated if e in self.late]
        if wrongly_late:
            raise AssertionError("source watermark routing rejected readings while the global window was open: " + str(wrongly_late))
        assert not any(window == self.start for _, window in self.outputs), "global window closed before slow partition release"
        self.stage = "let the slow partition idle while keeping fast partitions active"
        self.slow_open = False
        deadline = time.monotonic() + 30
        self.until(lambda: time.monotonic() >= deadline, timeout=35)
        for p in range(1, count):
            self.send(p, self.end + 30_001, 70, "keep-fast-active")
        self.until(lambda: len([1 for _, window in self.outputs if window == self.start]) == count, timeout=90)
        for p, device in enumerate(self.document["devices"]):
            record = self.outputs[(device["device_id"], self.start)]
            expected = [e["metric_value"] for e in self.sent.values()
                        if e["device_id"] == device["device_id"] and self.start <= e["ts_device"] < self.end]
            assert record["sample_count"] == len(expected), (p, record, expected)
            assert abs(record["avg"] - sum(expected) / len(expected)) < 1e-9
            assert record["min"] == min(expected) and record["max"] == max(expected)
        self.stage = "route a returning idle-partition reading after its window result exists"
        closed = self.send(0, self.start + 1000, 90, "idle-return-window-closed")
        self.until(lambda: closed in self.late)
        self.until(self.committed)
        assert set(self.late) == set(markers) | {closed}
        deadline = time.monotonic() + 3
        self.until(lambda: time.monotonic() >= deadline, timeout=6)
        assert not self.duplicates, self.duplicates
        self.stage = "passed for observed topology"

    def report(self, error=None):
        barriers = {self.sent[e]["device_id"]: r["lateness_ms"] +
                    (self.sent[e]["ts_device"] // 60_000 * 60_000 + 59_999)
                    for e, r in self.late.items() if "barrier-one" in e}
        return {"status": "failed" if error else "passed", "stage": self.stage,
                "run": self.namespace, "raw_records": len(self.sent), "budget": self.budget,
                "window_start_ms": getattr(self, "start", None), "window_end_ms": getattr(self, "end", None),
                "topic_partitions": self.topic_partitions, "validated_records_observed": len(self.inputs),
                "late_records": len(self.late), "aggregate_records": len(self.outputs),
                "error": str(error) if error else None, "observed_barrier_watermarks_ms": barriers,
                "not_covered": ["other autoscaled topologies", "restart/replay", "load/cost"],
                "late_event_ids": sorted(self.late)}

    def close(self):
        self.slow_open = False
        self.producer.flush(30)
        self.consumer.close()
        self.observer.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--prepare-registry")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--registry")
    parser.add_argument("--validator-group")
    parser.add_argument("--evidence")
    parser.add_argument("--budget", type=int, default=80)
    args = parser.parse_args()
    if args.prepare_registry:
        if args.execute:
            parser.error("prepare the registry before executing")
        Path(args.prepare_registry).write_text(json.dumps(inventory(), indent=2) + "\n")
        print("Prepared partition-aware trusted POC registry")
        return
    if not args.execute or not args.registry or not args.validator_group or not args.evidence:
        parser.error("execution needs --execute --registry PATH --validator-group ID --evidence PATH")
    if not 1 <= args.budget <= 80:
        parser.error("budget must be between 1 and the approved maximum of 80")
    probe = Probe(json.loads(Path(args.registry).read_text()), args.validator_group, args.budget)
    error = None
    try:
        probe.run()
    except Exception as exc:
        error = exc
    finally:
        probe.close()
        report = probe.report(error)
        Path(args.evidence).write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report))
    if error:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
