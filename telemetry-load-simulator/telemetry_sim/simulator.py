"""Fleet simulation loop — deterministic seeded run over a scenario clock."""
from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field

from .anomalies import AnomalyEngine
from .config import Scenario
from .profiles import MetricGenerator
from .rng import stream


# Continental US bounding box — seeded per-device location (ADR-0001 location field)
US_LAT = (24.5, 49.3)
US_LON = (-124.7, -66.9)


@dataclass
class Device:
    index: int
    device_id: str
    tenant_id: str
    site_id: str
    site_tag: str
    device_type: str
    labels: dict
    location: dict
    seq: int = 0
    generators: list[MetricGenerator] = field(default_factory=list)
    rng_malformed: object = None


@dataclass
class PendingEvent:
    release_ts: float  # scenario time at which to send
    key: str
    value: dict | bytes
    headers: dict


class Simulator:
    def __init__(self, scenario: Scenario):
        self.sc = scenario
        self.epoch_ms = scenario.start_epoch_ms
        if self.epoch_ms is None:
            self.epoch_ms = time.time_ns() // 1_000_000 if scenario.clock_mode == "realtime" else 0
        self.namespace = scenario.run_namespace or (
            str(uuid.uuid4()) if scenario.clock_mode == "realtime" else scenario.scenario_hash)
        self.devices = self._build_fleet()
        self.anomalies = AnomalyEngine(scenario.anomalies, scenario.seed, self.devices)
        self.pending: list[PendingEvent] = []

    def _build_fleet(self) -> list[Device]:
        sc = self.sc
        devices = []
        for i in range(sc.devices):
            drng = stream(sc.seed, i, "identity")
            lrng = stream(sc.seed, i, "location")
            devices.append(Device(
                index=i,
                device_id=f"dev-{i:05d}",
                tenant_id=sc.tenant_id,
                site_id=f"s-{drng.randrange(0, max(1, sc.devices // 10))}",
                site_tag=sc.site_tags[i % len(sc.site_tags)],
                device_type=sc.device_types[i % len(sc.device_types)],
                labels=dict(sc.labels),
                location={"lat": US_LAT[0] + lrng.random() * (US_LAT[1] - US_LAT[0]),
                          "lon": US_LON[0] + lrng.random() * (US_LON[1] - US_LON[0])},
                generators=[MetricGenerator(m, stream(sc.seed, i, f"metric:{m.name}")) for m in sc.metrics],
                rng_malformed=stream(sc.seed, i, "malformed"),
            ))
        return devices

    def _record(self, dev: Device, g: MetricGenerator, ts: float,
                id_tag: str | None = None) -> dict:
        """One flat single-metric record; advances dev.seq by one (ADR-0001)."""
        overrides = self.anomalies.overrides(dev.index, ts)
        name = g.p.name
        value = overrides[name] if name in overrides else g.next(ts)
        seq = dev.seq
        dev.seq += 1
        return {
            "event_id": str(uuid.UUID(int=stream(self.sc.seed, dev.index, f"ev:{self.namespace}:{g.p.name}:{id_tag or seq}").getrandbits(128))),
            "device_id": dev.device_id,
            "tenant_id": dev.tenant_id,
            "site_id": dev.site_id,
            "site_tag": dev.site_tag,
            "device_type": dev.device_type,
            "ts_device": self.epoch_ms + int(ts * 1000),
            "seq": seq,
            "labels": dev.labels,
            "conn": {"transport": "sim", "gateway": None},
            "location": dict(dev.location),
            "metric_name": name,
            "metric_value": float(value),
            "unit": g.p.unit,
        }

    def tick(self, ts: float, interval: float) -> list[PendingEvent]:
        """Advance one emit interval; returns events ready to send now (scenario ts)."""
        ready = []
        for dev in self.devices:
            if self.anomalies.suppressed(dev.index, ts):
                dev.seq += len(dev.generators)  # silence still consumes seq per metric
                continue
            dev.seq += self.anomalies.seq_skip(dev.index, ts)
            # one Kafka record per configured metric (flat format, ADR-0001)
            for g in dev.generators:
                event = self._record(dev, g, ts)

                # malformed: corrupt a fraction of records into schema-breaking bytes
                if dev.rng_malformed.random() < self.anomalies.malformed_rate(dev.index, ts) * interval / 60.0:
                    value = json.dumps({"corrupt": True, "event_id": event["event_id"]}).encode()
                else:
                    value = event

                release = ts + self.anomalies.delay_seconds(dev.index, ts)
                pe = PendingEvent(release_ts=release, key=dev.device_id, value=value,
                                  headers={"event_id": event["event_id"]})
                (ready if release <= ts else self.pending).append(pe)

            # burst: flush backlog_samples extra records stamped slightly earlier
            for n in range(self.anomalies.burst_backlog(dev.index, ts)):
                g = dev.generators[n % len(dev.generators)]
                backlog = self._record(dev, g, ts - interval * 0.5,
                                       id_tag=f"{dev.seq}:backlog:{n}")
                ready.append(PendingEvent(release_ts=ts, key=dev.device_id, value=backlog,
                                          headers={"event_id": backlog["event_id"]}))

        # release out_of_order events whose delayed time has arrived
        still = []
        for pe in self.pending:
            (ready if pe.release_ts <= ts else still).append(pe)
        self.pending = still
        return ready


def run(sc: Scenario, emit, tick_sleep=time.sleep):
    """Drive the scenario clock; emit(key, value, headers) per ready event."""
    interval = sc.emit_interval_seconds
    speedup = sc.speedup if sc.clock_mode == "accelerated" else 1.0
    real_sleep = interval / speedup
    sim = Simulator(sc)
    print(f"seed={sc.seed} mode={sc.clock_mode} speedup={speedup} "
          f"devices={sc.devices} interval={interval}s scenario={sc.scenario_hash} "
          f"epoch_ms={sim.epoch_ms} run_namespace={sim.namespace}")
    ts, end = 0.0, sc.duration_seconds
    sent = 0
    while end is None or ts < end:
        for pe in sim.tick(ts, interval):
            emit(pe.key, pe.value, pe.headers)
            sent += 1
        if real_sleep:
            tick_sleep(real_sleep)
        ts += interval
    for pe in sim.pending:  # flush anything still delayed
        emit(pe.key, pe.value, pe.headers)
        sent += 1
    print(f"done: {sent} events emitted over scenario T+{ts:.0f}s")
    return sent
