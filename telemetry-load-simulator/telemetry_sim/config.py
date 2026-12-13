"""Scenario config loading and validation."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path

import yaml


@dataclass
class MetricProfile:
    name: str
    unit: str
    profile: str = "constant"  # constant | gaussian | sine | random_walk | drift
    base: float = 0.0
    noise: float = 0.0
    amplitude: float = 0.0
    period_seconds: float = 3600.0
    drift_per_hour: float = 0.0
    bounds: tuple[float, float] | None = None

    @classmethod
    def from_dict(cls, d: dict) -> MetricProfile:
        bounds = d.get("bounds")
        return cls(
            name=d["name"],
            unit=d.get("unit", "count"),
            profile=d.get("profile", "constant"),
            base=float(d.get("base", 0.0)),
            noise=float(d.get("noise", 0.0)),
            amplitude=float(d.get("amplitude", 0.0)),
            period_seconds=float(d.get("period_seconds", 3600)),
            drift_per_hour=float(d.get("drift_per_hour", 0.0)),
            bounds=tuple(bounds) if bounds else None,
        )


def _parse_duration(v) -> float:
    """Parse '20m', '30s', '1h', 'T+05:00' (mm:ss), or seconds into seconds."""
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip().lstrip("T+")
    if ":" in s:
        parts = [float(p) for p in s.split(":")]
        secs = 0.0
        for p in parts:
            secs = secs * 60 + p
        return secs
    mult = {"s": 1, "m": 60, "h": 3600, "d": 86400}
    for suffix, m in mult.items():
        if s.endswith(suffix):
            return float(s[: -len(suffix)]) * m
    return float(s)


@dataclass
class Anomaly:
    type: str
    selector: dict = field(default_factory=dict)
    metric: str | None = None
    value: float | None = None
    start: float = 0.0          # scenario seconds
    duration: float | None = None
    every: float | None = None
    skip: int = 0
    delay_seconds: float = 0.0
    backlog_samples: int = 0
    rate_per_minute: float = 0.0

    @classmethod
    def from_dict(cls, d: dict) -> Anomaly:
        return cls(
            type=d["type"],
            selector=d.get("selector", {}),
            metric=d.get("metric"),
            value=d.get("value"),
            start=_parse_duration(d.get("start", 0)),
            duration=_parse_duration(d["duration"]) if "duration" in d else None,
            every=_parse_duration(d["every"]) if "every" in d else None,
            skip=int(d.get("skip", 0)),
            delay_seconds=float(d.get("delay_seconds", 0)),
            backlog_samples=int(d.get("backlog_samples", 0)),
            rate_per_minute=float(d.get("rate_per_minute", 0)),
        )


@dataclass
class Scenario:
    seed: int
    clock_mode: str           # realtime | accelerated
    speedup: float
    devices: int
    tenant_id: str
    device_types: list[str]
    site_tags: list[str]
    emit_interval_seconds: float
    metrics: list[MetricProfile]
    anomalies: list[Anomaly]
    duration_seconds: float | None
    scenario_hash: str
    labels: dict[str, str] = field(default_factory=lambda: {"app": "telemetry-agent"})
    start_epoch_ms: int | None = None
    run_namespace: str | None = None


def load_scenario(path: str | Path) -> Scenario:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    fleet = raw.get("fleet", {})
    clock = raw.get("clock", {})
    canonical = json.dumps(raw, sort_keys=True)
    return Scenario(
        seed=int(raw["seed"]),
        clock_mode=clock.get("mode", "realtime"),
        speedup=float(clock.get("speedup", 1)),
        devices=int(fleet.get("devices", 10)),
        tenant_id=fleet.get("tenant_id", "t-demo"),
        device_types=list(fleet.get("device_types", ["generic"])),
        site_tags=list(fleet.get("site_tags", ["default"])),
        emit_interval_seconds=float(fleet.get("emit_interval_seconds", 60)),
        metrics=[MetricProfile.from_dict(m) for m in raw.get("metrics", [])],
        anomalies=[Anomaly.from_dict(a) for a in raw.get("anomalies", [])],
        duration_seconds=_parse_duration(raw["duration"]) if "duration" in raw else None,
        scenario_hash=hashlib.sha256(canonical.encode()).hexdigest()[:12],
        labels=dict(fleet.get("labels", {"app": "telemetry-agent"})),
        start_epoch_ms=int(clock["start_epoch_ms"]) if "start_epoch_ms" in clock else None,
        run_namespace=raw.get("run_namespace"),
    )
