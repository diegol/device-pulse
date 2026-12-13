"""Validation, dedupe, and routing logic for telemetry.raw events.

Pure functions over decoded envelope dicts — no Kafka imports here so the
rules are unit-testable without a broker.
"""
from __future__ import annotations

import math
import time
from dataclasses import dataclass
from enum import Enum


class Route(Enum):
    VALIDATED = "telemetry.validated"
    LATE = "telemetry.late"
    DLQ = "telemetry.dlq"
    DROP = "drop"  # dedupe hits only — every other verdict routes somewhere


@dataclass
class Verdict:
    route: Route
    error: dict | None = None       # {code, message, stage} for DLQ
    lateness_ms: int | None = None  # for LATE
    reason: str | None = None       # for LATE/DROP


REQUIRED_FIELDS = ("event_id", "device_id", "tenant_id", "ts_device", "seq",
                   "metric_name", "metric_value", "unit")
ENVELOPE_VERSION = 1  # ADR-0001 v1


PHASE1_METRICS = frozenset(("memory", "cpu", "disk_space", "disk_space_used"))


def _reject(code: str, message: str, stage: str = "policy") -> Verdict:
    return Verdict(Route.DLQ, error={"code": code, "message": message, "stage": stage})


def _timestamp_ms(value) -> int:
    if hasattr(value, "timestamp"):
        if value.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware")
        value = value.timestamp() * 1000
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError("timestamp must be finite epoch milliseconds")
    return int(value)


def validate(event: dict, *, now_ms: int | None = None,
             max_future_ms: int = 30_000) -> Verdict | None:
    """Structural validation vs the ADR-0001 envelope. None = valid."""
    if not isinstance(event, dict):
        return _reject("BAD_RECORD", "expected a decoded record", "schema")
    for f in REQUIRED_FIELDS:
        if f not in event or event[f] is None:
            return _reject("MISSING_FIELD", f"required field '{f}' missing or null", "schema")
    if not isinstance(event["metric_name"], str) or not event["metric_name"].strip():
        return _reject("BAD_METRIC", "metric_name must be a nonblank string", "schema")
    phase1 = event["metric_name"] in PHASE1_METRICS
    v = event["metric_value"]
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
        return _reject("VALUE_NOT_FINITE" if phase1 else "BAD_VALUE",
                       "metric_value must be a finite number", "sanity")
    try:
        ts_ms = _timestamp_ms(event["ts_device"])
    except (ValueError, TypeError, OverflowError, OSError):
        return _reject("BAD_TS", "ts_device must be a valid UTC timestamp", "sanity")
    if isinstance(event["seq"], bool) or not isinstance(event["seq"], int):
        return _reject("BAD_SEQ", "seq must be an integer", "sanity")
    if phase1:
        for name in ("device_id", "tenant_id", "device_type", "site_tag"):
            value = event.get(name)
            if not isinstance(value, str) or not value.strip():
                return _reject("KEY_DIMENSION_REQUIRED", f"nonblank {name} required")
        labels = event.get("labels")
        app = labels.get("app") if isinstance(labels, dict) else None
        if not isinstance(app, str) or not app.strip():
            return _reject("APP_REQUIRED", "nonblank labels.app required")
        if event["unit"] != "percent":
            return _reject("UNIT_MISMATCH", "unit must be exactly percent")
        if not 0 <= v <= 100:
            return _reject("VALUE_OUT_OF_RANGE", "percent must be between 0 and 100")
    now = now_ms if now_ms is not None else time.time_ns() // 1_000_000
    if ts_ms > now + max_future_ms:
        return _reject("FUTURE_TIMESTAMP", "ts_device exceeds future-skew limit")
    return None


class DedupeWindow:
    """Bounded event_id set — FIFO eviction (dedupe by event_id, ADR-0001)."""

    def __init__(self, size: int = 100_000):
        self.size = size
        self._seen: dict[str, None] = {}

    def is_dup(self, event_id: str) -> bool:
        key = event_id
        if key in self._seen:
            return True
        if len(self._seen) >= self.size:
            self._seen.pop(next(iter(self._seen)))
        self._seen[key] = None
        return False


def route(event: dict, *, lateness_ms: int = 300_000, dedupe: DedupeWindow,
          now_ms: int | None = None, max_future_ms: int = 30_000) -> Verdict:
    """Full routing decision for one decoded envelope."""
    now = now_ms if now_ms is not None else time.time_ns() // 1_000_000
    bad = validate(event, now_ms=now, max_future_ms=max_future_ms)
    if bad:
        return bad
    if dedupe.is_dup(event["event_id"]):
        return Verdict(Route.DROP, reason="duplicate event_id")
    ts_ms = _timestamp_ms(event["ts_device"])
    late_by = now - ts_ms
    if late_by > lateness_ms:
        return Verdict(Route.LATE, lateness_ms=late_by,
                       reason="ts_device outside lateness window")
    return Verdict(Route.VALIDATED)


def enrich(event: dict) -> dict:
    """Pass through enrichment fields already present on the envelope.

    Device/site/tenant metadata enrichment (spec Responsibility) is a
    passthrough in Phase 0: the envelope produced by gateways/simulator
    already carries device_type/site_id/site_tag/tenant_id. A metadata
    topic join is the Phase 1+ upgrade.
    """
    return event


def dlq_record(raw_value: bytes | None, error: dict, meta: dict) -> dict:
    """Wrap the original payload verbatim — never mutate (ADR-0001)."""
    import base64
    return {
        "original_b64": base64.b64encode(raw_value).decode() if raw_value else None,
        "error": error,
        "meta": meta,
    }


def late_record(event: dict, verdict: Verdict, meta: dict) -> dict:
    return {
        "original": event,
        "reason": verdict.reason,
        "lateness_ms": verdict.lateness_ms,
        "source": "telemetry-ingest-validator",
        "stage": "lateness",
        "meta": meta,
    }
