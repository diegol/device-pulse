"""Pure mapping/validation logic: Debezium envelope -> normalized runbook action.

Implements the runbooks-cdc-landing -> runbooks mapping and the
runbooks-quarantine failure policy from the docs-home contracts.
"""
from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from typing import Any, Literal

UPSERT = "upsert"
TOMBSTONE = "tombstone"
IGNORE = "ignore"
QUARANTINE = "quarantine"

LANDING_OPS = {"r", "c", "u", "d"}

# Deterministic applicability language v1 (runbooks contract).
_DEVICE_OPS = {"gt", "gte", "lt", "lte", "eq"}
_ALARM_STATES = {"OK", "ALARM"}


@dataclass
class Action:
    kind: Literal["upsert", "tombstone", "ignore", "quarantine"]
    runbook_id: str | None = None
    value: dict | None = None
    error_type: str | None = None
    error_detail: str | None = None


@dataclass
class _Err:
    error_type: str
    detail: str


def _is_nonblank(value: Any) -> bool:
    return isinstance(value, str) and value.strip() != ""


def _is_pos_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _is_finite_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _check_string_array(row: dict, field_name: str, errors: list[_Err]) -> None:
    arr = row.get(field_name)
    if not isinstance(arr, list):
        errors.append(_Err("INVALID_FIELD", f"{field_name} must be an array of strings"))
        return
    for i, item in enumerate(arr):
        if not isinstance(item, str):
            errors.append(_Err("INVALID_FIELD", f"{field_name}[{i}] is not a string"))


def _condition_predicates(field_name: str, raw: Any) -> tuple[list[dict] | None, list[_Err]]:
    """Parse a JSONB-emitted conditions string into a validated predicate list."""
    if not isinstance(raw, str):
        return None, [_Err("INVALID_CONDITIONS", f"{field_name} is not a JSON string")]
    try:
        obj = json.loads(raw)
    except (ValueError, TypeError) as e:
        return None, [_Err("INVALID_CONDITIONS", f"{field_name} does not parse: {e}")]
    if not isinstance(obj, dict) or set(obj.keys()) != {"all"} or not isinstance(obj["all"], list):
        return None, [_Err("INVALID_CONDITIONS",
                           f"{field_name} must be an object with exactly one 'all' array")]
    errors: list[_Err] = []
    for i, pred in enumerate(obj["all"]):
        if not isinstance(pred, dict):
            errors.append(_Err("INVALID_CONDITIONS", f"{field_name}.all[{i}] is not an object"))
    if errors:
        return None, errors
    return obj["all"], []


def _validate_device_state(preds: list[dict], errors: list[_Err]) -> None:
    allowed = {"metric_name", "unit", "op", "value", "max_age_ms"}
    for i, p in enumerate(preds):
        unknown = set(p) - allowed
        if unknown:
            errors.append(_Err("UNKNOWN_PREDICATE_KEY", f"device_state.all[{i}] unknown keys {sorted(unknown)}"))
            continue
        if not _is_nonblank(p.get("metric_name")) or not isinstance(p.get("unit"), str):
            errors.append(_Err("INVALID_PREDICATE", f"device_state.all[{i}] needs nonblank metric_name and unit"))
        elif p.get("op") not in _DEVICE_OPS or not _is_finite_number(p.get("value")) \
                or not _is_pos_int(p.get("max_age_ms")):
            errors.append(_Err("INVALID_PREDICATE",
                               f"device_state.all[{i}] needs op in {sorted(_DEVICE_OPS)}, finite value, positive max_age_ms"))


def _validate_alarm_state(preds: list[dict], errors: list[_Err]) -> None:
    allowed = {"rule_id", "state", "max_age_ms"}
    for i, p in enumerate(preds):
        unknown = set(p) - allowed
        if unknown:
            errors.append(_Err("UNKNOWN_PREDICATE_KEY", f"alarm_state.all[{i}] unknown keys {sorted(unknown)}"))
            continue
        if not _is_nonblank(p.get("rule_id")) or p.get("state") not in _ALARM_STATES \
                or not _is_pos_int(p.get("max_age_ms")):
            errors.append(_Err("INVALID_PREDICATE",
                               f"alarm_state.all[{i}] needs nonblank rule_id, state OK|ALARM, positive max_age_ms"))


def _validate_alarm_history(preds: list[dict], errors: list[_Err]) -> None:
    allowed = {"rule_id", "from_state", "to_state", "lookback_ms", "min_count"}
    for i, p in enumerate(preds):
        unknown = set(p) - allowed
        if unknown:
            errors.append(_Err("UNKNOWN_PREDICATE_KEY", f"alarm_history.all[{i}] unknown keys {sorted(unknown)}"))
            continue
        if not _is_nonblank(p.get("rule_id")) \
                or p.get("from_state") not in _ALARM_STATES or p.get("to_state") not in _ALARM_STATES \
                or p.get("from_state") == p.get("to_state") \
                or not _is_pos_int(p.get("lookback_ms")) or not _is_pos_int(p.get("min_count")):
            errors.append(_Err("INVALID_PREDICATE",
                               f"alarm_history.all[{i}] needs nonblank rule_id, distinct OK|ALARM states, positive lookback_ms/min_count"))


def validate_conditions(row: dict) -> list[_Err]:
    """Validate all three condition JSON strings against the v1 predicate language."""
    errors: list[_Err] = []
    validators = {
        "device_state_conditions": _validate_device_state,
        "alarm_state_conditions": _validate_alarm_state,
        "alarm_history_conditions": _validate_alarm_history,
    }
    for field_name, check in validators.items():
        preds, errs = _condition_predicates(field_name, row.get(field_name))
        errors.extend(errs)
        if preds is not None:
            check(preds, errors)
    return errors


def validate_row(row: Any) -> list[_Err]:
    errors: list[_Err] = []
    if not isinstance(row, dict):
        return [_Err("MALFORMED_ENVELOPE", "row image is not a record")]
    for name in ("runbook_id", "rule_id", "title", "content"):
        if not _is_nonblank(row.get(name)):
            errors.append(_Err("INVALID_FIELD", f"{name} must be a nonblank string"))
    _check_string_array(row, "recommended_actions", errors)
    _check_string_array(row, "document_links", errors)
    errors.extend(validate_conditions(row))
    return errors


def _position(envelope: dict) -> tuple:
    source = envelope.get("source") or {}
    sequence = source.get("sequence")
    try:
        seq_tail = json.loads(sequence)[-1] if isinstance(sequence, str) else 0
    except (ValueError, TypeError, IndexError):
        seq_tail = 0
    return (int(source.get("lsn") or 0), int(source.get("txId") or 0), int(seq_tail))


@dataclass
class MaterializerState:
    """Per-key source-position tracking for idempotent upserts/deletes.

    In-memory only: positions are not durable across restarts, but normalized
    upserts/tombstones are naturally idempotent — a replayed event re-emits the
    same normalized record. Position tracking prevents a *stale* landing event
    (older lsn than an applied one) from regressing normalized state.
    """
    positions: dict = field(default_factory=dict)

    def is_stale(self, runbook_id: str, position: tuple) -> bool:
        last = self.positions.get(runbook_id)
        return last is not None and position <= last

    def mark(self, runbook_id: str, position: tuple) -> None:
        self.positions[runbook_id] = position


def _normalized(row: dict) -> dict:
    return {
        "rule_id": row["rule_id"],
        "title": row["title"],
        "content": row["content"],
        "recommended_actions": list(row["recommended_actions"]),
        "document_links": list(row["document_links"]),
        # Canonical JSON (keys sorted) so logically equal conditions compare equal.
        "device_state_conditions": json.dumps(json.loads(row["device_state_conditions"]), sort_keys=True, separators=(",", ":")),
        "alarm_state_conditions": json.dumps(json.loads(row["alarm_state_conditions"]), sort_keys=True, separators=(",", ":")),
        "alarm_history_conditions": json.dumps(json.loads(row["alarm_history_conditions"]), sort_keys=True, separators=(",", ":")),
    }


def evaluate(key: Any, envelope: Any, state: MaterializerState) -> Action:
    """Map one landing record to a normalized action per the contracts.

    key: deserialized runbooks.cdc-key dict {"runbook_id": ...} (or anything).
    envelope: deserialized Debezium envelope dict; None = Kafka tombstone passthrough.
    """
    runbook_id = key.get("runbook_id") if isinstance(key, dict) else None
    if envelope is None:
        # Landing tombstone follows an op=d event; the normalized tombstone is
        # emitted on d itself, so the passthrough record is intentionally a no-op.
        if not _is_nonblank(runbook_id):
            return Action(QUARANTINE, error_type="UNPARSEABLE_KEY",
                          error_detail="tombstone record without a parseable runbook_id key")
        return Action(IGNORE, runbook_id=runbook_id)
    if not isinstance(envelope, dict):
        return Action(QUARANTINE, runbook_id=runbook_id, error_type="MALFORMED_ENVELOPE",
                      error_detail="landing value is not a Debezium envelope record")
    if not _is_nonblank(runbook_id):
        return Action(QUARANTINE, error_type="MISSING_RUNBOOK_ID",
                      error_detail="envelope has no usable runbook_id key")

    op = envelope.get("op")
    if op not in LANDING_OPS:
        return Action(QUARANTINE, runbook_id=runbook_id, error_type="UNSUPPORTED_OP",
                      error_detail=f"op {op!r} is not one of {sorted(LANDING_OPS)}")

    position = _position(envelope)
    if state.is_stale(runbook_id, position):
        return Action(IGNORE, runbook_id=runbook_id)

    if op == "d":
        state.mark(runbook_id, position)
        return Action(TOMBSTONE, runbook_id=runbook_id)

    row = envelope.get("after")
    errors = validate_row(row)
    if errors:
        return Action(QUARANTINE, runbook_id=runbook_id, error_type=errors[0].error_type,
                      error_detail="; ".join(e.detail for e in errors))
    if row["runbook_id"] != runbook_id:
        return Action(QUARANTINE, runbook_id=runbook_id, error_type="KEY_MISMATCH",
                      error_detail=f"key runbook_id {runbook_id!r} != row runbook_id {row['runbook_id']!r}")
    state.mark(runbook_id, position)
    return Action(UPSERT, runbook_id=runbook_id, value=_normalized(row))
