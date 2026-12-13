"""Deterministic runbook applicability language v1 evaluator.

Implements the predicate semantics from the device-diagnosis-agent runbooks
contract: three ANDed groups, TRUE/FALSE/UNKNOWN per predicate, UNKNOWN for
missing/stale/future/unit-mismatched evidence. No OR, no coercion, no prose.
"""

import json
import math

OPS = {
    "gt": lambda a, b: a > b,
    "gte": lambda a, b: a >= b,
    "lt": lambda a, b: a < b,
    "lte": lambda a, b: a <= b,
    "eq": lambda a, b: a == b,
}

TRUE, FALSE, UNKNOWN = "TRUE", "FALSE", "UNKNOWN"


class ConditionError(ValueError):
    pass


def parse_condition(raw, group):
    """Validate {"all": [...]} shape and per-group predicate fields."""
    try:
        obj = json.loads(raw)
    except (TypeError, json.JSONDecodeError) as e:
        raise ConditionError(f"{group}: invalid JSON: {e}")
    if not isinstance(obj, dict) or set(obj) != {"all"} or not isinstance(obj["all"], list):
        raise ConditionError(f"{group}: must be an object with exactly one 'all' array")
    for i, p in enumerate(obj["all"]):
        _validate_predicate(p, group, i)
    return obj["all"]


def _validate_predicate(p, group, i):
    if not isinstance(p, dict):
        raise ConditionError(f"{group}[{i}]: predicate must be an object")
    if group == "device_state_conditions":
        required, allowed = {"metric_name", "unit", "op", "value", "max_age_ms"}, None
        extra = set(p) - required
        if extra:
            raise ConditionError(f"{group}[{i}]: unknown keys {sorted(extra)}")
        if not isinstance(p.get("metric_name"), str) or not p["metric_name"].strip():
            raise ConditionError(f"{group}[{i}]: metric_name must be nonblank")
        if not isinstance(p.get("unit"), str):
            raise ConditionError(f"{group}[{i}]: unit must be a string")
        if p.get("op") not in OPS:
            raise ConditionError(f"{group}[{i}]: op must be one of {sorted(OPS)}")
        if not isinstance(p.get("value"), (int, float)) or isinstance(p.get("value"), bool) or not math.isfinite(p["value"]):
            raise ConditionError(f"{group}[{i}]: value must be a finite number")
        _require_positive_int(p, "max_age_ms", group, i)
    elif group == "alarm_state_conditions":
        required = {"rule_id", "state", "max_age_ms"}
        extra = set(p) - required
        if extra:
            raise ConditionError(f"{group}[{i}]: unknown keys {sorted(extra)}")
        if not isinstance(p.get("rule_id"), str) or not p["rule_id"].strip():
            raise ConditionError(f"{group}[{i}]: rule_id must be nonblank")
        if p.get("state") not in ("OK", "ALARM"):
            raise ConditionError(f"{group}[{i}]: state must be OK or ALARM")
        _require_positive_int(p, "max_age_ms", group, i)
    elif group == "alarm_history_conditions":
        required = {"rule_id", "from_state", "to_state", "lookback_ms", "min_count"}
        extra = set(p) - required
        if extra:
            raise ConditionError(f"{group}[{i}]: unknown keys {sorted(extra)}")
        if not isinstance(p.get("rule_id"), str) or not p["rule_id"].strip():
            raise ConditionError(f"{group}[{i}]: rule_id must be nonblank")
        if p.get("from_state") not in ("OK", "ALARM") or p.get("to_state") not in ("OK", "ALARM"):
            raise ConditionError(f"{group}[{i}]: states must be OK or ALARM")
        if p["from_state"] == p["to_state"]:
            raise ConditionError(f"{group}[{i}]: from_state and to_state must differ")
        _require_positive_int(p, "lookback_ms", group, i)
        _require_positive_int(p, "min_count", group, i)
    else:
        raise ConditionError(f"unknown condition group {group!r}")


def _require_positive_int(p, field, group, i):
    v = p.get(field)
    if not isinstance(v, int) or isinstance(v, bool) or v <= 0:
        raise ConditionError(f"{group}[{i}]: {field} must be a positive integer")


def evaluate_runbook(runbook, evidence):
    """Evaluate all three groups for one runbook against the evidence bundle.

    evidence: {
      "evaluated_at": T (epoch ms),
      "device_state": {metric_name: {"metric_value": float, "unit": str, "ts_device": int}},
      "alarm_states": {rule_id: {"state": str, "updated_at": int}},
      "history": [{"event_id", "rule_id", "from_state", "to_state", "evaluated_at"}],
      "history_complete": bool,
    }

    Returns {"outcome": TRUE|FALSE|UNKNOWN, "unknown_reasons": [...], "predicates": [...]}
    Outcome is TRUE only when every predicate in all three groups is TRUE.
    """
    T = evidence["evaluated_at"]
    results, reasons = [], []

    try:
        device_preds = parse_condition(runbook["device_state_conditions"], "device_state_conditions")
        alarm_preds = parse_condition(runbook["alarm_state_conditions"], "alarm_state_conditions")
        hist_preds = parse_condition(runbook["alarm_history_conditions"], "alarm_history_conditions")
    except ConditionError as e:
        return {"outcome": UNKNOWN, "unknown_reasons": [f"invalid_conditions: {e}"], "predicates": []}

    for p in device_preds:
        results.append(_eval_device(p, evidence, T, reasons))
    for p in alarm_preds:
        results.append(_eval_alarm_state(p, evidence, T, reasons))
    for p in hist_preds:
        results.append(_eval_history(p, evidence, T, reasons))

    if not all(r == TRUE for r in results):
        outcome = UNKNOWN if reasons else FALSE
    else:
        outcome = TRUE
    return {"outcome": outcome, "unknown_reasons": reasons, "predicates": results}


def _eval_device(p, evidence, T, reasons):
    reading = evidence.get("device_state", {}).get(p["metric_name"])
    if reading is None:
        reasons.append(f"missing_reading:{p['metric_name']}")
        return UNKNOWN
    if reading["unit"] != p["unit"]:
        reasons.append(f"unit_mismatch:{p['metric_name']}")
        return UNKNOWN
    ts = reading["ts_device"]
    if ts > T:
        reasons.append(f"future_reading:{p['metric_name']}")
        return UNKNOWN
    if ts < T - p["max_age_ms"]:
        reasons.append(f"stale_reading:{p['metric_name']}")
        return UNKNOWN
    return TRUE if OPS[p["op"]](reading["metric_value"], p["value"]) else FALSE


def _eval_alarm_state(p, evidence, T, reasons):
    snap = evidence.get("alarm_states", {}).get(p["rule_id"])
    if snap is None:
        reasons.append(f"missing_alarm_snapshot:{p['rule_id']}")
        return UNKNOWN
    ts = snap["updated_at"]
    if ts > T:
        reasons.append(f"future_alarm_snapshot:{p['rule_id']}")
        return UNKNOWN
    if ts < T - p["max_age_ms"]:
        reasons.append(f"stale_alarm_snapshot:{p['rule_id']}")
        return UNKNOWN
    return TRUE if snap["state"] == p["state"] else FALSE


def _eval_history(p, evidence, T, reasons):
    if not evidence.get("history_complete", False):
        reasons.append(f"incomplete_history:{p['rule_id']}")
        return UNKNOWN
    lo, hi = T - p["lookback_ms"], T
    seen, count = set(), 0
    for ev in evidence.get("history", []):
        if (ev["rule_id"] == p["rule_id"] and ev["from_state"] == p["from_state"]
                and ev["to_state"] == p["to_state"] and lo < ev["evaluated_at"] <= hi
                and ev["event_id"] not in seen):
            seen.add(ev["event_id"])
            count += 1
    return TRUE if count >= p["min_count"] else FALSE


def flatten_matched(matched_runbooks):
    """Flatten matched runbooks' actions/links: lexicographic runbook_id order,
    then source array order, stable first-occurrence dedup."""
    actions, links = [], []
    for rb in sorted(matched_runbooks, key=lambda r: r["runbook_id"]):
        for a in rb.get("recommended_actions") or []:
            if a not in actions:
                actions.append(a)
        for l in rb.get("document_links") or []:
            if l not in links:
                links.append(l)
    return actions, links
