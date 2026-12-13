import json
import math
from collections import defaultdict
from datetime import datetime, timezone

THRESHOLDS = {"cpu": 90, "memory": 85, "disk_space_used": 95}
NAMES = {"cpu": "CPU", "memory": "Memory", "disk_space_used": "Disk space used"}
EPOCH = 1_797_069_600_000


def scalar_record(metric, device, minute, value):
    dimensions = dict(tenant_id="t-1", device_id=device, device_type="opt", site_tag="outdoor", app="pos-service")
    name = f"t-1-{metric}-avg-1-min"
    key = dict(metric_name=name, period_seconds=60, **dimensions)
    record = dict(window_start=EPOCH + minute * 60_000, window_end=EPOCH + (minute + 1) * 60_000,
                  period_seconds=60, metric_name=name, source_metric_name=metric, statistic="avg",
                  unit="percent", dimensions=dimensions, value=value, sample_count=12)
    return key, record


def valid_input(key, value, metric):
    dimensions = value["dimensions"]
    device = key["device_id"]
    return (isinstance(device, str) and bool(device.strip()) and "|" not in device
            and isinstance(key["device_type"], str) and bool(key["device_type"].strip())
            and isinstance(key["site_tag"], str) and bool(key["site_tag"].strip())
            and key["metric_name"] == value["metric_name"] == f"t-1-{metric}-avg-1-min"
            and key["period_seconds"] == value["period_seconds"] == 60
            and key["tenant_id"] == "t-1" and key["app"] == "pos-service"
            and dimensions == {k: key[k] for k in ("tenant_id", "device_id", "device_type", "site_tag", "app")}
            and value["source_metric_name"] == metric and value["statistic"] == "avg"
            and value["unit"] == "percent" and type(value["sample_count"]) is int
            and math.isfinite(value["value"]) and 0 <= value["value"] <= 100
            and value["window_start"] % 60_000 == 0
            and value["window_end"] - value["window_start"] == 60_000)


def timestamp_text(value):
    return datetime.fromtimestamp(value / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def evaluate(records, previous=None):
    remembered = dict(previous or {})
    groups = defaultdict(list)
    for key, value in records:
        metric = next((m for m in THRESHOLDS if value["metric_name"] == f"t-1-{m}-avg-1-min"), None)
        if metric is None or value["value"] is None or value["sample_count"] <= 0:
            continue
        groups[(value["window_end"], value["window_start"], metric, key["device_id"])].append((key, value))
    states, events, rejected = [], [], []
    for (end, start, metric, device), rows in sorted(groups.items(), key=lambda item: (item[0][0], str(item[0][2:]))):
        rule = f"t-1-{metric}-avg-greater-{THRESHOLDS[metric]}-1-min"
        signatures = {json.dumps((key, value), sort_keys=True) for key, value in rows}
        reason = ("INVALID_INPUT" if not all(valid_input(k, v, metric) for k, v in rows)
                  else "CONFLICTING_WINDOW" if len(signatures) != 1 else None)
        if reason:
            rejected.append(dict(rule_id=rule, device_id=device, metric_name=rows[0][1]["metric_name"],
                                 evaluation_start=start, evaluation_end=end, reason_code=reason,
                                 record_count=len(rows), recorded_at=end))
            continue
        key, value = rows[0]
        state = "ALARM" if value["value"] > THRESHOLDS[metric] else "OK"
        shared = dict(rule_id=rule, description=f"{NAMES[metric]} 60-second average above {THRESHOLDS[metric]} percent; clears at or below {THRESHOLDS[metric]}.",
                      evaluation_start=start, evaluation_end=end, metric_name=value["metric_name"],
                      period_seconds=60, dimensions=value["dimensions"], statistic="avg",
                      observed_value=float(value["value"]), sample_count=value["sample_count"], comparison=">",
                      threshold=float(THRESHOLDS[metric]), clear_threshold=None, evaluation_periods=1,
                      missing_data="ignore", severity="warning")
        states.append(shared | dict(state=state, updated_at=end))
        identity = rule, device
        before = remembered.get(identity, "INSUFFICIENT_DATA")
        if before != state:
            event_id = "|".join(["alert-transition-v2", rule, device, timestamp_text(start), timestamp_text(end), before, state])
            events.append(shared | dict(event_id=event_id, tenant_id="t-1", from_state=before, to_state=state,
                                        reason_code="THRESHOLD_BREACHED" if state == "ALARM" else "THRESHOLD_CLEARED",
                                        evaluated_at=end, notify=[]))
        remembered[identity] = state
    return states, events, rejected
