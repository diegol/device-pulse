import importlib.util
import io
import json
from pathlib import Path

import fastavro
import pytest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("phase2_model", ROOT / "scripts/phase2_model.py")
model = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(model)


def schema(name):
    return json.loads((ROOT / "schemas/phase2" / f"{name}.avsc").read_text())


def roundtrip(name, record):
    definition = schema(name)
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, definition, record, strict=True)
    return fastavro.schemaless_reader(io.BytesIO(buffer.getvalue()), definition)


@pytest.mark.parametrize("metric,threshold", [("cpu", 90), ("memory", 85), ("disk_space_used", 95)])
def test_threshold_sequence(metric, threshold):
    rows = [model.scalar_record(metric, "p2-test", i, value)
            for i, value in enumerate([threshold, threshold + 1, threshold + 2, None, threshold - 1])]
    states, events, rejected = model.evaluate(rows)
    assert [s["state"] for s in states] == ["OK", "ALARM", "ALARM", "OK"]
    assert [(e["from_state"], e["to_state"]) for e in events] == [
        ("INSUFFICIENT_DATA", "OK"), ("OK", "ALARM"), ("ALARM", "OK")]
    assert rejected == []
    for state in states:
        roundtrip("alerts.state-value", state)
    for event in events:
        roundtrip("alerts.events-value", event)
    assert model.evaluate(list(reversed(rows)))[1] == events


@pytest.mark.parametrize("topic", ["alerts.state", "alerts.events"])
def test_two_field_alarm_keys(topic):
    record = {"rule_id": "t-1-cpu-avg-greater-90-1-min", "device_id": "p2-test"}
    assert [f["name"] for f in schema(topic + "-key")["fields"]] == list(record)
    assert roundtrip(topic + "-key", record) == record
    with pytest.raises((ValueError, TypeError)):
        roundtrip(topic + "-key", record | {"device_id": None})


def test_scalar_schema_and_key_roundtrip():
    row = model.scalar_record("disk_space_used", "p2-test", 0, 97.0)
    key, value = row
    assert roundtrip("metrics.aggregated.scalar-key", key) == key
    decoded = roundtrip("metrics.aggregated.scalar-value", value)
    for name in value.keys() - {"window_start", "window_end"}:
        assert decoded[name] == value[name]
    assert int(decoded["window_end"].timestamp() * 1000) - int(decoded["window_start"].timestamp() * 1000) == 60_000
    assert value["source_metric_name"] == "disk_space_used"
    assert not {"avg", "min", "max", "sum", "percentiles"}.intersection(value)


def test_duplicates_conflicts_and_device_isolation():
    a = model.scalar_record("cpu", "one", 0, 95.0)
    b = model.scalar_record("cpu", "two", 0, 20.0)
    states, events, rejected = model.evaluate([a, a, b])
    assert len(states) == len(events) == 2 and rejected == []
    conflict = (a[0], a[1] | {"value": 99.0})
    states, events, rejected = model.evaluate([a, conflict, b])
    assert len(states) == len(events) == 1
    assert rejected[0]["reason_code"] == "CONFLICTING_WINDOW"
    roundtrip("alerts.evaluation-rejections-value", rejected[0])


@pytest.mark.parametrize("change", [
    {"unit": "bytes"}, {"period_seconds": 30}, {"value": float("nan")},
    {"value": float("inf")}, {"value": -1.0}, {"value": 101.0},
    {"source_metric_name": "disk_space"}, {"statistic": "max"},
    {"dimensions": {"app": "another"}}, {"window_end": 60_001},
])
def test_invalid_input_rejected(change):
    key, value = model.scalar_record("cpu", "one", 0, 95.0)
    states, events, rejected = model.evaluate([(key, value | change)])
    assert states == events == []
    assert rejected[0]["reason_code"] == "INVALID_INPUT"


@pytest.mark.parametrize("device", ["", "pipe|device", None])
def test_unsafe_device_identity_rejected(device):
    key, value = model.scalar_record("cpu", "one", 0, 95.0)
    key["device_id"] = device
    value["dimensions"]["device_id"] = device
    assert model.evaluate([(key, value)])[2][0]["reason_code"] == "INVALID_INPUT"


@pytest.mark.parametrize("count", [0, -1])
def test_nonpositive_count_and_null_are_ignored(count):
    a = model.scalar_record("cpu", "one", 0, 95.0)
    k, v = model.scalar_record("cpu", "one", 1, 10.0)
    states, events, rejected = model.evaluate([a, (k, v | {"sample_count": count})])
    assert len(states) == len(events) == 1 and states[0]["state"] == "ALARM"
    assert rejected == []


def test_managed_state_resume_differs_from_cold_replay():
    rows = [model.scalar_record("cpu", "one", i, v) for i, v in enumerate([95, 96, 80])]
    before, events, _ = model.evaluate(rows[:1])
    remembered = {(before[0]["rule_id"], "one"): "ALARM"}
    after, resumed, _ = model.evaluate(rows[1:], previous=remembered)
    assert [e["to_state"] for e in resumed] == ["OK"]
    assert events + resumed == model.evaluate(rows)[1]
    assert model.evaluate(rows[1:])[1][0]["from_state"] == "INSUFFICIENT_DATA"
    assert after[-1]["state"] == "OK"


def test_sql_rules_and_explicit_insert_columns_match_contracts():
    evaluation = (ROOT / "sql/phase2/alert-evaluations.sql").read_text()
    input_sql = (ROOT / "sql/phase2/input-windows.sql").read_text()
    for metric, threshold in model.THRESHOLDS.items():
        assert f"t-1-{metric}-avg-greater-{threshold}-1-min" in input_sql
    assert "JOIN" not in evaluation and "VALUES" not in evaluation
    for topic, filename in [("alerts.state", "alerts-state.sql"), ("alerts.events", "alerts-events.sql")]:
        sql = (ROOT / "sql/phase2" / filename).read_text()
        columns = [c.strip().strip("`") for c in sql.split("(", 1)[1].split(")", 1)[0].split(",")]
        expected = {"key_" + f["name"] for f in schema(topic + "-key")["fields"]}
        expected.update(f["name"] for f in schema(topic + "-value")["fields"])
        assert set(columns) == expected and len(columns) == len(expected)
        assert "SELECT *" not in sql and "INSERT INTO" in sql
    assert "LAG(alarm_state" in evaluation
    assert "ROWS BETWEEN" not in evaluation and "RANGE BETWEEN" not in evaluation
    assert "CAST(ARRAY[]" not in evaluation
    assert "PROCTIME()" not in evaluation


def test_window_validation_and_dedupe_precede_alarm_evaluation():
    sql = (ROOT / "sql/phase2/input-windows.sql").read_text()
    assert "TUMBLE(TABLE candidates, DESCRIPTOR(event_time), INTERVAL '1' SECOND)" in sql
    assert "COUNT(DISTINCT" in sql and "MIN(input_valid)" in sql
    assert "window_time AS event_time" in sql
    assert "metrics.aggregated.scalar" in sql
    assert "'pos-service'" in sql
    assert "COALESCE" in sql


def test_merged_rejection_key_precedes_value_fields_in_wire_order():
    key_names = [f["name"] for f in schema("alerts.evaluation-rejections-key")["fields"]]
    value_names = [f["name"] for f in schema("alerts.evaluation-rejections-value")["fields"]]
    assert value_names[:len(key_names)] == key_names
    sql = (ROOT / "sql/phase2/alerts-rejections.sql").read_text()
    assert "key_metric_name" not in sql and "key_device_id" not in sql
    assert "'value.fields-include' = 'all'" in (ROOT / "sql/phase2/rejections-format-v2.sql").read_text()


def test_phase1_sql_is_not_replaced():
    sql = (ROOT / "sql/phase1/aggregate-device-app-1m.sql").read_text()
    assert "INSERT INTO `metrics.aggregated`" in sql
    assert "metrics.aggregated.scalar" not in sql
