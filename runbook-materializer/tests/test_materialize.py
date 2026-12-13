"""Offline tests for the landing -> normalized mapping and quarantine policy."""
import json

import pytest

from runbook_materializer.materialize import (
    IGNORE, QUARANTINE, TOMBSTONE, UPSERT, MaterializerState, evaluate,
)


def row(**over):
    base = {
        "runbook_id": "cpu-thermal",
        "rule_id": "cpu-high",
        "title": "High CPU with thermal evidence",
        "content": "Inspect cooling.",
        "recommended_actions": ["Check cooling"],
        "document_links": ["https://example.test/doc"],
        "device_state_conditions": json.dumps({"all": [
            {"metric_name": "ambient_temp", "unit": "celsius", "op": "gt",
             "value": 40, "max_age_ms": 300000}]}),
        "alarm_state_conditions": json.dumps({"all": []}),
        "alarm_history_conditions": json.dumps({"all": []}),
    }
    base.update(over)
    return base


def envelope(op="c", after_marker="row", before=None, lsn=100, tx_id=700, seq_tail=1,
             runbook_id=None):
    after = row() if after_marker == "row" else after_marker
    if isinstance(after, dict) and runbook_id:
        after = dict(after, runbook_id=runbook_id)
    return {
        "before": before,
        "after": after,
        "source": {"version": "2.7", "connector": "postgresql", "name": "runbook-simulator",
                   "ts_ms": 1, "snapshot": "false", "db": "runbook_simulator",
                   "sequence": json.dumps([lsn, seq_tail]), "schema": "runbook_source",
                   "table": "runbooks", "txId": tx_id, "lsn": lsn, "xmin": None},
        "op": op, "ts_ms": 1, "transaction": None,
    }


def key(runbook_id="cpu-thermal"):
    return {"runbook_id": runbook_id}


def fresh():
    return MaterializerState()


def test_create_maps_to_normalized_upsert():
    a = evaluate(key(), envelope(op="c"), fresh())
    assert a.kind == UPSERT
    assert a.runbook_id == "cpu-thermal"
    assert a.value["rule_id"] == "cpu-high"
    assert a.value["recommended_actions"] == ["Check cooling"]
    assert json.loads(a.value["device_state_conditions"])["all"][0]["metric_name"] == "ambient_temp"


def test_snapshot_read_upserts():
    a = evaluate(key(), envelope(op="r"), fresh())
    assert a.kind == UPSERT


def test_update_upserts_new_version():
    state = fresh()
    evaluate(key(), envelope(op="c", lsn=100), state)
    a = evaluate(key(), envelope(op="u", lsn=110), state)
    assert a.kind == UPSERT


def test_delete_emits_tombstone_and_landing_tombstone_ignored():
    state = fresh()
    evaluate(key(), envelope(op="c", lsn=100), state)
    d = evaluate(key(), envelope(op="d", after_marker=None, lsn=120), state)
    assert d.kind == TOMBSTONE and d.runbook_id == "cpu-thermal"
    passthrough = evaluate(key(), None, state)
    assert passthrough.kind == IGNORE


def test_delete_preserves_siblings():
    state = fresh()
    evaluate(key("cpu-thermal"), envelope(lsn=100), state)
    evaluate(key("cpu-memory"), envelope(lsn=100, runbook_id="cpu-memory"), state)
    d = evaluate(key("cpu-thermal"), envelope(op="d", after_marker=None, lsn=120), state)
    assert d.kind == TOMBSTONE and d.runbook_id == "cpu-thermal"
    # sibling key untouched
    a = evaluate(key("cpu-memory"), envelope(op="u", lsn=130, runbook_id="cpu-memory"), state)
    assert a.kind == UPSERT and a.runbook_id == "cpu-memory"


def test_stale_position_ignored():
    state = fresh()
    evaluate(key(), envelope(op="u", lsn=200), state)
    a = evaluate(key(), envelope(op="c", lsn=100), state)
    assert a.kind == IGNORE


def test_exact_duplicate_ignored():
    state = fresh()
    evaluate(key(), envelope(op="c", lsn=100), state)
    a = evaluate(key(), envelope(op="c", lsn=100), state)
    assert a.kind == IGNORE


def test_unknown_op_quarantined():
    a = evaluate(key(), envelope(op="x"), fresh())
    assert a.kind == QUARANTINE and a.error_type == "UNSUPPORTED_OP"


def test_missing_key_quarantined():
    a = evaluate(None, envelope(), fresh())
    assert a.kind == QUARANTINE and a.error_type == "MISSING_RUNBOOK_ID"


def test_unparseable_tombstone_key_quarantined():
    a = evaluate({"other": 1}, None, fresh())
    assert a.kind == QUARANTINE and a.error_type == "UNPARSEABLE_KEY"


def test_blank_runbook_id_row_quarantined():
    env = envelope()
    env["after"]["runbook_id"] = "  "
    a = evaluate(key(), env, fresh())
    assert a.kind == QUARANTINE and a.error_type == "INVALID_FIELD"


def test_key_row_mismatch_quarantined():
    a = evaluate(key("other-id"), envelope(), fresh())
    assert a.kind == QUARANTINE and a.error_type == "KEY_MISMATCH"


def test_invalid_condition_json_quarantined():
    env = envelope()
    env["after"]["device_state_conditions"] = "{not json"
    a = evaluate(key(), env, fresh())
    assert a.kind == QUARANTINE and a.error_type == "INVALID_CONDITIONS"


def test_conditions_not_all_object_quarantined():
    env = envelope()
    env["after"]["alarm_state_conditions"] = json.dumps({"any": []})
    a = evaluate(key(), env, fresh())
    assert a.kind == QUARANTINE and a.error_type == "INVALID_CONDITIONS"


@pytest.mark.parametrize("pred", [
    {"metric_name": "m", "unit": "u", "op": "between", "value": 1, "max_age_ms": 5},
    {"metric_name": "m", "unit": "u", "op": "gt", "value": "high", "max_age_ms": 5},
    {"metric_name": "m", "unit": "u", "op": "gt", "value": 1, "max_age_ms": 0},
    {"metric_name": " ", "unit": "u", "op": "gt", "value": 1, "max_age_ms": 5},
])
def test_bad_device_predicates_quarantined(pred):
    env = envelope()
    env["after"]["device_state_conditions"] = json.dumps({"all": [pred]})
    a = evaluate(key(), env, fresh())
    assert a.kind == QUARANTINE


def test_unknown_predicate_key_quarantined():
    env = envelope()
    env["after"]["device_state_conditions"] = json.dumps({"all": [
        {"metric_name": "m", "unit": "u", "op": "gt", "value": 1, "max_age_ms": 5, "hack": True}]})
    a = evaluate(key(), env, fresh())
    assert a.kind == QUARANTINE and a.error_type == "UNKNOWN_PREDICATE_KEY"


@pytest.mark.parametrize("cond", ["alarm_state_conditions", "alarm_history_conditions"])
def test_bad_alarm_predicates_quarantined(cond):
    env = envelope()
    bad = {"rule_id": "r", "state": "DEGRADED", "max_age_ms": 5} if cond == "alarm_state_conditions" \
        else {"rule_id": "r", "from_state": "OK", "to_state": "OK", "lookback_ms": 5, "min_count": 1}
    env["after"][cond] = json.dumps({"all": [bad]})
    a = evaluate(key(), env, fresh())
    assert a.kind == QUARANTINE and a.error_type == "INVALID_PREDICATE"


def test_non_string_array_element_quarantined():
    env = envelope()
    env["after"]["recommended_actions"] = ["ok", 3]
    a = evaluate(key(), env, fresh())
    assert a.kind == QUARANTINE and a.error_type == "INVALID_FIELD"


def test_empty_conditions_wildcard_accepted():
    env = envelope()
    for f in ("device_state_conditions", "alarm_state_conditions", "alarm_history_conditions"):
        env["after"][f] = json.dumps({"all": []})
    a = evaluate(key(), env, fresh())
    assert a.kind == UPSERT
    assert a.value["device_state_conditions"] == '{"all":[]}'
