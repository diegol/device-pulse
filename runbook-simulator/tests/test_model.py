"""Offline tests for seed/scenario validation and manifest construction."""
import pytest

from runbook_sim.model import (committed_manifest, expected_state_manifest,
                               load_scenario, load_seed)


def seed_row(**over):
    base = {
        "runbook_id": "cpu-thermal", "rule_id": "cpu-high",
        "title": "t", "content": "c",
        "recommended_actions": ["a"], "document_links": ["l"],
        "device_state_conditions": {"all": []},
        "alarm_state_conditions": {"all": []},
        "alarm_history_conditions": {"all": []},
    }
    base.update(over)
    return base


def seed_doc(rows=None):
    return {"seed_version": "v1", "source_row_manifest": rows if rows is not None else [seed_row()]}


def test_valid_seed():
    rows, errors = load_seed(seed_doc())
    assert errors == [] and len(rows) == 1


def test_seed_duplicate_ids_rejected():
    _, errors = load_seed(seed_doc([seed_row(), seed_row()]))
    assert any("duplicate runbook_id" in e for e in errors)


@pytest.mark.parametrize("field", ["runbook_id", "rule_id", "title", "content"])
def test_seed_blank_text_rejected(field):
    _, errors = load_seed(seed_doc([seed_row(**{field: "  "})]))
    assert any(field in e for e in errors)


def test_seed_null_array_element_rejected():
    _, errors = load_seed(seed_doc([seed_row(recommended_actions=["a", None])]))
    assert any("recommended_actions" in e for e in errors)


def test_seed_bad_conditions_rejected():
    _, errors = load_seed(seed_doc([seed_row(device_state_conditions={"any": []})]))
    assert any("device_state_conditions" in e for e in errors)


def test_seed_conditions_json_string_parsed():
    rows, errors = load_seed(seed_doc([seed_row(device_state_conditions='{"all": []}')]))
    assert errors == []


def test_scenario_valid():
    ops, errors = load_scenario({
        "name": "s", "seed": "v1",
        "ops": [
            {"id": "o1", "type": "insert", "runbook_id": "r1", "row": seed_row(runbook_id="r1")},
            {"id": "o2", "type": "update", "runbook_id": "r1", "set": {"title": "new"}},
            {"id": "o3", "type": "delete", "runbook_id": "r1"},
        ]})
    assert errors == [] and len(ops) == 3


def test_scenario_duplicate_op_ids():
    _, errors = load_scenario({"name": "s", "seed": "v1", "ops": [
        {"id": "o1", "type": "delete", "runbook_id": "r"},
        {"id": "o1", "type": "delete", "runbook_id": "r2"}]})
    assert any("unique" in e for e in errors)


def test_scenario_bad_op_type():
    _, errors = load_scenario({"name": "s", "seed": "v1", "ops": [
        {"id": "o1", "type": "truncate", "runbook_id": "r"}]})
    assert any("type" in e for e in errors)


def test_scenario_insert_validates_row():
    _, errors = load_scenario({"name": "s", "seed": "v1", "ops": [
        {"id": "o1", "type": "insert", "runbook_id": "r", "row": {"runbook_id": "r"}}]})
    assert errors


def test_manifests_shape():
    scenario = {"name": "s", "seed": "v1"}
    committed = committed_manifest(scenario, [{"id": "o1", "type": "insert",
                                               "runbook_id": "r", "affected_rows": 1}])
    assert committed["committed_count"] == 1
    state = expected_state_manifest(scenario, [seed_row(device_state_conditions='{"all":[]}')])
    assert state["expected_count"] == 1
    assert state["expected_rows"][0]["device_state_conditions"] == {"all": []}
