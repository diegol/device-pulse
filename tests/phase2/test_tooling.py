import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest
from ingest_validator.validator import validate

ROOT = Path(__file__).resolve().parents[2]


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / f"scripts/{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str(ROOT / "scripts"))
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path.pop(0)
    return module


def test_preparation_is_local_and_budget_is_exact(tmp_path):
    target = tmp_path / "fixture.json"
    result = subprocess.run([sys.executable, str(ROOT / "scripts/phase2_acceptance.py"),
                             "--prepare-fixture", str(target)], capture_output=True, text=True, check=True)
    summary = json.loads(result.stdout)
    document = json.loads(target.read_text())
    assert summary["published"] == 0
    assert summary["publication_count"] == document["publication_count"] == 51
    assert summary["reference_version_counts"] == [25, 19, 3]
    assert summary["expected_final_state_keys"] == 7
    assert all(value["window_end"] - value["window_start"] == 60_000 for key, value in document["records"])
    result = subprocess.run([sys.executable, str(ROOT / "scripts/phase2_acceptance.py"),
                             "--execute", "--fixture", str(target), "--budget", "52",
                             "--evidence", str(tmp_path / "evidence.json")], capture_output=True, text=True)
    assert result.returncode == 2 and "budget must equal" in result.stderr
    assert not target.with_suffix(".executed").exists()
    assert not (tmp_path / "evidence.json").exists()


def test_publication_refuses_reusing_an_executed_fixture(tmp_path):
    target = tmp_path / "fixture.json"
    document = load("phase2_acceptance").fixture("p2-test")
    target.write_text(json.dumps(document))
    target.with_suffix(".executed").write_text("previous run consumed this budget\n")
    result = subprocess.run([sys.executable, str(ROOT / "scripts/phase2_acceptance.py"),
                             "--execute", "--fixture", str(target), "--budget", "51",
                             "--evidence", str(tmp_path / "evidence.json")], capture_output=True, text=True)
    assert result.returncode != 0 and "FileExistsError" in result.stderr


def test_processing_clock_is_retained_in_evidence_but_not_identity():
    acceptance = load("phase2_acceptance")
    record = {"updated_at": 1234, "dimensions": {"device_id": "one"}, "state": "OK"}
    assert "updated_at" not in acceptance.normalize(record)
    assert acceptance.normalize(record, drop_clock=False) == record
    assert acceptance.fingerprint(record) == acceptance.fingerprint(record | {"updated_at": 5678})


def test_plan_blocks_replacement_or_existing_topic_changes():
    plan = load("phase2_plan")
    def make(address, actions):
        return {"resource_changes": [{"address": address, "change": {"actions": actions}}]}
    address = 'confluent_kafka_topic.this["metrics.aggregated.scalar"]'
    assert plan.check_changes(make(address, ["create"]), topics=True)[0]["actions"] == ["create"]
    with pytest.raises(ValueError, match="destructive"):
        plan.check_changes(make(address, ["delete", "create"]))
    with pytest.raises(ValueError, match="unexpected"):
        plan.check_changes(make('confluent_kafka_topic.this["telemetry.raw"]', ["update"]), topics=True)


def test_plan_environment_removes_ambient_credentials(monkeypatch):
    monkeypatch.setenv("KAFKA_API_SECRET", "test-placeholder")
    monkeypatch.setenv("SCHEMA_REGISTRY_URL", "https://registry.invalid")
    monkeypatch.setenv("TF_VAR_old", "test-placeholder")
    result = load("phase2_plan").environment({"flink_api_secret": "test-placeholder", "enable_writers": False})
    assert "KAFKA_API_SECRET" not in result and "SCHEMA_REGISTRY_URL" not in result and "TF_VAR_old" not in result
    assert result["TF_VAR_enable_writers"] == "false"
    assert result["TF_VAR_flink_api_secret"] == "test-placeholder"


@pytest.mark.parametrize("changes,code", [({"unit": "bytes"}, "UNIT_MISMATCH"),
                                        ({"metric_value": 101.0}, "VALUE_OUT_OF_RANGE"),
                                        ({"labels": {}}, "APP_REQUIRED")])
def test_canonical_disk_used_metric_has_full_validation(changes, code):
    event = dict(event_id="p2-test", device_id="one", tenant_id="t-1", ts_device=1000, seq=1,
                 metric_name="disk_space_used", metric_value=97.0, unit="percent", device_type="opt",
                 site_tag="outdoor", labels={"app": "pos-service"})
    assert validate(event, now_ms=1000) is None
    assert validate(event | changes, now_ms=1000).error["code"] == code


def test_readiness_waits_for_stable_phases_and_desired_flags(monkeypatch):
    acceptance = load("phase2_acceptance")
    monkeypatch.setattr(acceptance.time, "sleep", lambda seconds: None)
    calls = []

    class Client:
        def request(self, path):
            name = path.split("phase2-")[1].removesuffix("-v1")
            round_number = len(calls) // 4
            calls.append(path)
            scalar = name == "scalar"
            phase = "STOPPING" if scalar and round_number == 0 else "STOPPED" if scalar else "RUNNING"
            return {"status": {"phase": phase}, "spec": {"stopped": scalar}}

    history = []
    assert acceptance.wait_for_writers(Client(), history)["scalar"] == "STOPPED"
    assert len(history) == 3
    assert history[0]["phases"]["scalar"] == "STOPPING"


@pytest.mark.parametrize("phase,error", [("PENDING", TimeoutError), ("FAILED", RuntimeError)])
def test_readiness_fails_closed_without_publication(monkeypatch, phase, error):
    acceptance = load("phase2_acceptance")
    clock = iter((0, 61))
    monkeypatch.setattr(acceptance.time, "monotonic", lambda: next(clock))

    class Client:
        def request(self, path):
            return {"status": {"phase": phase}, "spec": {"stopped": False}}

    history = []
    with pytest.raises(error):
        acceptance.wait_for_writers(Client(), history)
    assert len(history) == 1


def test_raw_inventory_covers_partitions_and_exact_budget():
    import zlib

    raw = load("phase2_raw_acceptance")
    document = raw.inventory()
    assert document["publication_count"] == 45
    assert len(document["devices"]) == 13
    assert {zlib.crc32(device.encode()) % 12 for device in document["progress"]} == set(range(12))
    rows, expected = raw.case_records(document, 60000)
    assert len(rows) + 3 * len(document["progress"]) == 45
    assert len(expected) == 3
    for key, value in expected:
        samples = [reading for metric, device, timestamp, reading in rows if metric == value["source_metric_name"]]
        assert len(samples) == value["sample_count"] == 3
        assert sum(samples) / len(samples) == value["value"]
        assert type(value["value"]) is float


def test_raw_execution_requires_explicit_exact_budget(tmp_path):
    result = subprocess.run([sys.executable, str(ROOT / "scripts/phase2_raw_acceptance.py"), "--execute",
                             "--inventory", str(tmp_path / "missing.json"), "--evidence", str(tmp_path / "out.json"),
                             "--budget", "34"], capture_output=True, text=True)
    assert result.returncode == 2 and "--budget 45" in result.stderr
    assert not (tmp_path / "out.json").exists()
