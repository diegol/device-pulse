import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]


def test_acceptance_registry_is_prepared_without_cloud(tmp_path):
    target = tmp_path / "registry.json"
    subprocess.run([sys.executable, str(ROOT / "archive/phase1/phase1_acceptance.py"),
                    "--prepare-registry", str(target)], check=True)
    document = json.loads(target.read_text())
    assert document["version"] == 1
    assert document["run_id"].startswith("p1-")
    assert document["validator_group_id"] == "telemetry-ingest-validator-lineage-" + document["run_id"]
    assert {d["tenant_id"] for d in document["devices"]} == {"tenant-a", "tenant-b"}
    assert all(d["device_id"] == document["run_id"] for d in document["devices"])


@pytest.mark.parametrize("base_only", [False, True])
def test_plan_uses_explicit_variables_and_removes_ambient_provider_credentials(monkeypatch, base_only):
    spec = importlib.util.spec_from_file_location("phase1_plan", ROOT / "archive/phase1/phase1_plan.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    state = {"values": {"root_module": {"resources": [
        {"address": "data.confluent_organization.main", "values": {"id": "test-org"}},
        {"address": "confluent_environment.this[0]", "values": {"display_name": "test-env"}},
        {"address": "confluent_kafka_cluster.this", "values": {"display_name": "test-cluster"}},
        {"address": "data.confluent_flink_region.this", "values": {"rest_endpoint": "https://flink.invalid"}},
    ]}, "outputs": {key: {"value": value} for key, value in {
        "environment_id": "env-test", "flink_compute_pool_id": "lfcp-test",
        "service_account_id": "sa-test", "schema_registry_cluster_id": "lsrc-test",
    }.items()}}}
    for key, value in {
        "CONFLUENT_ENVIRONMENT_ID": "env-test", "FLINK_COMPUTE_POOL_ID": "lfcp-test",
        "FLINK_API_KEY": "test-placeholder", "FLINK_API_SECRET": "test-placeholder",
        "SCHEMA_REGISTRY_URL": "https://registry.invalid",
        "SCHEMA_REGISTRY_API_KEY": "test-placeholder", "SCHEMA_REGISTRY_API_SECRET": "test-placeholder",
        "KAFKA_API_KEY": "ambient-test-placeholder", "TF_VAR_environment_name": "old-root",
    }.items():
        monkeypatch.setenv(key, value)
    flags = ["--base-writer-only", "--start-aggregation", "--late-proof", "--pause-late-proof"] if base_only else []
    monkeypatch.setattr(sys, "argv", ["phase1_plan", "--enable-statements", "--mappings-reviewed", *flags])
    monkeypatch.setattr(module.subprocess, "check_output", lambda command: json.dumps(state).encode())
    monkeypatch.setattr(module.os, "umask", lambda mask: None)
    calls = []
    monkeypatch.setattr(module.subprocess, "run", lambda command, **kwargs: calls.append((command, kwargs)))
    module.main()
    command, options = calls[0]
    environment = options["env"]
    assert "plan" in command and "apply" not in command
    assert "test-placeholder" not in " ".join(command)
    assert "KAFKA_API_KEY" not in environment and "SCHEMA_REGISTRY_URL" not in environment
    assert "TF_VAR_environment_name" not in environment
    assert environment["TF_VAR_enable_statements"] == "true"
    assert environment["TF_VAR_start_aggregation"] == str(base_only).lower()
    assert ("-target=confluent_flink_statement.aggregate[0]" in command) == base_only
    assert environment["TF_VAR_schema_registry_api_secret"] == "test-placeholder"


@pytest.mark.parametrize("flags", [[], ["--enable-statements", "--start-aggregation", "--mappings-reviewed", "--late-proof"]])
def test_base_writer_only_requires_retained_stopped_proof(flags):
    result = subprocess.run([sys.executable, str(ROOT / "archive/phase1/phase1_plan.py"), "--base-writer-only", *flags],
                            capture_output=True, text=True)
    assert result.returncode == 2
    assert "late proof paused" in result.stderr


def test_late_probe_inventory_matches_all_key_partitions():
    import zlib
    spec = importlib.util.spec_from_file_location("late_probe", ROOT / "archive/phase1/phase1_late_proof.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    document = module.inventory()
    assert document["partitions"] == len(document["devices"]) == 12
    for partition, device in enumerate(document["devices"]):
        assert zlib.crc32(device["device_id"].encode()) % 12 == partition
        assert set(device) == {"tenant_id", "device_id", "site_id", "device_type", "site_tag"}


def test_late_probe_refuses_exceeding_approved_budget():
    result = subprocess.run([sys.executable, str(ROOT / "archive/phase1/phase1_late_proof.py"),
                             "--execute", "--registry", "not-read", "--validator-group", "test",
                             "--evidence", "not-written", "--budget", "81"], capture_output=True, text=True)
    assert result.returncode == 2
    assert "approved maximum of 80" in result.stderr


def test_late_probe_imports_existing_client_helpers(monkeypatch):
    from ingest_validator import stream
    spec = importlib.util.spec_from_file_location("late_probe", ROOT / "archive/phase1/phase1_late_proof.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    def stop_before_clients():
        raise RuntimeError("preflight sentinel")
    monkeypatch.setattr(stream, "_sr_client", stop_before_clients)
    with pytest.raises(RuntimeError, match="preflight sentinel"):
        module.Probe(module.inventory(), "test-group", 80)


def test_late_probe_allows_different_output_partition_counts(monkeypatch):
    from types import SimpleNamespace
    import confluent_kafka
    import confluent_kafka.schema_registry.avro as avro
    from ingest_validator import stream
    spec = importlib.util.spec_from_file_location("late_probe", ROOT / "archive/phase1/phase1_late_proof.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    class Consumer:
        def __init__(self, config):
            self.config = config
            self.assignments = []
        def list_topics(self, topic, timeout):
            count = {"metrics.aggregated": 5, "telemetry.late": 1}.get(topic, 12)
            return SimpleNamespace(topics={topic: SimpleNamespace(partitions=dict.fromkeys(range(count)), error=None)})
        def get_watermark_offsets(self, partition, timeout):
            return 0, 0
        def assign(self, partitions):
            self.assignments = partitions
    monkeypatch.setattr(stream, "_client_conf", lambda: {})
    monkeypatch.setattr(stream, "_sr_client", lambda: object())
    monkeypatch.setattr(confluent_kafka, "Consumer", Consumer)
    monkeypatch.setattr(confluent_kafka, "Producer", lambda config: SimpleNamespace(config=config))
    monkeypatch.setattr(avro, "AvroSerializer", lambda *args, **kwargs: None)
    monkeypatch.setattr(avro, "AvroDeserializer", lambda *args, **kwargs: None)
    probe = module.Probe(module.inventory(), "test-group", 80)
    assert len(probe.consumer.assignments) == 18
    assert probe.topic_partitions["telemetry.late"] == 1
    assert probe.producer.config["client.id"] == "telemetry-late-proof-producer"
    assert probe.consumer.config["client.id"] == "telemetry-late-proof-output-reader"
    assert probe.observer.config["client.id"] == "telemetry-late-proof-offset-observer"


def test_flink_client_preserves_get_post_and_explicit_put(monkeypatch):
    import io
    spec = importlib.util.spec_from_file_location("flink_client_test", ROOT / "scripts/flink_inspect.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    client = object.__new__(module.Flink)
    client.url, client.auth = "https://flink.invalid", "test-placeholder"
    requests = []
    def respond(request, timeout):
        requests.append(request)
        return io.BytesIO(b'{"ok":true}')
    monkeypatch.setattr(module.urllib.request, "urlopen", respond)
    assert client.request("/statements") == {"ok": True}
    client.request("/statements", {"name": "test"})
    client.request("/statements/test", {"spec": {"stopped": True}}, method="PUT")
    assert [r.get_method() for r in requests] == ["GET", "POST", "PUT"]
    assert json.loads(requests[-1].data) == {"spec": {"stopped": True}}


def test_watermark_diagnostic_help_does_not_contact_cloud():
    result = subprocess.run([sys.executable, str(ROOT / "archive/phase1/phase1_watermark_diagnostic.py"), "--help"],
                            capture_output=True, text=True)
    assert result.returncode == 0
    assert "--execute" in result.stdout


def test_watermark_stop_includes_optimistic_version_and_required_statement(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    spec = importlib.util.spec_from_file_location("watermark_diag_test", ROOT / "archive/phase1/phase1_watermark_diagnostic.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    statement = {"metadata": {"resource_version": "123"}, "spec": {
        "statement": "SELECT 1", "compute_pool_id": "lfcp-test", "principal": "sa-test",
        "properties": {}, "execution_mode": "STREAMING", "stopped": False}}
    payload = module.stop_payload(statement)
    assert payload["metadata"] == {"resource_version": "123"}
    assert payload["spec"]["statement"] == "SELECT 1" and payload["spec"]["stopped"]
    assert "execution_mode" not in payload["spec"]


def test_acceptance_producer_and_reader_have_distinct_client_ids(monkeypatch, tmp_path):
    import confluent_kafka
    import confluent_kafka.schema_registry as registry
    import confluent_kafka.schema_registry.avro as avro
    spec = importlib.util.spec_from_file_location("acceptance_ids", ROOT / "archive/phase1/phase1_acceptance.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    fixture = tmp_path / "registry.json"
    fixture.write_text(json.dumps({"run_id": "test-client-ids"}))
    for key in ("BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET", "SCHEMA_REGISTRY_URL",
                "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET"):
        monkeypatch.setenv(key, "test-placeholder")
    configs = []
    def stop_after_configs(config):
        configs.append(config)
        raise RuntimeError("configuration sentinel")
    monkeypatch.setattr(registry, "SchemaRegistryClient", lambda config: object())
    monkeypatch.setattr(avro, "AvroSerializer", lambda *args, **kwargs: None)
    monkeypatch.setattr(avro, "AvroDeserializer", lambda *args, **kwargs: None)
    monkeypatch.setattr(confluent_kafka, "Consumer", lambda config: configs.append(config))
    monkeypatch.setattr(confluent_kafka, "Producer", stop_after_configs)
    monkeypatch.setattr(sys, "argv", ["phase1_acceptance", "--execute", "--registry", str(fixture)])
    with pytest.raises(RuntimeError, match="configuration sentinel"):
        module.main()
    assert [config["client.id"] for config in configs] == ["telemetry-test-output-reader", "telemetry-test-producer"]
