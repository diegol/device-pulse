import json
from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError

from ingest_validator import stream
from ingest_validator.registry import DeviceRegistry


@pytest.mark.parametrize("delivery_error", [False, True])
@pytest.mark.parametrize("known", [True, False])
@pytest.mark.parametrize("offset_reset", ["earliest", "latest"])
@pytest.mark.parametrize("initial_eof", [True, False])
def test_offsets_commit_only_after_delivery(monkeypatch, tmp_path, capsys, delivery_error, known, offset_reset, initial_eof):
    operations = []
    outputs = []
    registry = DeviceRegistry([dict(tenant_id="t-1", device_id="dev-1" if known else "other",
                                    site_id="s-0", device_type="opt", site_tag="outdoor")])
    event = dict(event_id="delivery-test", device_id="dev-1", tenant_id="t-1", seq=0,
                 device_type="opt", site_tag="outdoor", labels={"app": "pos-service"},
                 ts_device=1_800_000_000_000, metric_name="memory", metric_value=60.0,
                 unit="percent")
    message = SimpleNamespace(error=lambda: None, topic=lambda: "telemetry.raw",
                              partition=lambda: 0, offset=lambda: 10,
                              key=lambda: b"dev-1", value=lambda: b"raw")

    class Consumer:
        def __init__(self, config):
            assert config["client.id"] == "telemetry-validator-consumer"
            assert config["auto.offset.reset"] == offset_reset
            assert config["enable.partition.eof"] is True
            self.polls = 0

        def subscribe(self, topics):
            pass

        def poll(self, timeout):
            self.polls += 1
            if initial_eof and self.polls == 1:
                return SimpleNamespace(error=lambda: KafkaError(KafkaError._PARTITION_EOF),
                                       partition=lambda: 0)
            return message

        def assignment(self):
            return [SimpleNamespace(offset=-1001 if initial_eof else 0, partition=0)]

        def position(self, assignment):
            return assignment

        def commit(self, message, asynchronous):
            assert asynchronous is False
            operations.append("commit")

        def close(self):
            operations.append("close")

    class Producer:
        def __init__(self, config):
            assert config["client.id"] == "telemetry-validator-producer"
            self.callback = None

        def produce(self, topic, *, key, value, on_delivery):
            operations.append("produce")
            outputs.append((topic, value))
            self.callback = on_delivery

        def flush(self, timeout):
            if self.callback:
                operations.append("delivery")
                self.callback("failed" if delivery_error else None, None)
                self.callback = None
            return 0

    monkeypatch.setattr(stream, "Consumer", Consumer)
    monkeypatch.setattr(stream, "Producer", Producer)
    monkeypatch.setattr(stream, "_client_conf", lambda: {})
    monkeypatch.setattr(stream, "_sr_client", lambda: None)
    monkeypatch.setattr(stream, "AvroDeserializer", lambda client: lambda payload, ctx: event)
    monkeypatch.setattr(stream, "AvroSerializer", lambda *args, **kwargs: lambda value, ctx: b"serialized")
    monkeypatch.setattr(stream.time, "time", lambda: 1_800_000_000)
    schema = tmp_path / "schema.avsc"
    schema.write_text("{}")
    if delivery_error:
        with pytest.raises(RuntimeError, match="input offset not committed"):
            stream.run(device_registry=registry, lateness_ms=300_000, dedupe_size=100, group_id="test", offset_reset=offset_reset,
                       max_events=1, schema_path=str(schema))
        assert "commit" not in operations
    else:
        stats = stream.run(device_registry=registry, lateness_ms=300_000, dedupe_size=100, group_id="test", offset_reset=offset_reset,
                           max_events=1, schema_path=str(schema))
        assert stats["validated" if known else "dlq"] == 1
        if not known:
            assert outputs[0][0] == "telemetry.dlq"
            assert json.loads(outputs[0][1])["error"]["code"] == "DEVICE_METADATA_MISSING"
        assert operations.index("delivery") < operations.index("commit")
    assert "validator ready" in capsys.readouterr().out
