import json

import pytest

from telemetry_dashboard.consumer import SnapshotCache, TOPIC_PLAN, decode_value


def test_state_put_and_snapshot():
    c = SnapshotCache()
    c.put_state("device.state", "dev-1", {"status": "ok"})
    c.put_state("device.state", "dev-1", {"status": "breach"})
    s = c.snapshot()
    assert s["state"]["device.state"]["dev-1"] == {"status": "breach"}
    assert s["counts"]["device.state"] == 2


def test_tail_bounded():
    c = SnapshotCache(tail_size=3)
    for i in range(5):
        c.push_tail("alerts.events", {"i": i})
    s = c.snapshot()
    assert [r["i"] for r in s["tails"]["alerts.events"]] == [2, 3, 4]
    assert s["counts"]["alerts.events"] == 5


def test_topic_plan_modes():
    # compacted state topics snapshot, event topics tail (ADR-0002)
    assert TOPIC_PLAN["device.state"][0] == "snapshot"
    assert TOPIC_PLAN["alerts.state"][0] == "snapshot"
    assert TOPIC_PLAN["alerts.events"][0] == "tail"
    assert TOPIC_PLAN["metrics.aggregated"][0] == "tail"
    assert TOPIC_PLAN["telemetry.dlq"][0] == "tail"


def test_decode_json_value():
    v = decode_value(b'{"a": 1}', "json", None, None)
    assert v == {"a": 1}


def test_decode_bad_json_wrapped():
    v = decode_value(b"\x00\xff", "json", None, None)
    assert v["undecoded_hex"] == b"\x00\xff".hex()
    assert v["size"] == 2


def test_avro_mode_without_deserializer_falls_back():
    v = decode_value(json.dumps({"x": 1}).encode(), "avro", None, None)
    assert v == {"x": 1}


@pytest.mark.parametrize("role,offset,topic", [("snapshot", "earliest", "device.state"),
                                              ("tail", "latest", "telemetry.raw")])
def test_dashboard_readers_have_explicit_role_ids(monkeypatch, role, offset, topic):
    from telemetry_dashboard import consumer
    configs, subscriptions, closed = [], [], []
    class FakeConsumer:
        def __init__(self, config):
            configs.append(config)
        def subscribe(self, topics):
            subscriptions.append(topics)
        def close(self):
            closed.append(True)
    monkeypatch.setenv("BOOTSTRAP_SERVERS", "localhost:9092")
    monkeypatch.setattr(consumer, "Consumer", FakeConsumer)
    monkeypatch.setattr(consumer, "_sr_client", lambda: None)
    dashboard = consumer.DashboardConsumers(SnapshotCache())
    dashboard._stop.set()
    dashboard._loop([topic], offset, role)
    assert configs[0]["client.id"] == f"telemetry-dashboard-{role}-reader"
    assert configs[0]["group.id"] == f"{dashboard.group_id}-{role}"
    assert configs[0]["auto.offset.reset"] == offset
    assert configs[0]["enable.auto.commit"] is False
    assert subscriptions == [[topic]] and closed == [True]
