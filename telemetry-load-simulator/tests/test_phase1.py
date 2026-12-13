from dataclasses import replace

from telemetry_sim.config import load_scenario
from telemetry_sim.simulator import Simulator


def test_realtime_epoch_and_fleet_labels(monkeypatch):
    monkeypatch.setattr("telemetry_sim.simulator.time.time_ns", lambda: 1_800_000_000_000_000_000)
    sc = replace(load_scenario("scenarios/demo.yaml"), clock_mode="realtime",
                 labels={"app": "pos-service"}, run_namespace="test-run", anomalies=[])
    sim = Simulator(sc)
    records = [pe.value for pe in sim.tick(0, 60) if isinstance(pe.value, dict)]
    assert records
    assert all(r["ts_device"] == 1_800_000_000_000 for r in records)
    assert all(r["labels"] == {"app": "pos-service"} for r in records)


def test_explicit_epoch_namespace_replays_exactly():
    sc = replace(load_scenario("scenarios/demo.yaml"), start_epoch_ms=1_800_000_000_000,
                 run_namespace="replay-test")
    a, b = Simulator(sc), Simulator(sc)
    assert a.tick(0, 60) == b.tick(0, 60)
    other = Simulator(replace(sc, run_namespace="independent-test"))
    first = next(pe.value for pe in a.tick(60, 60) if isinstance(pe.value, dict))
    second = next(pe.value for pe in other.tick(0, 60) if isinstance(pe.value, dict))
    assert first["event_id"] != second["event_id"]


def test_phase1_scenario_loads():
    sc = load_scenario("scenarios/phase1.yaml")
    assert sc.clock_mode == "realtime"
    assert sc.labels == {"app": "pos-service"}
    assert {m.name for m in sc.metrics} == {"memory", "cpu", "disk_space"}


def test_simulator_producer_has_distinct_client_id(monkeypatch):
    import confluent_kafka
    from telemetry_sim.producer import Emitters
    configs = []
    monkeypatch.setattr(confluent_kafka, "Producer", lambda config: configs.append(config))
    Emitters.kafka("localhost:9092", "telemetry.raw", None, None, None, None)
    assert configs[0]["client.id"] == "telemetry-simulator-producer"
