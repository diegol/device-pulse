import argparse
import json
import os
import sys
import time

from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from . import agent, stream


def main():
    p = argparse.ArgumentParser(prog="diagnosis-agent")
    p.add_argument("--event-id", help="Diagnose a specific alerts.events event_id")
    p.add_argument("--follow", action="store_true",
                   help="Tail alerts.events and diagnose each new transition")
    p.add_argument("--max-triggers", type=int, default=10)
    p.add_argument("--history-lookback-ms", type=int, default=24 * 3600 * 1000)
    p.add_argument("--aggregate-lookback-ms", type=int, default=3600 * 1000)
    p.add_argument("--group-id", default="diagnosis-agent")
    p.add_argument("--dry-run", action="store_true",
                   help="Print the diagnosis instead of producing to Kafka")
    args = p.parse_args()

    env = {k: os.environ[k] for k in (
        "BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET",
        "SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET")}

    print("loading snapshots: runbooks, device.state, device.connectivity, "
          "alerts.state, alerts.events...", flush=True)
    index = agent.RunbookIndex()
    stream.load_runbook_index(env, index)
    device_states = stream.load_device_state(env)
    connectivity = stream.load_connectivity(env)
    alarm_states = stream.load_alarm_states(env)
    all_events = stream.load_alert_events(env)
    print(f"loaded: {len(index._by_id)} runbooks, {len(device_states)} devices, "
          f"{len(connectivity)} connectivity records, {len(alarm_states)} alarm "
          f"snapshots, {len(all_events)} events", flush=True)

    if args.event_id:
        triggers = [e for e in all_events if e["event_id"] == args.event_id]
        if not triggers:
            sys.exit(f"event_id {args.event_id} not found in alerts.events")
    else:
        # newest-first; dedupe by event_id; cap
        seen, triggers = set(), []
        for e in sorted(all_events, key=lambda e: e["evaluated_at"], reverse=True):
            if e["event_id"] not in seen:
                seen.add(e["event_id"])
                triggers.append(e)
            if len(triggers) >= args.max_triggers:
                break
        triggers.reverse()

    producer, serializers = (None, None)
    if not args.dry_run:
        sr = stream.make_sr(env)
        producer = Producer(stream.producer_conf(env))
        serializers = {
            ("diagnostics.events", "key"): AvroSerializer(sr, _load_schema("diagnostics.events-key")),
            ("diagnostics.events", "value"): AvroSerializer(sr, _load_schema("diagnostics.events-value")),
            ("diagnostics.device", "key"): AvroSerializer(sr, _load_schema("diagnostics.device-key")),
            ("diagnostics.device", "value"): AvroSerializer(sr, _load_schema("diagnostics.device-value")),
        }

    done = 0
    for trig in triggers:
        dev = trig["device_id"]
        T = trig["evaluated_at"]
        evidence = {
            "evaluated_at": T,
            "device_state": device_states.get(dev, {}),
            "alarm_states": {rid: s for (d, rid), s in alarm_states.items() if d == dev},
            "history": [e for e in all_events
                        if e["device_id"] == dev and
                        T - args.history_lookback_ms < e["evaluated_at"] <= T],
            "history_complete": True,
        }
        ev, dev_val = agent.run_diagnosis(
            trig, index, evidence["device_state"], evidence["alarm_states"],
            evidence["history"], True, connectivity=connectivity.get(dev))
        # attach aggregate context to the audit payload
        sent = json.loads(ev["evidence_sent"])
        sent["aggregate_history"] = stream.load_aggregates(
            env, dev, T - args.aggregate_lookback_ms, T)
        ev["evidence_sent"] = json.dumps(sent)

        if args.dry_run:
            print(json.dumps({"event": ev, "device": dev_val}, indent=1))
        else:
            _produce(producer, serializers, "diagnostics.events",
                     {"device_id": dev, "diagnosis_id": ev["diagnosis_id"]}, ev)
            _produce(producer, serializers, "diagnostics.device",
                     {"device_id": dev}, dev_val)
            print(f"diagnosed {trig['event_id']} -> {ev['diagnosis_id']} "
                  f"matched={ev['matched_runbook_ids']}", flush=True)
        done += 1
        if done >= args.max_triggers:
            break

    if producer:
        producer.flush(30)
    print(f"done: {done} diagnosis(es)")


def _produce(producer, serializers, topic, key, value):
    producer.produce(
        topic,
        key=serializers[(topic, "key")](key, SerializationContext(topic, MessageField.KEY)),
        value=serializers[(topic, "value")](value, SerializationContext(topic, MessageField.VALUE)),
    )
    producer.poll(0)


def _load_schema(name):
    root = os.path.join(os.path.dirname(__file__), "..", "..", "schemas", "phase5")
    with open(os.path.join(root, f"{name}.avsc")) as f:
        return f.read()


if __name__ == "__main__":
    main()
