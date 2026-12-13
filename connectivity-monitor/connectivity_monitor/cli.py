import argparse
import json
import os
import time

from confluent_kafka import Producer
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from . import monitor, stream


def main():
    p = argparse.ArgumentParser(prog="connectivity-monitor")
    p.add_argument("--silence-threshold-ms", type=int, default=300000)
    p.add_argument("--evaluation-interval-s", type=float, default=10)
    p.add_argument("--max-ticks", type=int, default=1,
                   help="bounded run: evaluate this many ticks then exit")
    p.add_argument("--timestamp-field", choices=["ts_device", "ingested_at"],
                   default="ingested_at",
                   help="authoritative last_contact timestamp (spec open "
                        "question: device clock vs pipeline arrival)")
    p.add_argument("--clock-offset-ms", type=int, default=0,
                   help="added to wall clock — test-only time travel")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    env = {k: os.environ[k] for k in (
        "BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET",
        "SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET")}

    table = monitor.ContactTable()
    stream.load_contacts(env, table, args.timestamp_field)
    prior = stream.load_prior_states(env)
    print(f"loaded {len(table.devices())} devices, {len(prior)} prior connectivity records "
          f"(timestamp_field={args.timestamp_field})", flush=True)

    producer, ser = None, None
    if not args.dry_run:
        sr = stream.make_sr(env)
        producer = Producer(stream.producer_conf(env))
        root = os.path.join(os.path.dirname(__file__), "..", "..", "schemas", "phase3")
        ser = {
            t: (AvroSerializer(sr, open(f"{root}/{t}-key.avsc").read()),
                AvroSerializer(sr, open(f"{root}/{t}-value.avsc").read()))
            for t in ("device.connectivity", "device.connectivity.events")
        }

    emitted = []
    for tick in range(args.max_ticks):
        now = int(time.time() * 1000) + args.clock_offset_ms
        for device_id, d in table.devices().items():
            prev = prior.get(device_id)
            prev_state = prev["state"] if prev else monitor.CONNECTED
            new = monitor.evaluate(d["last_contact"], now, args.silence_threshold_ms, prev_state)
            if new == prev_state and prev is not None:
                continue
            if new == prev_state and prev is None:
                # first sight, already in baseline CONNECTED: write state once,
                # no transition event (initialization alone emits nothing)
                rec = monitor.state_record(new, d["last_contact"], now, d["tenant_id"])
                prior[device_id] = rec
                emitted.append(("device.connectivity", device_id, rec))
                continue
            ev = monitor.transition_event(device_id, prev_state, new, d["last_contact"],
                                          args.silence_threshold_ms, now, d["metric_count"],
                                          args.timestamp_field)
            rec = monitor.state_record(new, d["last_contact"], now, d["tenant_id"])
            prior[device_id] = rec
            emitted.append(("device.connectivity.events", device_id, ev))
            emitted.append(("device.connectivity", device_id, rec))
        if tick + 1 < args.max_ticks:
            time.sleep(args.evaluation_interval_s)

    for topic, device_id, val in emitted:
        if args.dry_run:
            print(f"  {topic} {device_id} -> {json.dumps(val, default=str)[:200]}")
            continue
        ks, vs = ser[topic]
        producer.produce(topic,
                         key=ks({"device_id": device_id}, SerializationContext(topic, MessageField.KEY)),
                         value=vs(val, SerializationContext(topic, MessageField.VALUE)))
    if producer:
        producer.flush(30)
    print(f"done: {len(emitted)} records ({sum(1 for t,_,_ in emitted if t.endswith('.events'))} transitions)")


if __name__ == "__main__":
    main()
