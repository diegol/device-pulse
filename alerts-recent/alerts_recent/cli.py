"""CLI: alerts-recent [--dry-run] [--max-events N] --schemas DIR
Replays alerts.events -> per-device last-100 -> alerts.recent upserts.
A bounded run materializes current history; --follow keeps it live."""

import argparse
import os
import time

from . import projector as pj
from . import stream


def main():
    ap = argparse.ArgumentParser(prog="alerts-recent")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-events", type=int, default=None)
    ap.add_argument("--idle-timeout-seconds", type=int, default=30)
    ap.add_argument("--group-id", default="alerts-recent-projector")
    ap.add_argument("--offset-reset", default="earliest",
                    choices=["earliest", "latest"])
    ap.add_argument("--schemas", default="schemas")
    ap.add_argument("--follow", action="store_true",
                    help="run continuously: per-event upserts, no idle exit")
    args = ap.parse_args()

    env = {k: os.environ[k] for k in (
        "BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET",
        "SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY",
        "SCHEMA_REGISTRY_API_SECRET")}

    proj = pj.RecentProjector()
    folded = written = 0
    if args.follow and not args.dry_run:
        p, send = stream.make_recent_producer(env, args.schemas)
    for key, event in stream.consume_events(
            env, args.group_id, args.max_events,
            args.idle_timeout_seconds, args.offset_reset,
            follow=args.follow):
        dev = pj.device_id_of(event, key)
        if not dev:
            continue
        proj.fold(dev, event)
        folded += 1
        if args.follow and not args.dry_run:
            send(dev, proj.value_for(dev))
            written += 1
            if written % 10 == 0:
                p.poll(0)
    print(f"folded {folded} events across {len(proj.devices)} devices")

    if args.dry_run:
        for dev in sorted(proj.devices):
            v = proj.value_for(dev)
            print(f"{dev}: {len(v['events'])} events, "
                  f"newest={v['events'][0]['to_state']} "
                  f"at {v['updated_at']}")
        return

    if args.follow:
        p.flush(30)
        return
    p, send = stream.make_recent_producer(env, args.schemas)
    written = 0
    for dev, dq in proj.devices.items():
        send(dev, proj.value_for(dev))
        written += 1
    p.flush(30)
    print(f"done: {written} alerts.recent upserts")


if __name__ == "__main__":
    main()
