"""CLI: pagerduty-connector [--dry-run] [--max-events N]
   --dedupe-db PATH --targets JSON --api-base URL

Env: Kafka/SR vars (BOOTSTRAP_SERVERS, KAFKA_API_KEY, KAFKA_API_SECRET,
SCHEMA_REGISTRY_URL, SCHEMA_REGISTRY_API_KEY, SCHEMA_REGISTRY_API_SECRET).
Targets JSON maps notify target IDs -> routing keys; routing keys never
appear in logs or tracked files."""

import argparse
import json
import os
import time

from . import client as pdclient
from . import consumer as engine
from . import dedupe, stream


def main():
    ap = argparse.ArgumentParser(prog="pagerduty-connector")
    ap.add_argument("--dry-run", action="store_true",
                    help="evaluate + print outcomes without calling the API "
                         "or recording dedupe state")
    ap.add_argument("--max-events", type=int, default=None)
    ap.add_argument("--idle-timeout-seconds", type=int, default=30)
    ap.add_argument("--group-id", default="pagerduty-connector")
    ap.add_argument("--offset-reset", default="earliest",
                    choices=["earliest", "latest"])
    ap.add_argument("--dedupe-db", default="pagerduty-dedupe.db")
    ap.add_argument("--targets", default="{}",
                    help="JSON: {target_id: routing_key}")
    ap.add_argument("--api-base", default=os.environ.get(
        "PAGERDUTY_API_BASE", pdclient.DEFAULT_BASE))
    ap.add_argument("--failure-schemas", default=None,
                    help="dir with alerts.delivery-failures-key/value.avsc; "
                         "enables failure-path records")
    args = ap.parse_args()

    env = {k: os.environ[k] for k in (
        "BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET",
        "SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY",
        "SCHEMA_REGISTRY_API_SECRET")}
    targets = json.loads(args.targets)
    store = dedupe.DedupeStore(args.dedupe_db)
    api = pdclient.EventsApiClient(base_url=args.api_base)

    fp = fs = None
    if args.failure_schemas and not args.dry_run:
        fp, fs = stream.make_failure_producer(
            env, f"{args.failure_schemas}/alerts.delivery-failures-key.avsc",
            f"{args.failure_schemas}/alerts.delivery-failures-value.avsc")

    delivered = deduped = failed = skipped = 0
    for key, event, _m in stream.consume_events(
            env, args.group_id, args.max_events,
            args.idle_timeout_seconds, args.offset_reset):
        if args.dry_run:
            action = pdclient.action_for(event["to_state"])
            print(f"event {event['event_id']}: {event['to_state']} -> "
                  f"{action or 'unmapped'}; notify={event.get('notify')}")
            continue
        outcomes = engine.deliver_event(
            event, targets, api, store, int(time.time() * 1000))
        for o in outcomes:
            r = o["result"]
            delivered += r == "delivered"
            deduped += r == "deduplicated"
            failed += r == "failed"
            skipped += r == "skipped"
        rec = engine.failure_record(event, outcomes)
        if rec and fs:
            fs(rec)
    if fp:
        fp.flush(30)
    if not args.dry_run:
        print(f"done: {delivered} delivered, {deduped} deduplicated, "
              f"{failed} failed, {skipped} skipped")


if __name__ == "__main__":
    main()
