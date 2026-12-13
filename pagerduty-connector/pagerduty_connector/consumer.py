"""Delivery engine: one alerts.events record -> per-target PD actions.
Pure over (event, routing keys, client, store, now_ms) — Kafka-free so it is
fully unit-testable; stream.py adapts it to the consumer loop."""

import json

from .client import action_for, build_payload


def deliver_event(event, targets, client, store, now_ms):
    """Deliver one transition event to its notify targets.
    targets: {target_id: routing_key} — only configured IDs route.
    Returns list of outcome dicts {event_id, target, action, result, ...}."""
    outcomes = []
    event_id = event["event_id"]
    action = action_for(event["to_state"])
    notify = event.get("notify") or []

    if action is None:
        return [{"event_id": event_id, "result": "skipped",
                 "reason": f"unmapped to_state {event['to_state']}"}]
    if not notify:
        return [{"event_id": event_id, "result": "skipped",
                 "reason": "empty notify"}]

    for target in notify:
        prior = store.lookup(event_id, target, action)
        if prior and prior[0] == "delivered":
            outcomes.append({"event_id": event_id, "target": target,
                             "action": action, "result": "deduplicated"})
            continue
        routing_key = targets.get(target)
        if not routing_key:
            outcomes.append({"event_id": event_id, "target": target,
                             "action": action, "result": "skipped",
                             "reason": "unconfigured target"})
            continue

        res = client.enqueue(build_payload(event, routing_key, action))
        status = "delivered" if res.ok else "failed"
        store.record(event_id, target, action, res.dedup_key, status,
                     res.error, now_ms)
        outcomes.append({"event_id": event_id, "target": target,
                         "action": action, "result": status,
                         "attempts": res.attempts, "error": res.error})
    return outcomes


def failure_record(event, outcomes):
    """Failure-path payload: error context for undeliverable (event,target)
    pairs — written to alerts.delivery-failures."""
    failed = [o for o in outcomes if o["result"] == "failed"]
    if not failed:
        return None
    return {
        "event_id": event["event_id"],
        "rule_id": event.get("rule_id"),
        "device_id": event.get("device_id") or
                     (event.get("dimensions") or {}).get("device_id"),
        "to_state": event.get("to_state"),
        "failed_targets": json.dumps(failed),
    }
