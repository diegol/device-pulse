"""Pure projection logic — Kafka-free, fully testable."""

from collections import deque

CAP = 100

ITEM_FIELDS = ("event_id", "rule_id", "from_state", "to_state", "reason_code",
               "evaluated_at", "metric_name", "severity", "observed_value")


def device_id_of(event, key=None):
    if key and key.get("device_id"):
        return key["device_id"]
    return (event.get("dimensions") or {}).get("device_id")


def to_item(event):
    return {f: event.get(f) for f in ITEM_FIELDS}


class RecentProjector:
    """device_id -> deque(maxlen=CAP) of RecentEventItem, newest first.

    Fold order: each new event is prepended if it's strictly newer than the
    current head's evaluated_at; otherwise inserted at its sorted position
    (late/replayed events keep evaluated_at order per the contract).
    Duplicate event_ids are ignored (at-least-once safe).
    """

    def __init__(self):
        self.devices = {}

    def fold(self, device_id, event):
        dq = self.devices.setdefault(device_id, deque(maxlen=CAP))
        if any(i["event_id"] == event["event_id"] for i in dq):
            return
        item = to_item(event)
        pos = len(dq)
        for i, cur in enumerate(dq):
            if item["evaluated_at"] >= cur["evaluated_at"]:
                pos = i
                break
        if pos == 0:
            dq.appendleft(item)
        elif len(dq) < CAP or pos < len(dq):
            if len(dq) == CAP:  # full: make room before insert
                dq.pop()
            dq.insert(pos, item)
        # else: stale event beyond the cap — dropped entirely

    def value_for(self, device_id):
        dq = self.devices.get(device_id)
        if not dq:
            return None
        return {
            "device_id": device_id,
            "updated_at": dq[0]["evaluated_at"],
            "events": list(dq),
        }
