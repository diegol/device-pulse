"""Connectivity state machine: device.state -> last_contact map -> timeout
transitions. Pure logic, no I/O — the Kafka layer lives in stream.py.

Semantics per the spec:
- last_contact = max contributing timestamp across a device's metric rows
- never-seen devices have no state; initialization alone emits nothing
- previous connectivity state is recovered from device.connectivity so a
  restart mid-silence does not re-emit an unchanged condition
- state records are written on change only; tombstone means decommissioned
"""

CONNECTED, SILENT = "CONNECTED", "SILENT"


class ContactTable:
    """device_id -> {"last_contact": ms, "tenant_id": str|None, "metric_count": int}."""

    def __init__(self):
        self._devices = {}

    def record(self, device_id, ts, tenant_id=None):
        """Fold one device.state row in; ts is the authoritative timestamp."""
        d = self._devices.get(device_id)
        if d is None:
            self._devices[device_id] = {"last_contact": ts, "tenant_id": tenant_id, "metric_count": 1}
        else:
            d["metric_count"] += 1
            if ts > d["last_contact"]:
                d["last_contact"] = ts
            if d["tenant_id"] is None:
                d["tenant_id"] = tenant_id

    def tombstone(self, device_id):
        self._devices.pop(device_id, None)

    def devices(self):
        return self._devices


def evaluate(last_contact, now_ms, threshold_ms, previous_state):
    """Return the new assessed state. previous_state may be None (first
    evaluation — baseline is CONNECTED, so a device already silent at first
    sight transitions CONNECTED->SILENT once, and a device fresh at first
    sight emits nothing)."""
    return SILENT if now_ms - last_contact > threshold_ms else CONNECTED


def transition_event(device_id, prev, new, last_contact, threshold_ms, now_ms, metric_count, timestamp_field):
    """Deterministic event_id so a replay of the same transition dedupes."""
    return {
        "event_id": f"connectivity|{device_id}|{prev}->{new}|{last_contact}|{threshold_ms}",
        "device_id": device_id,
        "from_state": prev,
        "to_state": new,
        "last_contact": last_contact,
        "threshold_ms": threshold_ms,
        "evaluated_at": now_ms,
        "metric_count": metric_count,
        "timestamp_field": timestamp_field,
    }


def state_record(new, last_contact, now_ms, tenant_id):
    return {
        "state": new,
        "last_contact": last_contact,
        "last_transition_at": now_ms,
        "tenant_id": tenant_id,
    }
