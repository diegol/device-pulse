"""Diagnosis orchestration: one trigger -> one evidence bundle -> deterministic
runbook matching -> one model call -> two output records (events + device).

Evidence is assembled from in-memory snapshots loaded from the source topics;
the runbook index maps rule_id -> {runbook_id: value} and is updated by the
stream reader.
"""

import hashlib
import json
import time
import uuid

from . import matcher
from .model import select_model


class RunbookIndex:
    """Latest runbook by runbook_id plus a rule_id -> runbook_ids association."""

    def __init__(self):
        self._by_id = {}
        self._by_rule = {}

    def upsert(self, runbook_id, value):
        old = self._by_id.get(runbook_id)
        if old and old["rule_id"] != value["rule_id"]:
            self._by_rule.get(old["rule_id"], set()).discard(runbook_id)
        self._by_id[runbook_id] = value
        self._by_rule.setdefault(value["rule_id"], set()).add(runbook_id)

    def tombstone(self, runbook_id):
        old = self._by_id.pop(runbook_id, None)
        if old:
            self._by_rule.get(old["rule_id"], set()).discard(runbook_id)

    def candidates(self, rule_id):
        return [(rid, self._by_id[rid]) for rid in sorted(self._by_rule.get(rule_id, ()))]

    def snapshot_version(self):
        digest = hashlib.sha256(
            json.dumps(sorted(self._by_id.items()), sort_keys=True, default=str).encode()
        ).hexdigest()[:16]
        return digest


UNKNOWN_CONNECTIVITY = {"state": "UNKNOWN", "reason": "no_connectivity_record"}


def build_evidence(trigger, device_state, alarm_states, history,
                   history_complete, connectivity=None):
    """Frozen evidence bundle for one trigger. All inputs already scoped to the
    trigger's device. Absent connectivity is UNKNOWN, never assumed connected."""
    T = trigger["evaluated_at"]
    return {
        "evaluated_at": T,
        "device_state": device_state,
        "alarm_states": alarm_states,
        "history": history,
        "history_complete": history_complete,
        "connectivity": dict(connectivity) if connectivity else dict(UNKNOWN_CONNECTIVITY),
    }


def run_diagnosis(trigger, runbook_index, device_state, alarm_states, history,
                  history_complete, connectivity=None, model=None):
    """One trigger -> diagnosis record pair. trigger must carry:
    event_id, rule_id, device_id, metric_name, from_state, to_state, evaluated_at.
    Returns (event_value, device_value) dicts ready for Avro serialization."""
    model = model or select_model()
    T = trigger["evaluated_at"]

    candidates = runbook_index.candidates(trigger["rule_id"])
    selection = {"candidate_runbook_ids": [rid for rid, _ in candidates],
                 "outcomes": {}, "unknown_reasons": {}}
    matched = []
    for rid, rb in candidates:
        res = matcher.evaluate_runbook(
            rb, build_evidence(trigger, device_state, alarm_states, history,
                               history_complete, connectivity))
        selection["outcomes"][rid] = res["outcome"]
        if res["unknown_reasons"]:
            selection["unknown_reasons"][rid] = res["unknown_reasons"]
        if res["outcome"] == matcher.TRUE:
            matched.append({"runbook_id": rid, **rb})

    actions, links = matcher.flatten_matched(matched)

    conn = dict(connectivity) if connectivity else dict(UNKNOWN_CONNECTIVITY)
    tenant_id = conn.pop("tenant_id", None) or \
        (trigger.get("dimensions") or {}).get("tenant_id")

    evidence_sent = {
        "trigger": dict(trigger),
        "tenant_id": tenant_id,
        "device_state": device_state,
        "alarm_states": alarm_states,
        "history": history,
        "history_complete": history_complete,
        "connectivity": conn,
        "runbook_selection": selection,
        "runbook_library_version": runbook_index.snapshot_version(),
        "matched_runbooks": matched,
        "matched_runbook_ids": [r["runbook_id"] for r in matched],
        "runbooks": [
            {"runbook_id": r["runbook_id"], "rule_id": r["rule_id"],
             "title": r["title"], "content": r["content"],
             "recommended_actions": r.get("recommended_actions") or [],
             "document_links": r.get("document_links") or [],
             "device_state_conditions": r["device_state_conditions"],
             "alarm_state_conditions": r["alarm_state_conditions"],
             "alarm_history_conditions": r["alarm_history_conditions"]}
            for r in matched
        ],
    }

    model = model or select_model()
    result, raw = model.diagnose(evidence_sent)

    diagnosed_at = int(time.time() * 1000)
    diagnosis_id = "diag-" + uuid.uuid5(
        uuid.NAMESPACE_URL, trigger["event_id"]).hex[:24]

    transition = f"{trigger['from_state']} -> {trigger['to_state']}"

    event_value = {
        "diagnosis_id": diagnosis_id,
        "trigger_event_id": trigger["event_id"],
        "rule_id": trigger["rule_id"],
        "device_id": trigger["device_id"],
        "metric_name": trigger["metric_name"],
        "transition": transition,
        "evaluated_at": T,
        "diagnosed_at": diagnosed_at,
        "probable_cause": result["probable_cause"],
        "confidence": result["confidence"],
        "evidence": result["evidence"],
        "recommended_action": result["recommended_action"],
        "matched_runbook_ids": [r["runbook_id"] for r in matched],
        "runbook_actions": actions,
        "document_links": links,
        "evidence_sent": json.dumps(evidence_sent),
        "model_version": model.version,
        "raw_output": raw,
    }
    device_value = {
        "diagnosis_id": diagnosis_id,
        "trigger_event_id": trigger["event_id"],
        "rule_id": trigger["rule_id"],
        "transition": transition,
        "diagnosed_at": diagnosed_at,
        "probable_cause": result["probable_cause"],
        "confidence": result["confidence"],
        "recommended_action": result["recommended_action"],
        "matched_runbook_ids": event_value["matched_runbook_ids"],
        "runbook_actions": actions,
        "document_links": links,
        "model_version": model.version,
    }
    return event_value, device_value
