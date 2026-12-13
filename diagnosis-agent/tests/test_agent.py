import json
import unittest

from diagnosis_agent import agent
from diagnosis_agent.model import StubModel


T = 1_000_000_000

TRIGGER = {"event_id": "evt-1", "rule_id": "cpu-high", "device_id": "dev-1",
           "metric_name": "cpu", "from_state": "OK", "to_state": "ALARM",
           "evaluated_at": T}

RB = {
    "rule_id": "cpu-high",
    "title": "High CPU",
    "content": "check it",
    "recommended_actions": ["a1"],
    "document_links": ["l1"],
    "device_state_conditions": '{"all":[{"metric_name":"cpu","unit":"percent","op":"gte","value":90,"max_age_ms":60000}]}',
    "alarm_state_conditions": '{"all":[]}',
    "alarm_history_conditions": '{"all":[]}',
}


class TestAgent(unittest.TestCase):
    def test_index_rule_association(self):
        idx = agent.RunbookIndex()
        idx.upsert("rb-1", {**RB})
        idx.upsert("rb-2", {**RB, "rule_id": "memory-high"})
        self.assertEqual([r for r, _ in idx.candidates("cpu-high")], ["rb-1"])

    def test_index_reassign_removes_old_rule(self):
        idx = agent.RunbookIndex()
        idx.upsert("rb-1", {**RB})
        idx.upsert("rb-1", {**RB, "rule_id": "memory-high"})
        self.assertEqual(idx.candidates("cpu-high"), [])
        self.assertEqual([r for r, _ in idx.candidates("memory-high")], ["rb-1"])

    def test_index_tombstone_preserves_siblings(self):
        idx = agent.RunbookIndex()
        idx.upsert("rb-1", {**RB})
        idx.upsert("rb-2", {**RB})
        idx.tombstone("rb-1")
        self.assertEqual([r for r, _ in idx.candidates("cpu-high")], ["rb-2"])

    def test_run_diagnosis_matched(self):
        idx = agent.RunbookIndex()
        idx.upsert("rb-1", {**RB})
        ev, dev = agent.run_diagnosis(
            TRIGGER, idx,
            device_state={"cpu": {"metric_value": 95.0, "unit": "percent", "ts_device": 999_999_000}},
            alarm_states={}, history=[], history_complete=True,
            model=StubModel())
        self.assertEqual(ev["matched_runbook_ids"], ["rb-1"])
        self.assertEqual(ev["runbook_actions"], ["a1"])
        self.assertEqual(ev["model_version"], "stub-local")
        self.assertEqual(ev["trigger_event_id"], "evt-1")
        sent = json.loads(ev["evidence_sent"])
        self.assertEqual(sent["runbook_selection"]["outcomes"], {"rb-1": "TRUE"})
        self.assertEqual(dev["matched_runbook_ids"], ["rb-1"])
        self.assertEqual(ev["device_id"], "dev-1")
        self.assertTrue(ev["diagnosis_id"].startswith("diag-"))

    def test_run_diagnosis_no_match(self):
        ev, dev = agent.run_diagnosis(
            TRIGGER, agent.RunbookIndex(), device_state={}, alarm_states={},
            history=[], history_complete=True, model=StubModel())
        self.assertEqual(ev["matched_runbook_ids"], [])
        self.assertEqual(ev["runbook_actions"], [])
        self.assertEqual(json.loads(ev["evidence_sent"])["runbooks"], [])

    def test_deterministic_diagnosis_id(self):
        idx = agent.RunbookIndex()
        a, _ = agent.run_diagnosis(TRIGGER, idx, {}, {}, [], True, model=StubModel())
        b, _ = agent.run_diagnosis(TRIGGER, idx, {}, {}, [], True, model=StubModel())
        self.assertEqual(a["diagnosis_id"], b["diagnosis_id"])

    def test_connectivity_in_evidence(self):
        conn = {"state": "SILENT", "last_contact": 999_000_000,
                "last_transition_at": 999_500_000, "tenant_id": "t-1"}
        ev, _ = agent.run_diagnosis(
            TRIGGER, agent.RunbookIndex(), {}, {}, [], True,
            connectivity=conn, model=StubModel())
        sent = json.loads(ev["evidence_sent"])
        # tenant_id hoisted to root; connectivity keeps verbatim state fields
        self.assertEqual(sent["connectivity"]["state"], "SILENT")
        self.assertNotIn("tenant_id", sent["connectivity"])
        self.assertEqual(sent["tenant_id"], "t-1")

    def test_connectivity_absent_is_unknown(self):
        ev, _ = agent.run_diagnosis(
            TRIGGER, agent.RunbookIndex(), {}, {}, [], True, model=StubModel())
        sent = json.loads(ev["evidence_sent"])
        self.assertEqual(sent["connectivity"]["state"], "UNKNOWN")
        self.assertNotEqual(sent["connectivity"]["state"], "CONNECTED")
        self.assertIsNone(sent["tenant_id"])


if __name__ == "__main__":
    unittest.main()
