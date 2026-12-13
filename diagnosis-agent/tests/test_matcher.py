import json
import unittest

from diagnosis_agent import matcher
from diagnosis_agent.matcher import TRUE, FALSE, UNKNOWN, evaluate_runbook, parse_condition, ConditionError, flatten_matched


T = 1_000_000_000

def cond(preds):
    return json.dumps({"all": preds})

def rb(dsc=None, asc=None, ahc=None):
    return {
        "runbook_id": "rb-1",
        "rule_id": "cpu-high",
        "title": "t",
        "device_state_conditions": cond(dsc or []),
        "alarm_state_conditions": cond(asc or []),
        "alarm_history_conditions": cond(ahc or []),
    }

def ev(device_state=None, alarm_states=None, history=None, complete=True):
    return {
        "evaluated_at": T,
        "device_state": device_state or {},
        "alarm_states": alarm_states or {},
        "history": history or [],
        "history_complete": complete,
    }

DEV = {"metric_name": "cpu", "unit": "percent", "op": "gte", "value": 90, "max_age_ms": 60000}
ALARM = {"rule_id": "memory-high", "state": "ALARM", "max_age_ms": 60000}
HIST = {"rule_id": "cpu-high", "from_state": "OK", "to_state": "ALARM", "lookback_ms": 3600000, "min_count": 1}


class TestParse(unittest.TestCase):
    def test_valid(self):
        self.assertEqual(parse_condition(cond([DEV]), "device_state_conditions"), [DEV])

    def test_rejects_missing_all(self):
        with self.assertRaises(ConditionError):
            parse_condition('{"any": []}', "device_state_conditions")

    def test_rejects_unknown_key(self):
        with self.assertRaises(ConditionError):
            parse_condition(cond([{**DEV, "extra": 1}]), "device_state_conditions")

    def test_rejects_bad_op(self):
        with self.assertRaises(ConditionError):
            parse_condition(cond([{**DEV, "op": "contains"}]), "device_state_conditions")

    def test_rejects_nonfinite(self):
        with self.assertRaises(ConditionError):
            parse_condition(cond([{**DEV, "value": "high"}]), "device_state_conditions")

    def test_rejects_same_states(self):
        with self.assertRaises(ConditionError):
            parse_condition(cond([{**HIST, "to_state": "OK"}]), "alarm_history_conditions")

    def test_rejects_zero_age(self):
        with self.assertRaises(ConditionError):
            parse_condition(cond([{**DEV, "max_age_ms": 0}]), "device_state_conditions")

    def test_invalid_json(self):
        with self.assertRaises(ConditionError):
            parse_condition("not json", "alarm_state_conditions")


class TestEvaluate(unittest.TestCase):
    def test_wildcard_all_true(self):
        self.assertEqual(evaluate_runbook(rb(), ev())["outcome"], TRUE)

    def test_device_true(self):
        e = ev(device_state={"cpu": {"metric_value": 95.0, "unit": "percent", "ts_device": T - 1000}})
        self.assertEqual(evaluate_runbook(rb(dsc=[DEV]), e)["outcome"], TRUE)

    def test_device_false(self):
        e = ev(device_state={"cpu": {"metric_value": 50.0, "unit": "percent", "ts_device": T - 1000}})
        self.assertEqual(evaluate_runbook(rb(dsc=[DEV]), e)["outcome"], FALSE)

    def test_device_missing_unknown(self):
        r = evaluate_runbook(rb(dsc=[DEV]), ev())
        self.assertEqual(r["outcome"], UNKNOWN)
        self.assertIn("missing_reading:cpu", r["unknown_reasons"][0])

    def test_device_stale_unknown(self):
        e = ev(device_state={"cpu": {"metric_value": 95.0, "unit": "percent", "ts_device": T - 120000}})
        r = evaluate_runbook(rb(dsc=[DEV]), e)
        self.assertEqual(r["outcome"], UNKNOWN)
        self.assertIn("stale_reading", r["unknown_reasons"][0])

    def test_device_future_unknown(self):
        e = ev(device_state={"cpu": {"metric_value": 95.0, "unit": "percent", "ts_device": T + 5000}})
        self.assertEqual(evaluate_runbook(rb(dsc=[DEV]), e)["outcome"], UNKNOWN)

    def test_device_unit_mismatch_unknown(self):
        e = ev(device_state={"cpu": {"metric_value": 95.0, "unit": "celsius", "ts_device": T - 1000}})
        r = evaluate_runbook(rb(dsc=[DEV]), e)
        self.assertEqual(r["outcome"], UNKNOWN)
        self.assertIn("unit_mismatch", r["unknown_reasons"][0])

    def test_alarm_state_true(self):
        e = ev(alarm_states={"memory-high": {"state": "ALARM", "updated_at": T - 500}})
        self.assertEqual(evaluate_runbook(rb(asc=[ALARM]), e)["outcome"], TRUE)

    def test_alarm_state_false(self):
        e = ev(alarm_states={"memory-high": {"state": "OK", "updated_at": T - 500}})
        self.assertEqual(evaluate_runbook(rb(asc=[ALARM]), e)["outcome"], FALSE)

    def test_alarm_missing_unknown(self):
        self.assertEqual(evaluate_runbook(rb(asc=[ALARM]), ev())["outcome"], UNKNOWN)

    def test_alarm_stale_unknown(self):
        e = ev(alarm_states={"memory-high": {"state": "ALARM", "updated_at": T - 120000}})
        self.assertEqual(evaluate_runbook(rb(asc=[ALARM]), e)["outcome"], UNKNOWN)

    def test_history_true(self):
        e = ev(history=[{"event_id": "e1", "rule_id": "cpu-high",
                        "from_state": "OK", "to_state": "ALARM", "evaluated_at": T - 1000}])
        self.assertEqual(evaluate_runbook(rb(ahc=[HIST]), e)["outcome"], TRUE)

    def test_history_dedupes_event_ids(self):
        dup = {"event_id": "e1", "rule_id": "cpu-high", "from_state": "OK",
               "to_state": "ALARM", "evaluated_at": T - 1000}
        e = ev(history=[dup, dict(dup)])
        self.assertEqual(evaluate_runbook(rb(ahc=[{**HIST, "min_count": 2}]), e)["outcome"], FALSE)

    def test_history_incomplete_unknown(self):
        e = ev(history=[], complete=False)
        r = evaluate_runbook(rb(ahc=[HIST]), e)
        self.assertEqual(r["outcome"], UNKNOWN)
        self.assertIn("incomplete_history", r["unknown_reasons"][0])

    def test_history_outside_window_false(self):
        e = ev(history=[{"event_id": "e1", "rule_id": "cpu-high", "from_state": "OK",
                         "to_state": "ALARM", "evaluated_at": T - 7200000}])
        self.assertEqual(evaluate_runbook(rb(ahc=[HIST]), e)["outcome"], FALSE)

    def test_and_across_groups(self):
        e = ev(
            device_state={"cpu": {"metric_value": 95.0, "unit": "percent", "ts_device": T - 1000}},
            alarm_states={"memory-high": {"state": "OK", "updated_at": T - 500}},
        )
        self.assertEqual(evaluate_runbook(rb(dsc=[DEV], asc=[ALARM]), e)["outcome"], FALSE)

    def test_unknown_beats_false(self):
        e = ev(device_state={"cpu": {"metric_value": 50.0, "unit": "percent", "ts_device": T - 1000}},
               alarm_states={})
        r = evaluate_runbook(rb(dsc=[DEV], asc=[ALARM]), e)
        self.assertEqual(r["outcome"], UNKNOWN)

    def test_invalid_conditions_unknown(self):
        r = evaluate_runbook(rb(dsc=None, asc=None,
                                ahc='{"all":[{"rule_id":"x"}]}'), ev())
        self.assertEqual(r["outcome"], UNKNOWN)
        self.assertIn("invalid_conditions", r["unknown_reasons"][0])


class TestFlatten(unittest.TestCase):
    def test_order_and_dedup(self):
        m = [
            {"runbook_id": "b", "recommended_actions": ["z", "a"], "document_links": ["l2"]},
            {"runbook_id": "a", "recommended_actions": ["a", "x"], "document_links": ["l1", "l2"]},
        ]
        actions, links = flatten_matched(m)
        self.assertEqual(actions, ["a", "x", "z"])
        self.assertEqual(links, ["l1", "l2"])


if __name__ == "__main__":
    unittest.main()
