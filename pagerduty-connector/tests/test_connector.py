import json
import unittest

from pagerduty_connector import client as pdclient
from pagerduty_connector import consumer as engine
from pagerduty_connector import dedupe

EVENT = {
    "event_id": "evt-1", "rule_id": "r-1", "device_id": "dev-1",
    "metric_name": "m", "from_state": "OK", "to_state": "ALARM",
    "evaluated_at": 1000, "notify": ["pd-main"], "severity": "warning",
    "description": "disk high",
}


class FakeClient:
    def __init__(self, results):
        self.results = list(results)
        self.calls = []

    def enqueue(self, payload):
        self.calls.append(payload)
        return self.results.pop(0)


def ok(key="evt-1"):
    return pdclient.DeliveryResult(True, "success", key)


def fail(err="boom"):
    return pdclient.DeliveryResult(False, "failed", "evt-1", error=err, attempts=3)


def store(tmp):
    return dedupe.DedupeStore(str(tmp / "d.db"))


class TestMapping(unittest.TestCase):
    def test_trigger_payload(self):
        p = pdclient.build_payload(EVENT, "rk", "trigger")
        self.assertEqual(p["event_action"], "trigger")
        self.assertEqual(p["dedup_key"], "evt-1")
        self.assertEqual(p["routing_key"], "rk")
        self.assertEqual(p["payload"]["source"], "dev-1")

    def test_resolve_has_no_payload(self):
        p = pdclient.build_payload(EVENT, "rk", "resolve")
        self.assertEqual(p["event_action"], "resolve")
        self.assertNotIn("payload", p)

    def test_action_map(self):
        self.assertEqual(pdclient.action_for("ALARM"), "trigger")
        self.assertEqual(pdclient.action_for("OK"), "resolve")
        self.assertIsNone(pdclient.action_for("INSUFFICIENT_DATA"))


class TestDelivery(unittest.TestCase):
    def test_delivers_per_target(self):
        s = store(self._tmp())
        c = FakeClient([ok()])
        out = engine.deliver_event(EVENT, {"pd-main": "rk"}, c, s, 1)
        self.assertEqual(out[0]["result"], "delivered")
        self.assertEqual(len(c.calls), 1)

    def test_empty_notify_skipped(self):
        ev = {**EVENT, "notify": []}
        out = engine.deliver_event(ev, {}, FakeClient([]), store(self._tmp()), 1)
        self.assertEqual(out[0]["result"], "skipped")

    def test_unmapped_state_skipped(self):
        ev = {**EVENT, "to_state": "INSUFFICIENT_DATA"}
        out = engine.deliver_event(ev, {}, FakeClient([]), store(self._tmp()), 1)
        self.assertEqual(out[0]["result"], "skipped")

    def test_unconfigured_target_skipped(self):
        s = store(self._tmp())
        out = engine.deliver_event(EVENT, {}, FakeClient([]), s, 1)
        self.assertEqual(out[0]["reason"], "unconfigured target")

    def test_dedupe_on_replay(self):
        tmp = self._tmp()
        s = dedupe.DedupeStore(str(tmp / "d.db"))
        c = FakeClient([ok()])
        engine.deliver_event(EVENT, {"pd-main": "rk"}, c, s, 1)
        # restart: new store object, same file
        s2 = dedupe.DedupeStore(str(tmp / "d.db"))
        out = engine.deliver_event(EVENT, {"pd-main": "rk"},
                                   FakeClient([ok()]), s2, 2)
        self.assertEqual(out[0]["result"], "deduplicated")

    def test_resolve_uses_same_dedup_key(self):
        s = store(self._tmp())
        ev = {**EVENT, "from_state": "ALARM", "to_state": "OK"}
        c = FakeClient([ok()])
        engine.deliver_event(ev, {"pd-main": "rk"}, c, s, 1)
        self.assertEqual(c.calls[0]["event_action"], "resolve")
        self.assertEqual(c.calls[0]["dedup_key"], "evt-1")

    def test_failed_delivery_recorded_and_retried_next_run(self):
        tmp = self._tmp()
        s = dedupe.DedupeStore(str(tmp / "d.db"))
        engine.deliver_event(EVENT, {"pd-main": "rk"},
                             FakeClient([fail()]), s, 1)
        # not delivered -> next run retries (no 'delivered' dedupe hit)
        c2 = FakeClient([ok()])
        out = engine.deliver_event(EVENT, {"pd-main": "rk"}, c2, s, 2)
        self.assertEqual(out[0]["result"], "delivered")

    def test_failure_record(self):
        s = store(self._tmp())
        engine.deliver_event(EVENT, {"pd-main": "rk"},
                             FakeClient([fail()]), s, 1)
        rec = engine.failure_record(
            EVENT, [{"event_id": "evt-1", "target": "pd-main",
                     "action": "trigger", "result": "failed",
                     "attempts": 3, "error": "boom"}])
        self.assertEqual(rec["event_id"], "evt-1")
        self.assertIn("boom", rec["failed_targets"])

    def _tmp(self):
        import pathlib, tempfile
        return pathlib.Path(tempfile.mkdtemp())


class TestRetry(unittest.TestCase):
    def test_4xx_permanent_no_retry(self):
        import urllib.error, io
        c = pdclient.EventsApiClient(base_url="http://x", sleeper=lambda s: None)
        err = urllib.error.HTTPError("u", 400, "bad", {}, io.BytesIO(b"bad"))
        # simulate: patch urlopen
        calls = []
        import urllib.request
        orig = urllib.request.urlopen
        urllib.request.urlopen = lambda *a, **k: (_ for _ in ()).throw(err)
        try:
            r = c.enqueue({"dedup_key": "k", "routing_key": "r",
                           "event_action": "trigger"})
        finally:
            urllib.request.urlopen = orig
        self.assertFalse(r.ok)

    def test_success(self):
        import urllib.request, io
        resp = io.BytesIO(b'{"status":"success","dedup_key":"k"}')
        resp.status = 202

        class Ctx:
            def __enter__(s): return resp
            def __exit__(s, *a): return False
        orig = urllib.request.urlopen
        urllib.request.urlopen = lambda *a, **k: Ctx()
        try:
            r = pdclient.EventsApiClient(
                base_url="http://x", sleeper=lambda s: None
            ).enqueue({"dedup_key": "k"})
        finally:
            urllib.request.urlopen = orig
        self.assertTrue(r.ok)
        self.assertEqual(r.dedup_key, "k")


if __name__ == "__main__":
    unittest.main()
