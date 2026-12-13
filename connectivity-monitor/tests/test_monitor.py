import unittest

from connectivity_monitor import monitor
from connectivity_monitor.monitor import CONNECTED, SILENT


class TestContactTable(unittest.TestCase):
    def test_last_contact_is_max(self):
        t = monitor.ContactTable()
        t.record("d1", 1000, "t-1")
        t.record("d1", 5000, "t-1")
        t.record("d1", 3000, "t-1")
        self.assertEqual(t.devices()["d1"]["last_contact"], 5000)
        self.assertEqual(t.devices()["d1"]["metric_count"], 3)

    def test_metric_counts_across_rows(self):
        t = monitor.ContactTable()
        t.record("d1", 100)
        t.record("d2", 200)
        t.record("d1", 300)
        self.assertEqual(t.devices()["d1"]["metric_count"], 2)
        self.assertEqual(t.devices()["d2"]["metric_count"], 1)

    def test_tombstone_removes(self):
        t = monitor.ContactTable()
        t.record("d1", 100)
        t.tombstone("d1")
        self.assertEqual(t.devices(), {})

    def test_tenant_preserved(self):
        t = monitor.ContactTable()
        t.record("d1", 100, "t-1")
        t.record("d1", 200, None)
        self.assertEqual(t.devices()["d1"]["tenant_id"], "t-1")


class TestEvaluate(unittest.TestCase):
    def test_fresh_connected(self):
        self.assertEqual(monitor.evaluate(1000, 1500, 1000, CONNECTED), CONNECTED)

    def test_stale_silent(self):
        self.assertEqual(monitor.evaluate(1000, 2501, 1000, CONNECTED), SILENT)

    def test_boundary_connected(self):
        # exactly at threshold age is still connected (older-than, not >=)
        self.assertEqual(monitor.evaluate(1000, 2000, 1000, CONNECTED), CONNECTED)

    def test_recovery_connected(self):
        self.assertEqual(monitor.evaluate(9000, 9500, 1000, SILENT), CONNECTED)


class TestTransitionEvent(unittest.TestCase):
    def test_deterministic_event_id(self):
        a = monitor.transition_event("d1", CONNECTED, SILENT, 100, 5000, 200, 3, "ingested_at")
        b = monitor.transition_event("d1", CONNECTED, SILENT, 100, 5000, 200, 3, "ingested_at")
        self.assertEqual(a["event_id"], b["event_id"])
        self.assertIn("d1", a["event_id"])
        self.assertEqual(a["metric_count"], 3)

    def test_state_record(self):
        r = monitor.state_record(SILENT, 1000, 2000, "t-1")
        self.assertEqual(r["state"], SILENT)
        self.assertEqual(r["last_transition_at"], 2000)
        self.assertEqual(r["tenant_id"], "t-1")


if __name__ == "__main__":
    unittest.main()
