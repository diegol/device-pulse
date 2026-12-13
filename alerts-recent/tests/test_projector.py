import unittest

from alerts_recent import projector as pj


def ev(i, ts, to="ALARM", dev="d1"):
    return {"event_id": f"e{i}", "rule_id": "r", "from_state": "OK",
            "to_state": to, "reason_code": "RC", "evaluated_at": ts,
            "metric_name": "cpu", "severity": "warning",
            "observed_value": 95.0,
            "dimensions": {"device_id": dev}}


class TestProjector(unittest.TestCase):
    def test_device_id_from_key_or_dimensions(self):
        self.assertEqual(pj.device_id_of(ev(1, 1)), "d1")
        self.assertEqual(pj.device_id_of(ev(1, 1), {"device_id": "d9"}), "d9")

    def test_newest_first_ordering(self):
        p = pj.RecentProjector()
        for i in (1, 3, 2):  # out-of-arrival order
            p.fold("d1", ev(i, i * 1000))
        v = p.value_for("d1")
        self.assertEqual([e["evaluated_at"] for e in v["events"]],
                         [3000, 2000, 1000])
        self.assertEqual(v["updated_at"], 3000)

    def test_cap_100_drops_oldest(self):
        p = pj.RecentProjector()
        for i in range(105):
            p.fold("d1", ev(i, i))
        v = p.value_for("d1")
        self.assertEqual(len(v["events"]), 100)
        self.assertEqual(v["events"][0]["event_id"], "e104")
        self.assertEqual(v["events"][-1]["event_id"], "e5")

    def test_duplicate_event_id_ignored(self):
        p = pj.RecentProjector()
        p.fold("d1", ev(1, 100))
        p.fold("d1", ev(1, 100))
        self.assertEqual(len(p.value_for("d1")["events"]), 1)

    def test_late_event_sorted_in_middle(self):
        p = pj.RecentProjector()
        for i in (1, 5):
            p.fold("d1", ev(i, i))
        p.fold("d1", ev(3, 3))  # late arrival, old ts
        v = p.value_for("d1")
        self.assertEqual([e["event_id"] for e in v["events"]],
                         ["e5", "e3", "e1"])

    def test_item_projection_drops_extra_fields(self):
        p = pj.RecentProjector()
        p.fold("d1", ev(1, 1))
        item = p.value_for("d1")["events"][0]
        self.assertNotIn("dimensions", item)
        self.assertNotIn("notify", item)
        self.assertEqual(set(item), set(pj.ITEM_FIELDS))

    def test_empty_device_value_none(self):
        self.assertIsNone(pj.RecentProjector().value_for("ghost"))


if __name__ == "__main__":
    unittest.main()
