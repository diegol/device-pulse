import json
import re
import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_actual_case_and_lag_query_matches_reference(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    from phase2_model import THRESHOLDS, evaluate, scalar_record

    records = [scalar_record(metric, device, minute, value)
               for device in ("one", "two") for metric, threshold in THRESHOLDS.items()
               for minute, value in enumerate([threshold, threshold + 1, threshold + 2, None, threshold - 1])]
    sql = (ROOT / "sql/phase2/alert-evaluations.sql").read_text()
    sql = re.sub(r"MAP\[(.*?)\]", r"json_object(\1)", sql, flags=re.DOTALL)
    sql = sql.replace("ARRAY_REMOVE(ARRAY[''], '')", "'[]'")
    with sqlite3.connect(":memory:") as database:
        database.row_factory = sqlite3.Row
        database.execute("""CREATE TABLE phase2_input_windows (
          event_time INTEGER, evaluation_start INTEGER, evaluation_end INTEGER,
          metric_name TEXT, device_id TEXT, observed_value REAL, sample_count INTEGER,
          rule_id TEXT, device_type TEXT, site_tag TEXT, input_valid INTEGER, variant_count INTEGER
        )""")
        for key, value in reversed(records):
            if value["value"] is None:
                continue
            metric = value["source_metric_name"]
            database.execute("INSERT INTO phase2_input_windows VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                             (value["window_end"] + 999, value["window_start"], value["window_end"],
                              value["metric_name"], key["device_id"], value["value"], value["sample_count"],
                              f"t-1-{metric}-avg-greater-{THRESHOLDS[metric]}-1-min", "opt", "outdoor", 1, 1))
        database.execute(sql)
        result = [dict(row) for row in database.execute("SELECT * FROM phase2_alert_evaluations")]
    states, events, rejected = evaluate(records)
    assert rejected == []
    def project(rows):
        return sorted((r["rule_id"], json.loads(r["dimensions"])["device_id"], r["evaluation_end"],
                       r["alarm_state"], r["observed_value"], r["threshold"], r["description"]) for r in rows)
    expected = sorted((r["rule_id"], r["dimensions"]["device_id"], r["evaluation_end"], r["state"],
                       r["observed_value"], r["threshold"], r["description"]) for r in states)
    assert project(result) == expected
    assert sorted((r["rule_id"], r["device_id"], r["evaluation_end"], r["previous_state"], r["alarm_state"])
                  for r in result if r["is_transition"]) == sorted(
                      (r["rule_id"], r["dimensions"]["device_id"], r["evaluation_end"], r["from_state"], r["to_state"])
                      for r in events)


def test_explain_expands_views_without_creating_them(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    from phase2_explain import queries

    statements = queries("v3", sinks_only=True)
    assert set(statements) == {f"phase2-explain-{name}-v3" for name in ("state", "events", "rejections")}
    for query in statements.values():
        assert query.startswith("EXPLAIN INSERT INTO")
        assert "CREATE VIEW" not in query
        assert "`phase2_alert_evaluations`" not in query and "`phase2_input_windows`" not in query
        assert "FROM `metrics.aggregated.scalar`" in query
