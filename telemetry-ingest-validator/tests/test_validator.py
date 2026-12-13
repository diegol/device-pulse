import time

from ingest_validator.validator import (
    DedupeWindow, Route, dlq_record, late_record, route, validate,
)


def good_event(**kw):
    e = {
        "event_id": "e1", "device_id": "dev-1", "tenant_id": "t1",
        "ts_device": 1_000_000, "seq": 0,
        "metric_name": "cpu", "metric_value": 42.0, "unit": "percent",
        "device_type": "opt", "site_tag": "outdoor", "labels": {"app": "pos-service"},
    }
    e.update(kw)
    return e


def test_valid_event_routes_validated():
    v = route(good_event(), lateness_ms=10**12, dedupe=DedupeWindow(), now_ms=1_000_000)
    assert v.route is Route.VALIDATED


def test_missing_field_routes_dlq():
    e = good_event()
    del e["device_id"]
    v = validate(e)
    assert v.route is Route.DLQ and v.error["code"] == "MISSING_FIELD"


def test_missing_metric_name_routes_dlq():
    v = validate(good_event(metric_name=None))
    assert v.route is Route.DLQ and v.error["code"] == "MISSING_FIELD"


def test_nonfinite_value_routes_dlq():
    v = validate(good_event(metric_value=float("nan")))
    assert v.route is Route.DLQ and v.error["code"] == "VALUE_NOT_FINITE"


def test_late_event_routes_late():
    now = 10**6 + 60_000
    v = route(good_event(), lateness_ms=1000, dedupe=DedupeWindow(), now_ms=now)
    assert v.route is Route.LATE and v.lateness_ms == 60_000


def test_duplicate_event_id_dropped():
    d = DedupeWindow()
    assert route(good_event(), lateness_ms=10**12, dedupe=d, now_ms=1_000_000).route is Route.VALIDATED
    assert route(good_event(), lateness_ms=10**12, dedupe=d, now_ms=1_000_000).route is Route.DROP
    # same cycle, different metric record (different event_id) passes
    assert route(good_event(event_id="e2", seq=1, metric_name="memory"),
                 lateness_ms=10**12, dedupe=d, now_ms=1_000_000).route is Route.VALIDATED


def test_dedupe_window_evicts():
    d = DedupeWindow(size=3)
    for i in range(5):
        assert not d.is_dup(f"e{i}")
    assert not d.is_dup("e0")  # evicted — treated as new
    assert d.is_dup("e4")      # still in window


def test_dlq_record_wraps_verbatim():
    r = dlq_record(b"\x00raw-bytes", {"code": "X", "stage": "s", "message": "m"},
                   {"offset": 3})
    import base64
    assert base64.b64decode(r["original_b64"]) == b"\x00raw-bytes"
    assert r["error"]["code"] == "X"


def test_late_record_shape():
    v = route(good_event(), lateness_ms=1, dedupe=DedupeWindow(), now_ms=10**9)
    r = late_record(good_event(), v, {"offset": 1})
    assert r["source"] == "telemetry-ingest-validator"
    assert r["original"]["device_id"] == "dev-1"
    assert r["lateness_ms"] == v.lateness_ms


def test_datetime_ts_device_accepted():
    import datetime
    ts = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
    v = route(good_event(ts_device=ts), lateness_ms=10**15,
              dedupe=DedupeWindow(), now_ms=1_800_000_000_000)
    assert v.route is Route.VALIDATED


def test_now_defaults_to_wallclock():
    d = DedupeWindow()
    v = route(good_event(ts_device=int(time.time() * 1000)),
              lateness_ms=60_000, dedupe=d)
    assert v.route is Route.VALIDATED
