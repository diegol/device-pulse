from datetime import datetime, timezone

import pytest

from ingest_validator.validator import DedupeWindow, Route, route

NOW = 1_800_000_000_000


def event(**updates):
    return dict(event_id="p1", device_id="dev-1", tenant_id="t-1", seq=0,
                device_type="opt", site_tag="outdoor", labels={"app": "pos-service"},
                ts_device=NOW, metric_name="memory", metric_value=60.0,
                unit="percent") | updates


def verdict(**updates):
    return route(event(**updates), lateness_ms=300_000,
                 dedupe=DedupeWindow(), now_ms=NOW)


@pytest.mark.parametrize("app", [None, "", " ", "\t"])
def test_app_required(app):
    actual = verdict(labels={} if app is None else {"app": app})
    assert actual.route is Route.DLQ
    assert actual.error["code"] == "APP_REQUIRED"


@pytest.mark.parametrize("field", ["tenant_id", "device_id", "device_type", "site_tag"])
@pytest.mark.parametrize("value", [None, "", " "])
def test_key_dimensions_required(field, value):
    actual = verdict(**{field: value})
    assert actual.route is Route.DLQ
    assert field in actual.error["message"]


@pytest.mark.parametrize("unit", ["bytes", "fraction", "Percent", "percent "])
def test_units_not_converted(unit):
    assert verdict(unit=unit).error["code"] == "UNIT_MISMATCH"


@pytest.mark.parametrize("value", [-0.001, 100.001, float("inf"), float("nan"), True])
def test_invalid_percentage(value):
    assert verdict(metric_value=value).route is Route.DLQ


@pytest.mark.parametrize("value", [0.0, 100.0])
def test_inclusive_range(value):
    assert verdict(metric_value=value).route is Route.VALIDATED


@pytest.mark.parametrize("delta,expected", [(30_000, Route.VALIDATED),
                                            (30_001, Route.DLQ),
                                            (-300_000, Route.VALIDATED),
                                            (-300_001, Route.LATE)])
def test_timestamp_boundaries(delta, expected):
    actual = verdict(ts_device=NOW + delta)
    assert actual.route is expected
    if delta == 30_001:
        assert actual.error["code"] == "FUTURE_TIMESTAMP"


def test_datetime_timestamp_boundary():
    ts = datetime.fromtimestamp((NOW + 30_001) / 1000, timezone.utc)
    assert verdict(ts_device=ts).error["code"] == "FUTURE_TIMESTAMP"


def test_unrelated_metric_has_own_app_unit_range_policy():
    assert verdict(metric_name="temperature", labels={}, unit="celsius",
                   metric_value=120.0, site_tag=None).route is Route.VALIDATED


def test_rejection_does_not_poison_dedupe():
    dedupe = DedupeWindow()
    assert route(event(labels={}), dedupe=dedupe, now_ms=NOW).route is Route.DLQ
    assert route(event(), dedupe=dedupe, now_ms=NOW).route is Route.VALIDATED
