import io
import json
import struct
from pathlib import Path

import fastavro
import pytest

ROOT = Path(__file__).resolve().parents[3]
KEY_SCHEMA = json.loads((ROOT / "schemas/metrics.aggregated-key.avsc").read_text())
VALUE_SCHEMA = json.loads((ROOT / "schemas/metrics.aggregated-value.avsc").read_text())
KEY = dict(metric_name="memory", period_seconds=60, tenant_id="t-1", device_id="dev-123",
           device_type="opt", site_tag="outdoor", app="pos-service")


def encode(schema, record):
    out = io.BytesIO()
    fastavro.schemaless_writer(out, schema, record, strict=True)
    return out.getvalue()


def value():
    return dict(window_start=1_797_069_600_000, window_end=1_797_069_660_000,
                period_seconds=60, metric_name="memory", unit="percent",
                dimensions={k: KEY[k] for k in ("app", "device_id", "device_type", "site_tag", "tenant_id")},
                avg=60.0, min=50.0, max=70.0, sample_count=3, sum=None, percentiles={})


def test_flat_key_roundtrip_and_fixed_wire_fixture():
    payload = encode(KEY_SCHEMA, KEY)
    framed = b"\x00" + struct.pack(">I", 42) + payload
    assert framed.hex() == (
        "000000002a0c6d656d6f72797806742d310e6465762d313233066f7074"
        "0e6f7574646f6f7216706f732d73657276696365"
    )
    assert fastavro.schemaless_reader(io.BytesIO(framed[5:]), KEY_SCHEMA) == KEY


def test_value_roundtrip():
    original = value()
    decoded = fastavro.schemaless_reader(io.BytesIO(encode(VALUE_SCHEMA, original)), VALUE_SCHEMA)
    assert int(decoded["window_start"].timestamp() * 1000) == original["window_start"]
    assert int(decoded["window_end"].timestamp() * 1000) == original["window_end"]
    for key in original.keys() - {"window_start", "window_end"}:
        assert decoded[key] == original[key]


def test_dimension_map_order_does_not_affect_series_key():
    dimensions = value()["dimensions"]
    reordered = dict(reversed(list(dimensions.items())))
    a = KEY | dimensions
    b = KEY | reordered
    assert encode(KEY_SCHEMA, a) == encode(KEY_SCHEMA, b)


@pytest.mark.parametrize("field", list(KEY))
def test_required_key_fields_cannot_be_null(field):
    with pytest.raises((TypeError, ValueError)):
        encode(KEY_SCHEMA, KEY | {field: None})


@pytest.mark.parametrize("field", list(KEY))
def test_distinct_group_fields_change_key(field):
    replacement = 300 if field == "period_seconds" else KEY[field] + "-other"
    assert encode(KEY_SCHEMA, KEY) != encode(KEY_SCHEMA, KEY | {field: replacement})


def test_sink_projection_and_base_statistics_are_explicit():
    sql = (ROOT / "archive/phase1/sql/aggregate-device-app-1m.sql").read_text()
    columns = sql.split("(", 1)[1].split(")", 1)[0]
    actual = [c.strip().strip("`") for c in columns.split(",")]
    assert actual == ["key_" + f["name"] for f in KEY_SCHEMA["fields"]] + [f["name"] for f in VALUE_SCHEMA["fields"]]
    assert sql.index("INSERT INTO") < sql.index("WITH metric_readings")
    assert all(function in sql for function in ("AVG(metric_value)", "MIN(metric_value)", "MAX(metric_value)", "COUNT(*)"))
    assert "INTERVAL '1' MINUTE" in sql
    assert "SUM(metric_value)" not in sql
    assert "CAST(NULL AS DOUBLE)" in sql
    assert "MAP[]" not in sql
    assert "MAP_FROM_ARRAYS" in sql and "ARRAY_REMOVE" in sql


def test_cloud_sink_option_uses_vendor_enum():
    sql = (ROOT / "archive/phase1/sql/sink-format.sql").read_text()
    assert "'value.fields-include' = 'except-key'" in sql
    assert "EXCEPT_KEY" not in sql


def test_late_candidate_preserves_current_envelope_fields():
    envelope = json.loads((ROOT / "telemetry-load-simulator/schemas/telemetry_metric.avsc").read_text())
    sql = (ROOT / "archive/phase1/sql/aggregate-and-route-late-candidate.sql").read_text()
    original_type = sql.split("original_event ROW<", 1)[1].split("reason STRING", 1)[0]
    for field in envelope["fields"]:
        assert field["name"] + " " in original_type
    assert "observed_watermark IS NULL" in sql
    assert "59999, FLOOR(ts_device TO MINUTE)" in sql


def test_late_candidate_preserves_bigint_epoch_and_millisecond_precision():
    sql = (ROOT / "archive/phase1/sql/aggregate-and-route-late-candidate.sql").read_text()
    assert "TIMESTAMPDIFF(MILLISECOND" not in sql
    for timestamp in ("ts_device", "observed_watermark", "CURRENT_TIMESTAMP"):
        assert f"EXTRACT(EPOCH FROM {timestamp}) * CAST(1000 AS BIGINT)" in sql
        assert f"MOD(EXTRACT(MILLISECOND FROM {timestamp}), 1000)" in sql
    assert "EXTRACT(EPOCH FROM FLOOR(ts_device TO MINUTE)) * CAST(1000 AS BIGINT)" in sql
