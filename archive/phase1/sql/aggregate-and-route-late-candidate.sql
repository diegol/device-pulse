EXECUTE STATEMENT SET
BEGIN
INSERT INTO `metrics.aggregated` (
  key_metric_name, key_period_seconds, key_tenant_id, key_device_id,
  key_device_type, key_site_tag, key_app,
  window_start, window_end, period_seconds, metric_name, unit, dimensions,
  `avg`, `min`, `max`, sample_count, `sum`, percentiles
)
WITH classified AS (
  SELECT event_id, device_id, tenant_id, site_id, site_tag, device_type,
         ts_device, seq, labels, conn, location, metric_name, metric_value, unit,
         CURRENT_WATERMARK(ts_device) AS observed_watermark
  FROM `telemetry.validated`
  WHERE metric_name IN ('memory', 'cpu', 'disk_space')
), metric_readings AS (
  SELECT ts_device, device_id, tenant_id, device_type, site_tag,
         labels['app'] AS app, metric_name, metric_value
  FROM classified
  WHERE observed_watermark IS NULL
     OR TIMESTAMPADD(MILLISECOND, 59999, FLOOR(ts_device TO MINUTE)) > observed_watermark
)
SELECT
  metric_name, 60, tenant_id, device_id, device_type, site_tag, app,
  CAST(window_start AS TIMESTAMP_LTZ(3)),
  CAST(window_end AS TIMESTAMP_LTZ(3)),
  60, metric_name, 'percent',
  MAP['app', app, 'device_id', device_id, 'device_type', device_type,
      'site_tag', site_tag, 'tenant_id', tenant_id],
  AVG(metric_value), MIN(metric_value), MAX(metric_value), COUNT(*),
  CAST(NULL AS DOUBLE),
  MAP_FROM_ARRAYS(
    ARRAY_REMOVE(ARRAY[''], ''),
    ARRAY_REMOVE(ARRAY[CAST(0 AS DOUBLE)], CAST(0 AS DOUBLE))
  )
FROM TABLE(TUMBLE(TABLE metric_readings, DESCRIPTOR(ts_device), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, metric_name, device_id, tenant_id,
         device_type, site_tag, app;

INSERT INTO `telemetry.late` (`key`, `val`)
WITH classified AS (
  SELECT event_id, device_id, tenant_id, site_id, site_tag, device_type,
         ts_device, seq, labels, conn, location, metric_name, metric_value, unit,
         CURRENT_WATERMARK(ts_device) AS observed_watermark
  FROM `telemetry.validated`
  WHERE metric_name IN ('memory', 'cpu', 'disk_space')
)
SELECT CAST(device_id AS BYTES),
  CAST(JSON_STRING(CAST(ROW(
    ROW(event_id, device_id, tenant_id, site_id, site_tag, device_type,
        EXTRACT(EPOCH FROM ts_device) * CAST(1000 AS BIGINT)
          + MOD(EXTRACT(MILLISECOND FROM ts_device), 1000),
        seq, labels, conn, location, metric_name, metric_value, unit),
    'WINDOW_CLOSED',
    EXTRACT(EPOCH FROM observed_watermark) * CAST(1000 AS BIGINT)
      + MOD(EXTRACT(MILLISECOND FROM observed_watermark), 1000)
      - EXTRACT(EPOCH FROM FLOOR(ts_device TO MINUTE)) * CAST(1000 AS BIGINT) - 59999,
    ROW('telemetry.validated',
        EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * CAST(1000 AS BIGINT)
          + MOD(EXTRACT(MILLISECOND FROM CURRENT_TIMESTAMP), 1000))
  ) AS ROW<
    original_event ROW<
      event_id STRING, device_id STRING, tenant_id STRING, site_id STRING,
      site_tag STRING, device_type STRING, ts_device BIGINT, seq BIGINT,
      labels MAP<STRING, STRING>, conn ROW<transport STRING, gateway STRING>,
      location ROW<lat DOUBLE, lon DOUBLE>,
      metric_name STRING, metric_value DOUBLE, unit STRING
    >,
    reason STRING, lateness_ms BIGINT,
    meta ROW<source_topic STRING, ts_ingest BIGINT>
  >)) AS BYTES)
FROM classified
WHERE observed_watermark IS NOT NULL
  AND TIMESTAMPADD(MILLISECOND, 59999, FLOOR(ts_device TO MINUTE)) <= observed_watermark;
END;
