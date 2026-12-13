INSERT INTO `metrics.aggregated` (
  key_metric_name, key_period_seconds, key_tenant_id, key_device_id,
  key_device_type, key_site_tag, key_app,
  window_start, window_end, period_seconds, metric_name, unit, dimensions,
  `avg`, `min`, `max`, sample_count, `sum`, percentiles
)
WITH metric_readings AS (
  SELECT ts_device, device_id, tenant_id, device_type, site_tag,
         labels['app'] AS app, metric_name, metric_value
  FROM `telemetry.validated`
  WHERE metric_name IN ('memory', 'cpu', 'disk_space')
)
SELECT
  metric_name, 60, tenant_id, device_id, device_type, site_tag, app,
  CAST(window_start AS TIMESTAMP_LTZ(3)),
  CAST(window_end AS TIMESTAMP_LTZ(3)),
  60, metric_name, 'percent',
  MAP['app', app, 'device_id', device_id, 'device_type', device_type,
      'site_tag', site_tag, 'tenant_id', tenant_id],
  AVG(metric_value), MIN(metric_value), MAX(metric_value),
  COUNT(*), CAST(NULL AS DOUBLE),
  MAP_FROM_ARRAYS(
    ARRAY_REMOVE(ARRAY[''], ''),
    ARRAY_REMOVE(ARRAY[CAST(0 AS DOUBLE)], CAST(0 AS DOUBLE))
  )
FROM TABLE(
  TUMBLE(TABLE metric_readings, DESCRIPTOR(ts_device), INTERVAL '1' MINUTE)
)
GROUP BY window_start, window_end, metric_name, device_id, tenant_id,
         device_type, site_tag, app;
