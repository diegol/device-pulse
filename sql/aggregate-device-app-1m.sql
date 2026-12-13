INSERT INTO `metrics.aggregated.scalar` (
  key_metric_name, key_period_seconds, key_tenant_id, key_device_id,
  key_device_type, key_site_tag, key_app,
  window_start, window_end, period_seconds, metric_name, source_metric_name,
  statistic, unit, dimensions, `value`, sample_count
)
WITH readings AS (
  SELECT ts_device, device_id, tenant_id, device_type, site_tag,
    labels['app'] AS app, metric_name, metric_value
  FROM `telemetry.validated`
  WHERE metric_name IN ('cpu', 'memory', 'disk_space_used')
    AND tenant_id = 't-1' AND labels['app'] = 'pos-service'
), aggregated AS (
  SELECT window_start, window_end, metric_name, device_id, tenant_id,
    device_type, site_tag, app, AVG(metric_value) AS observed_value, COUNT(*) AS sample_count
  FROM TABLE(TUMBLE(TABLE readings, DESCRIPTOR(ts_device), INTERVAL '1' MINUTE))
  GROUP BY window_start, window_end, metric_name, device_id, tenant_id, device_type, site_tag, app
)
SELECT
  CONCAT(tenant_id, '-', metric_name, '-avg-1-min'), 60, tenant_id, device_id,
  device_type, site_tag, app,
  CAST(window_start AS TIMESTAMP_LTZ(3)), CAST(window_end AS TIMESTAMP_LTZ(3)),
  60, CONCAT(tenant_id, '-', metric_name, '-avg-1-min'), metric_name,
  'avg', 'percent',
  MAP['tenant_id', tenant_id, 'device_id', device_id, 'device_type', device_type,
      'site_tag', site_tag, 'app', app],
  observed_value, sample_count
FROM aggregated;
