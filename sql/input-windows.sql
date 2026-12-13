CREATE VIEW IF NOT EXISTS `phase2_input_windows` AS
WITH candidates AS (
  SELECT
    window_end AS event_time, window_start AS evaluation_start, window_end AS evaluation_end,
    metric_name, key_device_id AS device_id, key_device_type AS device_type,
    key_site_tag AS site_tag, `value` AS observed_value, sample_count,
    CASE metric_name
      WHEN 't-1-cpu-avg-1-min' THEN 't-1-cpu-avg-greater-90-1-min'
      WHEN 't-1-memory-avg-1-min' THEN 't-1-memory-avg-greater-85-1-min'
      ELSE 't-1-disk_space_used-avg-greater-95-1-min'
    END AS rule_id,
    CASE WHEN COALESCE(
      key_metric_name = metric_name AND key_period_seconds = 60 AND period_seconds = 60
      AND key_tenant_id = 't-1' AND key_app = 'pos-service'
      AND CHAR_LENGTH(TRIM(key_device_id)) > 0 AND POSITION('|' IN key_device_id) = 0
      AND CHAR_LENGTH(TRIM(key_device_type)) > 0 AND CHAR_LENGTH(TRIM(key_site_tag)) > 0
      AND unit = 'percent' AND statistic = 'avg' AND `value` BETWEEN 0.0 AND 100.0
      AND metric_name = CONCAT('t-1-', source_metric_name, '-avg-1-min')
      AND source_metric_name IN ('cpu', 'memory', 'disk_space_used')
      AND window_end = window_start + INTERVAL '1' MINUTE
      AND window_start = FLOOR(window_start TO MINUTE)
      AND CARDINALITY(dimensions) = 5
      AND dimensions['tenant_id'] = key_tenant_id AND dimensions['device_id'] = key_device_id
      AND dimensions['device_type'] = key_device_type AND dimensions['site_tag'] = key_site_tag
      AND dimensions['app'] = key_app,
      FALSE) THEN 1 ELSE 0 END AS input_valid
  FROM `metrics.aggregated.scalar`
  WHERE metric_name IN ('t-1-cpu-avg-1-min', 't-1-memory-avg-1-min', 't-1-disk_space_used-avg-1-min')
    AND `value` IS NOT NULL AND sample_count > 0
)
SELECT
  window_time AS event_time, evaluation_start, evaluation_end, metric_name, device_id, rule_id,
  MIN(device_type) AS device_type, MIN(site_tag) AS site_tag,
  MIN(observed_value) AS observed_value, MIN(sample_count) AS sample_count,
  MIN(input_valid) AS input_valid,
  COUNT(DISTINCT JSON_OBJECT(
    'value' VALUE CAST(observed_value AS STRING), 'sample_count' VALUE sample_count,
    'device_type' VALUE device_type, 'site_tag' VALUE site_tag
  )) AS variant_count,
  COUNT(*) AS record_count
FROM TABLE(TUMBLE(TABLE candidates, DESCRIPTOR(event_time), INTERVAL '1' SECOND))
GROUP BY window_start, window_end, window_time, evaluation_start, evaluation_end,
  metric_name, device_id, rule_id;
