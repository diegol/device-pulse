CREATE VIEW `phase2_alert_evaluations` AS
WITH selected AS (
  SELECT event_time, evaluation_start, evaluation_end, metric_name, device_id,
    observed_value, sample_count, rule_id,
    't-1' AS tenant_id,
    CASE metric_name
      WHEN 't-1-cpu-avg-1-min' THEN 90.0
      WHEN 't-1-memory-avg-1-min' THEN 85.0
      ELSE 95.0
    END AS threshold,
    CASE metric_name
      WHEN 't-1-cpu-avg-1-min' THEN 'CPU 60-second average above 90 percent; clears at or below 90.'
      WHEN 't-1-memory-avg-1-min' THEN 'Memory 60-second average above 85 percent; clears at or below 85.'
      ELSE 'Disk space used 60-second average above 95 percent; clears at or below 95.'
    END AS description,
    MAP['tenant_id', 't-1', 'device_id', device_id, 'device_type', device_type,
        'site_tag', site_tag, 'app', 'pos-service'] AS dimensions
  FROM `phase2_input_windows`
  WHERE input_valid = 1 AND variant_count = 1
), evaluated AS (
  SELECT *, CASE WHEN observed_value > threshold THEN 'ALARM' ELSE 'OK' END AS alarm_state
  FROM selected
), previous_states AS (
  SELECT *, LAG(alarm_state, 1, 'INSUFFICIENT_DATA') OVER same_alarm AS previous_state
  FROM evaluated
  WINDOW same_alarm AS (
    PARTITION BY rule_id, device_id ORDER BY event_time
  )
)
SELECT *, CURRENT_TIMESTAMP AS evaluated_at,
  alarm_state <> previous_state AS is_transition,
  60 AS period_seconds, 'avg' AS statistic, '>' AS comparison,
  CAST(NULL AS DOUBLE) AS clear_threshold, 1 AS evaluation_periods,
  'ignore' AS missing_data, 'warning' AS severity,
  ARRAY_REMOVE(ARRAY[''], '') AS notify
FROM previous_states;
