INSERT INTO `alerts.state` (
  key_rule_id, key_device_id,
  rule_id, description, state, updated_at, evaluation_start, evaluation_end,
  metric_name, period_seconds, dimensions, observed_value, sample_count,
  statistic, comparison, threshold, clear_threshold, evaluation_periods, missing_data, severity
)
SELECT
  rule_id, device_id,
  rule_id, description, alarm_state, evaluated_at, evaluation_start, evaluation_end,
  metric_name, period_seconds, dimensions, observed_value, sample_count,
  statistic, comparison, CAST(threshold AS DOUBLE), clear_threshold, evaluation_periods, missing_data, severity
FROM `phase2_alert_evaluations`;
