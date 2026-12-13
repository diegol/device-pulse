INSERT INTO `alerts.events` (
  key_rule_id, key_device_id,
  event_id, rule_id, tenant_id, description, from_state, to_state, reason_code,
  evaluated_at, evaluation_start, evaluation_end,
  metric_name, period_seconds, dimensions, observed_value, sample_count,
  statistic, comparison, threshold, clear_threshold, evaluation_periods, missing_data, severity, notify
)
SELECT
  rule_id, device_id,
  CONCAT_WS('|', 'alert-transition-v2', rule_id, device_id,
    DATE_FORMAT(evaluation_start, 'yyyy-MM-dd HH:mm:ss.SSS'),
    DATE_FORMAT(evaluation_end, 'yyyy-MM-dd HH:mm:ss.SSS'), previous_state, alarm_state),
  rule_id, tenant_id, description, previous_state, alarm_state,
  CASE WHEN alarm_state = 'ALARM' THEN 'THRESHOLD_BREACHED' ELSE 'THRESHOLD_CLEARED' END,
  evaluated_at, evaluation_start, evaluation_end,
  metric_name, period_seconds, dimensions, observed_value, sample_count,
  statistic, comparison, CAST(threshold AS DOUBLE), clear_threshold, evaluation_periods, missing_data, severity, notify
FROM `phase2_alert_evaluations`
WHERE is_transition;
