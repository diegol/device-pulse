INSERT INTO `alerts.evaluation-rejections` (
  metric_name, device_id, rule_id,
  evaluation_start, evaluation_end, reason_code, record_count, recorded_at
)
SELECT metric_name, device_id, rule_id,
  evaluation_start, evaluation_end,
  CASE WHEN input_valid = 0 THEN 'INVALID_INPUT' ELSE 'CONFLICTING_WINDOW' END,
  record_count, CURRENT_TIMESTAMP
FROM `phase2_input_windows`
WHERE input_valid = 0 OR variant_count <> 1;
