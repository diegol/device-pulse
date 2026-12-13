INSERT INTO `diagnostics.device`
  (device_id, diagnosis_id, trigger_event_id, rule_id, transition,
   diagnosed_at, probable_cause, confidence, recommended_action,
   matched_runbook_ids, runbook_actions, document_links, model_version)
SELECT
  device_id,
  diagnosis_id,
  trigger_event_id,
  rule_id,
  transition,
  diagnosed_at,
  probable_cause,
  confidence,
  recommended_action,
  matched_runbook_ids,
  runbook_actions,
  document_links,
  model_version
FROM (SELECT *,
        ROW_NUMBER() OVER (PARTITION BY device_id
                           ORDER BY diagnosed_at DESC) AS rn
      FROM `diagnostics.events`)
WHERE rn = 1;