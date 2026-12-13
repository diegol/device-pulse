INSERT INTO `diagnostics.events`
  (diagnosis_id, trigger_event_id, rule_id, device_id, metric_name,
   transition, evaluated_at, diagnosed_at, probable_cause, confidence,
   evidence, recommended_action, matched_runbook_ids, runbook_actions,
   document_links, evidence_sent, model_version, raw_output)
SELECT
  'diag-' || r.event_id                       AS diagnosis_id,
  r.event_id                                  AS trigger_event_id,
  r.rule_id,
  r.key_device_id                             AS device_id,
  r.metric_name,
  r.from_state || ' -> ' || r.to_state        AS transition,
  r.evaluated_at,
  CURRENT_TIMESTAMP                           AS diagnosed_at,
  COALESCE(JSON_VALUE(r.response_json, '$.probable_cause'),
           'PARSE_ERROR: see raw_output')     AS probable_cause,
  COALESCE(JSON_VALUE(r.response_json, '$.confidence'), '')  AS confidence,
  COALESCE(JSON_QUERY(r.response_json, 'lax $.evidence'
             RETURNING ARRAY<STRING>),
           ARRAY_REMOVE(CAST(ARRAY[''] AS ARRAY<STRING>), ''))    AS evidence,
  COALESCE(JSON_VALUE(r.response_json, '$.recommended_action'), '') AS recommended_action,
  COALESCE(JSON_QUERY(r.response_json, 'lax $.matched_runbook_ids'
             RETURNING ARRAY<STRING>),
           ARRAY_REMOVE(CAST(ARRAY[''] AS ARRAY<STRING>), ''))    AS matched_runbook_ids,
  COALESCE(JSON_QUERY(r.response_json, 'lax $.runbook_actions'
             RETURNING ARRAY<STRING>),
           ARRAY_REMOVE(CAST(ARRAY[''] AS ARRAY<STRING>), ''))    AS runbook_actions,
  COALESCE(JSON_QUERY(r.response_json, 'lax $.document_links'
             RETURNING ARRAY<STRING>),
           ARRAY_REMOVE(CAST(ARRAY[''] AS ARRAY<STRING>), ''))    AS document_links,
  r.prompt                                  AS evidence_sent,   -- the exact user message the model saw
  'anthropic.claude-sonnet-4-6'               AS model_version,
  r.response                                  AS raw_output
FROM (SELECT e.*, r.response,
             -- final answer is the ```json-fenced block after the
             -- tool-call transcript (see header); extract it for parsing
             REGEXP_EXTRACT(r.response, '(?s)```json\s*(\{.*\})\s*```', 1)
                                                  AS response_json
      FROM (SELECT
        *,
        'EVIDENCE:
' || JSON_OBJECT(
          'trigger' VALUE JSON_OBJECT(
            'event_id'      VALUE event_id,
            'rule_id'       VALUE rule_id,
            'device_id'     VALUE key_device_id,
            'metric_name'   VALUE metric_name,
            'from_state'    VALUE from_state,
            'to_state'      VALUE to_state,
            'evaluated_at'  VALUE evaluated_at),
          'tenant_id'       VALUE tenant_id)      AS prompt
      FROM `alerts.events`) e,
     LATERAL TABLE(ML_PREDICT('diagnosis_llm', e.prompt)) r) r;