-- Diagnosis model resource — one-time DDL, deployed by Terraform as a
-- confluent_flink_statement (ADR-0005). Not consumer-issued, not a
-- hand-run script.
-- Phase-5 form live-verified by phase5-diagnosis-proof-v3-e2e on AWS
-- us-east-1; the mcp.connection + current system prompt below are not yet
-- live-verified (needs the diagnosis_rtce connection deployed).
--
-- Related docs:
--   ../adr/0001-confluent-hosted-llm-for-diagnosis-inference.md — why managed
--     inference (provider='confluent', keyless) over BYOK connections
--   ../adr/0002-rtce-mcp-tools-for-model-initiated-evidence-fetches.md — the
--     mcp.connection fetch path and served-set table
--   ../adr/0003-two-part-prompt-fixed-system-prompt-on-the-model-resource-serialized-bundle-as-the-user-message.md
--     — the prompt contract (this system prompt + the EVIDENCE user message)
--   ../adr/0005-flink-resources-model-connection-deployed-via-terraform-confluent-flink-statement.md
--     — Terraform-owned deployment of this DDL
--   ../../diagnosis-evidence-mcp/sql/rtce-connection.sql — the `diagnosis_rtce`
--     CONNECTION this model's `mcp.connection` references: RTCE tool access
--     over Lightning Tables (evidence fetched mid-reasoning)
--   ./diagnosis-pipeline.sql — the streaming statement calling ML_PREDICT on it

-- provider='confluent' = Managed Model Inference on the compute pool's cloud
-- provider (Bedrock-hosted Claude on AWS); no provider API key — credentials
-- are the Flink REST FLINK_API_KEY/SECRET.
CREATE MODEL IF NOT EXISTS `diagnosis_llm`
INPUT (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider'                    = 'confluent',
  'task'                        = 'text_generation',
  'confluent.model'             = 'anthropic.claude-sonnet-4-6',
  'confluent.system_prompt'     = 'You are an advisory device-diagnosis assistant. Each run starts with one alert transition; the user message carries the trigger record (including its rule_id and device_id), e.g. {"trigger": {"rule_id": "t-1-disk_space_used-avg-greater-95-1-min", "device_id": "p2raw-b9007d19d1e2-case", "metric_name": "disk_space_used", "to_state": "ALARM"}, "tenant_id": "t-1"}. Use your MCP tools (listTopics, getMetadata, queryData) to fetch whatever evidence helps: device.state for the latest reading per metric, device.connectivity for CONNECTED/SILENT status and last contact, alerts.state for the current alarm snapshot per rule and device, alerts.recent for the last ~100 transitions on the device (newest first), and runbooks for operational guidance keyed by runbook_id — query runbooks by the trigger''s rule_id to find applicable guidance. Then respond with one JSON object and nothing else, with seven keys: probable_cause (string), confidence ("high", "medium", or "low"), evidence (short strings citing what you found), recommended_action (advisory only, never machine truth), matched_runbook_ids (array of runbook_id strings you judged applicable to this trigger — empty array if none), runbook_actions (the recommended_actions arrays of exactly those matched runbooks, flattened in order, deduplicated — copy verbatim, never invent), and document_links (the document_links arrays of those same runbooks, same rules). Example: {"probable_cause": "Disk volume exhaustion", "confidence": "high", "evidence": ["disk_space_used 97% on device.state", "cpu and memory rules also in ALARM on alerts.state"], "recommended_action": "Advisory: investigate volume growth and retention jobs per the disk-capacity runbook", "matched_runbook_ids": ["rb-disk-001"], "runbook_actions": ["Confirm current disk usage via device.state", "Identify large consumers: logs, temp files, core dumps"], "document_links": []}.',
  'confluent.params.max_tokens' = '4096',  -- verified on env-61o2gj: the tool-call
                                          -- transcript + final JSON exceeds 1024
  'mcp.connection'              = 'diagnosis_rtce'  -- RTCE tool surface;
  -- connection owned by ../../diagnosis-evidence-mcp/sql/rtce-connection.sql
);
