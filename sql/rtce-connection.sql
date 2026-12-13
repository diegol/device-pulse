-- RTCE MCP connection for diagnosis — CREATE CONNECTION DDL.
-- Deployed by Terraform confluent_flink_statement (docs-home ADR-0005).
-- <rtce_api_key> is substituted from var.rtce_connection_api_key at plan
-- time so the secret never sits in this file.
CREATE CONNECTION IF NOT EXISTS `diagnosis_rtce`
WITH (
  'type'           = 'mcp_server',
  'endpoint'       = 'https://mcp.us-east-1.aws.confluent.cloud/mcp/v1/context-engine/organizations/<org_id>/environments/<env_id>/kafka-clusters/<lkc_id>',
  'api-key'        = '<rtce_api_key>',
  'transport-type' = 'streamable_http'
);
