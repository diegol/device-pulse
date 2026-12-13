provider "confluent" {
  cloud_api_key                 = var.confluent_cloud_api_key
  cloud_api_secret              = var.confluent_cloud_api_secret
  organization_id               = var.organization_id
  environment_id                = var.environment_id
  flink_compute_pool_id         = var.flink_compute_pool_id
  flink_principal_id            = var.service_account_id
  flink_rest_endpoint           = var.flink_rest_endpoint
  flink_api_key                 = var.flink_api_key
  flink_api_secret              = var.flink_api_secret
}

# Phase 8 (device-diagnosis-agent + diagnosis-evidence-mcp): the Flink-side
# diagnosis resources — RTCE connection, MCP-bound model, and the two
# continuous statements. Canonical docs:
#   docs-home capabilities/device-diagnosis-agent/{spec.md,adr/,sql/}
#   docs-home capabilities/diagnosis-evidence-mcp/{spec.md,adr/,sql/}
#
# History: all four objects were created via the Flink REST API during
# bring-up (statements diagnosis-rtce-connection-create,
# diagnosis-model-create-v3, diagnosis-pipeline, diagnosis-device-dedupe)
# and verified end-to-end on env-61o2gj. The import blocks below adopt the
# three INSERT/DDL statements into this state; the CREATE CONNECTION
# statement is short-lived (connection is a catalog object, not a running
# statement) so it is managed here for redeploys but not imported.

locals {
  sql_dir = "${path.module}/../../../sql"
  statement_properties = {
    "sql.current-catalog"          = var.catalog_name
    "sql.current-database"         = var.database_name
    "sql.local-time-zone"          = "UTC"
    "sql.tables.scan.idle-timeout" = "60 s"
  }
  rtce_endpoint = "https://mcp.us-east-1.aws.confluent.cloud/mcp/v1/context-engine/organizations/${var.organization_id}/environments/${var.environment_id}/kafka-clusters/${var.kafka_cluster_id}"

  connection_sql = trimsuffix(trimspace(replace(
    replace(
      replace(file("${local.sql_dir}/rtce-connection.sql"), "<org_id>", var.organization_id),
      "<env_id>", var.environment_id),
    "<lkc_id>", var.kafka_cluster_id)), ";")
}

# Dedicated service account for the connection (docs-home ADR-0002 wants a
# scoped identity, not the operator's personal/global key). The live
# connection currently embeds the manually issued global-scope key passed
# via var.rtce_connection_api_key; swap it for this SA's key once LT-scoped
# RBAC for the SA is confirmed (CloudClusterAdmin is the fallback scope
# the RTCE endpoint accepted during bring-up).
resource "confluent_service_account" "diagnosis_rtce" {
  display_name = "diagnosis-rtce"
  description  = "Scoped identity for the diagnosis_rtce MCP connection (Phase 8)"
}

resource "confluent_api_key" "diagnosis_rtce" {
  display_name = "diagnosis-rtce-global"
  description  = "Global-scope key for diagnosis_rtce — RTCE MCP rejects cloud/cluster-scoped keys (404)"

  owner {
    id          = confluent_service_account.diagnosis_rtce.id
    api_version = confluent_service_account.diagnosis_rtce.api_version
    kind        = confluent_service_account.diagnosis_rtce.kind
  }
}

# NOTE: CREATE CONNECTION is deliberately NOT a confluent_flink_statement —
# CC redacts the api-key in the stored statement text, so Terraform would see
# perpetual drift and force a replacement every plan. Provision once via
# Flink REST with sql/rtce-connection.sql (already live as
# `diagnosis_rtce`); local.connection_sql is kept to regenerate the same DDL.

resource "confluent_flink_statement" "model" {
  statement_name = "diagnosis-model-create"
  statement      = trimsuffix(trimspace(file("${local.sql_dir}/diagnosis-model.sql")), ";")
  properties     = local.statement_properties
  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_flink_statement" "pipeline" {
  statement_name = "diagnosis-pipeline"
  statement      = trimsuffix(trimspace(file("${local.sql_dir}/diagnosis-pipeline.sql")), ";")
  properties     = local.statement_properties
  stopped        = var.statements_stopped["pipeline"]
  depends_on     = [confluent_flink_statement.model]
  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_flink_statement" "dedupe" {
  statement_name = "diagnosis-device-dedupe"
  statement      = trimsuffix(trimspace(file("${local.sql_dir}/diagnosis-device-dedupe.sql")), ";")
  properties     = local.statement_properties
  stopped        = var.statements_stopped["dedupe"]
  depends_on     = [confluent_flink_statement.pipeline]
  lifecycle {
    prevent_destroy = true
  }
}

# Adopt the two live REST-created continuous statements. Import id:
# <env>/<statement-name>. The one-shot DDL executors (connection, model)
# are NOT imported — a fresh Terraform statement re-runs the idempotent
# DDL (IF NOT EXISTS) and completes; adopting their historical names
# would force a name-mismatch replacement. Remove import blocks after
# the first successful apply.
import {
  to = confluent_flink_statement.pipeline
  id = "diagnosis-pipeline"
}

import {
  to = confluent_flink_statement.dedupe
  id = "diagnosis-device-dedupe"
}
