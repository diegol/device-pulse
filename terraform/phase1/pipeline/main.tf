provider "confluent" {
  organization_id               = var.organization_id
  environment_id                = var.environment_id
  flink_compute_pool_id         = var.flink_compute_pool_id
  flink_principal_id            = var.service_account_id
  flink_rest_endpoint           = var.flink_rest_endpoint
  flink_api_key                 = var.flink_api_key
  flink_api_secret              = var.flink_api_secret
  schema_registry_id            = var.schema_registry_cluster_id
  schema_registry_rest_endpoint = var.schema_registry_rest_endpoint
  schema_registry_api_key       = var.schema_registry_api_key
  schema_registry_api_secret    = var.schema_registry_api_secret
}

locals {
  sql_dir = "${path.module}/../../../archive/phase1/sql"
  statement_properties = {
    "sql.current-catalog"          = var.catalog_name
    "sql.current-database"         = var.database_name
    "sql.local-time-zone"          = "UTC"
    "sql.tables.scan.idle-timeout" = "60 s"
  }
}

resource "confluent_schema" "aggregated" {
  for_each     = toset(["key", "value"])
  subject_name = "metrics.aggregated-${each.key}"
  format       = "AVRO"
  schema       = file("${path.module}/../../../schemas/metrics.aggregated-${each.key}.avsc")
  hard_delete  = false

  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_subject_config" "aggregated" {
  for_each            = confluent_schema.aggregated
  subject_name        = each.value.subject_name
  compatibility_level = "BACKWARD"

  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_flink_statement" "source_startup" {
  count          = var.enable_statements ? 1 : 0
  statement_name = "phase1-source-startup-v1"
  statement      = file("${local.sql_dir}/source-startup.sql")
  properties     = local.statement_properties

  lifecycle {
    prevent_destroy = true
    precondition {
      condition     = var.mappings_reviewed
      error_message = "Review live source/sink schemas, key_ field mapping, and latest-offset startup before enabling statements."
    }
  }
}

resource "confluent_flink_statement" "source_watermark" {
  count          = var.enable_statements ? 1 : 0
  statement_name = "phase1-source-watermark-v1"
  statement      = file("${local.sql_dir}/source-watermark.sql")
  properties     = local.statement_properties
  depends_on     = [confluent_flink_statement.source_startup]

  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_flink_statement" "sink_format" {
  count          = var.enable_statements ? 1 : 0
  statement_name = "phase1-sink-format-v1"
  statement      = file("${local.sql_dir}/sink-format.sql")
  properties     = local.statement_properties
  depends_on = [
    confluent_subject_config.aggregated,
    confluent_flink_statement.source_watermark
  ]

  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_flink_statement" "aggregate" {
  count          = var.enable_statements && var.start_aggregation ? 1 : 0
  statement_name = "aggregate-device-app-1m"
  stopped        = var.aggregation_stopped
  statement      = file("${local.sql_dir}/aggregate-device-app-1m.sql")
  properties     = local.statement_properties
  depends_on     = [confluent_flink_statement.sink_format]

  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_flink_statement" "late_proof" {
  count          = var.enable_statements && var.enable_late_proof ? 1 : 0
  statement_name = "phase1-aggregate-with-late-proof-v1"
  stopped        = var.late_proof_stopped
  statement      = file("${local.sql_dir}/aggregate-and-route-late-candidate.sql")
  properties     = local.statement_properties
  depends_on     = [confluent_flink_statement.sink_format]

  lifecycle {
    prevent_destroy = true
    precondition {
      condition     = var.mappings_reviewed && var.start_aggregation && (var.aggregation_stopped || var.late_proof_stopped)
      error_message = "Retain reviewed writer resources and stop either the base or the proof before running the other."
    }
  }
}
