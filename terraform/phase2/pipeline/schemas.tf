locals {
  schema_subjects = toset([
    "metrics.aggregated.scalar-key", "metrics.aggregated.scalar-value",
    "alerts.state-key", "alerts.state-value", "alerts.events-key", "alerts.events-value",
    "alerts.recent-key", "alerts.recent-value",
    "alerts.evaluation-rejections-key", "alerts.evaluation-rejections-value"
  ])
}

resource "confluent_schema" "phase2" {
  for_each     = local.schema_subjects
  subject_name = each.value
  format       = "AVRO"
  schema       = file("${path.module}/../../../schemas/${each.value}.avsc")
  hard_delete  = false
  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_subject_config" "phase2" {
  for_each            = confluent_schema.phase2
  subject_name        = each.value.subject_name
  compatibility_level = "BACKWARD"
  lifecycle {
    prevent_destroy = true
  }
}
