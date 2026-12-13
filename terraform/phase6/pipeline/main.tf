provider "confluent" {
  # Cloud-level auth via CONFLUENT_CLOUD_API_KEY/SECRET env vars.
  # Cluster-level calls use the per-resource credentials blocks below.
}

# Phase 6 (pagerduty-connector): explicit failure path for undeliverable
# notification events — append-only audit, delete policy, 30-day retention.
locals {
  topics = {
    "alerts.delivery-failures" = {
      partitions = 6
      config     = { "retention.ms" = "2592000000", "cleanup.policy" = "delete" }
    }
  }

  schema_subjects = toset([
    "alerts.delivery-failures-key", "alerts.delivery-failures-value"
  ])
}

resource "confluent_kafka_topic" "this" {
  for_each = local.topics

  kafka_cluster {
    id = var.kafka_cluster_id
  }

  rest_endpoint = var.kafka_rest_endpoint

  credentials {
    key    = var.kafka_api_key
    secret = var.kafka_api_secret
  }

  topic_name       = each.key
  partitions_count = each.value.partitions
  config = merge(
    { "min.insync.replicas" = "2" },
    each.value.config,
  )
}

# Schema subjects for the failure path: .avsc files in repo, applied
# via Terraform; the agent produces with auto.register.schemas=false.
# TopicNameStrategy → "<topic>-key"/"<topic>-value".
resource "confluent_schema" "phase6" {
  for_each = local.schema_subjects

  schema_registry_cluster {
    id = var.schema_registry_cluster_id
  }

  rest_endpoint = var.schema_registry_rest_endpoint

  credentials {
    key    = var.schema_registry_api_key
    secret = var.schema_registry_api_secret
  }

  subject_name = each.value
  format       = "AVRO"
  schema       = file("${path.module}/../../../schemas/${each.value}.avsc")
  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_subject_config" "phase6" {
  for_each = confluent_schema.phase6

  schema_registry_cluster {
    id = var.schema_registry_cluster_id
  }

  rest_endpoint = var.schema_registry_rest_endpoint

  credentials {
    key    = var.schema_registry_api_key
    secret = var.schema_registry_api_secret
  }

  subject_name        = each.value.subject_name
  compatibility_level = "BACKWARD"
  lifecycle {
    prevent_destroy = true
  }
}
