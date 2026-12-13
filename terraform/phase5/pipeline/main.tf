provider "confluent" {
  # Cloud-level auth via CONFLUENT_CLOUD_API_KEY/SECRET env vars.
  # Cluster-level calls use the per-resource credentials blocks below.
}

# Phase 5 (device-diagnosis-agent): advisory diagnosis output topics per
# capabilities/device-diagnosis-agent/contracts/diagnostics-{events,device}.md.
locals {
  topics = {
    # Append-only diagnosis audit: one record per alerts.events trigger —
    # delete policy, 30-day retention (matches alerts.events)
    "diagnostics.events" = {
      partitions = 6
      config     = { "retention.ms" = "2592000000", "cleanup.policy" = "delete" }
    }
    # Latest diagnosis per device: compacted, no age-based expiry
    "diagnostics.device" = {
      partitions = 6
      config     = { "cleanup.policy" = "compact" }
    }
  }

  schema_subjects = toset([
    "diagnostics.events-key", "diagnostics.events-value",
    "diagnostics.device-key", "diagnostics.device-value"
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

# Schema subjects per the diagnostics contracts: .avsc files in repo, applied
# via Terraform; the agent produces with auto.register.schemas=false.
# TopicNameStrategy → "<topic>-key"/"<topic>-value".
resource "confluent_schema" "phase5" {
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

resource "confluent_subject_config" "phase5" {
  for_each = confluent_schema.phase5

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
