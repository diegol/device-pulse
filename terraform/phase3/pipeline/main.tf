provider "confluent" {
  # Cloud-level auth via CONFLUENT_CLOUD_API_KEY/SECRET env vars.
  # Cluster-level calls use the per-resource credentials blocks below.
}

# Phase 3 (device-connectivity-monitor): connectivity state + transition-event
# topics per capabilities/device-connectivity-monitor/contracts/device-connectivity.md.
locals {
  topics = {
    # Latest connectivity per device: compacted, no age-based expiry
    "device.connectivity" = {
      partitions = 6
      config     = { "cleanup.policy" = "compact" }
    }
    # Transition audit stream: CONNECTED<->SILENT events
    "device.connectivity.events" = {
      partitions = 6
      config     = { "retention.ms" = "2592000000", "cleanup.policy" = "delete" }
    }
  }

  schema_subjects = toset([
    "device.connectivity-key", "device.connectivity-value",
    "device.connectivity.events-key", "device.connectivity.events-value"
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

resource "confluent_schema" "phase3" {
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

resource "confluent_subject_config" "phase3" {
  for_each = confluent_schema.phase3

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
