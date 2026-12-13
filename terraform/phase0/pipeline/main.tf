provider "confluent" {
  # Cloud-level auth via CONFLUENT_CLOUD_API_KEY/SECRET env vars.
  # Cluster-level calls use the per-resource credentials blocks below.
}

# Topic catalog per cross-cutting ADR-0002 (<domain>.<entity>[.<variant>],
# topic classes with prescribed partitions/retention/cleanup). Add topics
# here — not via ad-hoc CLI — and map each to a class; a genuinely new
# class needs an ADR revision first.

locals {
  topics = {
    # Raw/ingest: 12 partitions, 7-day retention, delete
    "telemetry.raw" = {
      partitions = 12
      config     = { "retention.ms" = "604800000", "cleanup.policy" = "delete" }
    }
    # Validated: 12 partitions, 3-day retention
    "telemetry.validated" = {
      partitions = 12
      config     = { "retention.ms" = "259200000", "cleanup.policy" = "delete" }
    }
    # Aggregated: 12 partitions, 24h retention — single topic for all
    # windows; window is carried in the record (window_start/window_end)
    "metrics.aggregated" = {
      partitions = 12
      config     = { "retention.ms" = "86400000", "cleanup.policy" = "delete" }
    }
    "metrics.aggregated.scalar" = {
      partitions = 12
      config     = { "retention.ms" = "86400000", "cleanup.policy" = "delete" }
    }
    "alerts.evaluation-rejections" = {
      partitions = 6
      config     = { "retention.ms" = "2592000000", "cleanup.policy" = "delete" }
    }
    # Late/DLQ: 6 partitions, 14-day retention
    "telemetry.late" = {
      partitions = 6
      config     = { "retention.ms" = "1209600000", "cleanup.policy" = "delete" }
    }
    "telemetry.dlq" = {
      partitions = 6
      config     = { "retention.ms" = "1209600000", "cleanup.policy" = "delete" }
    }
    # State/config (compacted): 6 partitions, infinite retention
    "device.state" = {
      partitions = 6
      config     = { "cleanup.policy" = "compact" }
    }
    "alerts.rules" = {
      partitions = 6
      config     = { "cleanup.policy" = "compact" }
    }
    "alerts.state" = {
      partitions = 6
      config     = { "cleanup.policy" = "compact" }
    }
    # Materialized per-device recent-event list (evaluator ADR-0007)
    "alerts.recent" = {
      partitions = 6
      config     = { "cleanup.policy" = "compact" }
    }
    "aggregation.config" = {
      partitions = 6
      config     = { "cleanup.policy" = "compact" }
    }
    # Events: 6 partitions, 30-day retention
    "alerts.events" = {
      partitions = 6
      config     = { "retention.ms" = "2592000000", "cleanup.policy" = "delete" }
    }
    "aggregation.reconcile.events" = {
      partitions = 6
      config     = { "retention.ms" = "2592000000", "cleanup.policy" = "delete" }
    }
  }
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

# Schema subjects per cross-cutting ADR-0003 (schema management strategy):
# .avsc files in the repo, applied via Terraform; producers run
# auto.register.schemas=false. TopicNameStrategy → "<topic>-value".
resource "confluent_schema" "telemetry_raw_value" {
  schema_registry_cluster {
    id = var.schema_registry_cluster_id
  }

  rest_endpoint = var.schema_registry_rest_endpoint

  credentials {
    key    = var.schema_registry_api_key
    secret = var.schema_registry_api_secret
  }

  subject_name = "telemetry.raw-value"
  format       = "AVRO"
  schema       = file("${path.module}/../../../telemetry-load-simulator/schemas/telemetry_metric.avsc")
}

resource "confluent_schema" "telemetry_validated_value" {
  schema_registry_cluster {
    id = var.schema_registry_cluster_id
  }

  rest_endpoint = var.schema_registry_rest_endpoint

  credentials {
    key    = var.schema_registry_api_key
    secret = var.schema_registry_api_secret
  }

  subject_name = "telemetry.validated-value"
  format       = "AVRO"
  # Phase 0: validated envelope = raw envelope (enrichment fields already on it).
  schema = file("${path.module}/../../../telemetry-load-simulator/schemas/telemetry_metric.avsc")
}

# Phase 3: device.state compacted latest-readings snapshot subjects
# (capabilities/telemetry-ingest-validator/contracts/device-state.md).
resource "confluent_schema" "device_state_key" {
  schema_registry_cluster {
    id = var.schema_registry_cluster_id
  }

  rest_endpoint = var.schema_registry_rest_endpoint

  credentials {
    key    = var.schema_registry_api_key
    secret = var.schema_registry_api_secret
  }

  subject_name = "device.state-key"
  format       = "AVRO"
  schema       = file("${path.module}/../../../schemas/device.state-key.avsc")

  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_schema" "device_state_value" {
  schema_registry_cluster {
    id = var.schema_registry_cluster_id
  }

  rest_endpoint = var.schema_registry_rest_endpoint

  credentials {
    key    = var.schema_registry_api_key
    secret = var.schema_registry_api_secret
  }

  subject_name = "device.state-value"
  format       = "AVRO"
  schema       = file("${path.module}/../../../schemas/device.state-value.avsc")

  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_subject_config" "device_state_key" {
  schema_registry_cluster {
    id = var.schema_registry_cluster_id
  }

  rest_endpoint = var.schema_registry_rest_endpoint

  credentials {
    key    = var.schema_registry_api_key
    secret = var.schema_registry_api_secret
  }

  subject_name        = confluent_schema.device_state_key.subject_name
  compatibility_level = "BACKWARD"

  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_subject_config" "device_state_value" {
  schema_registry_cluster {
    id = var.schema_registry_cluster_id
  }

  rest_endpoint = var.schema_registry_rest_endpoint

  credentials {
    key    = var.schema_registry_api_key
    secret = var.schema_registry_api_secret
  }

  subject_name        = confluent_schema.device_state_value.subject_name
  compatibility_level = "BACKWARD"

  lifecycle {
    prevent_destroy = true
  }
}
