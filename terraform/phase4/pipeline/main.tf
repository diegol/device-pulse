provider "confluent" {
  # Cloud-level auth via CONFLUENT_CLOUD_API_KEY/SECRET env vars.
  # Cluster-level calls use the per-resource credentials blocks below.
}

# Phase 4 (runbook-ingestion): landing, normalized and quarantine topics per
# capabilities/runbook-ingestion/spec.md + ADR-0004 physical names, plus the
# Kafka-backed Connect worker-state topics the local runbook-load-simulator
# worker references (provisioned here, configured there).
locals {
  topics = {
    # CDC landing: retains native Debezium envelopes for replay evidence —
    # delete policy, 30-day retention
    "runbooks.cdc" = {
      partitions = 6
      config     = { "retention.ms" = "2592000000", "cleanup.policy" = "delete" }
    }
    # Normalized runbook library: compacted, latest runbook per runbook_id
    "runbooks" = {
      partitions = 6
      config     = { "cleanup.policy" = "compact" }
    }
    # Quarantine: rejected landing/normalized records for operator review
    "runbooks.quarantine" = {
      partitions = 6
      config     = { "retention.ms" = "2592000000", "cleanup.policy" = "delete" }
    }
    # Kafka Connect worker state (distributed mode, single worker):
    # configs compacted single-partition; offsets compacted; status compacted
    "runbooks.connect.configs" = {
      partitions = 1
      config     = { "cleanup.policy" = "compact" }
    }
    "runbooks.connect.offsets" = {
      partitions = 25
      config     = { "cleanup.policy" = "compact" }
    }
    "runbooks.connect.status" = {
      partitions = 6
      config     = { "cleanup.policy" = "compact" }
    }
    # Debezium internal schema-history topic for the local connector
    "runbooks.cdc.schema-history" = {
      partitions = 1
      config     = { "cleanup.policy" = "compact" }
    }
  }

  schema_subjects = toset([
    "runbooks.cdc-key", "runbooks.cdc-value",
    "runbooks-key", "runbooks-value",
    "runbooks.quarantine-key", "runbooks.quarantine-value"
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

# Schema subjects per ADR-0003 pattern: .avsc files in repo, applied via
# Terraform; producers/converters run auto.register.schemas=false.
# TopicNameStrategy → "<topic>-key"/"<topic>-value".
resource "confluent_schema" "phase4" {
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

resource "confluent_subject_config" "phase4" {
  for_each = confluent_schema.phase4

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
