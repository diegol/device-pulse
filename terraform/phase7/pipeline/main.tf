provider "confluent" {
  # RTCE topic management is an org-level API: cloud credentials required.
  cloud_api_key    = var.confluent_cloud_api_key
  cloud_api_secret = var.confluent_cloud_api_secret
}

# Phase 7 (state-serving-lightning-tables): RTCE topics enabling Lightning
# Tables over the five compacted current-state topics. `alerts.events`
# stays unserved — history is materialized through alerts.recent.
locals {
  rtce_topics = toset([
    "runbooks",
    "device.state",
    "device.connectivity",
    "alerts.state",
    "alerts.recent",
  ])
}

resource "confluent_rtce_topic" "this" {
  for_each = local.rtce_topics

  environment {
    id = var.environment_id
  }

  kafka_cluster {
    id = var.kafka_cluster_id
  }

  cloud       = "AWS"
  region      = "us-east-1"
  topic_name  = each.key
  description = "Current state table for the confluent-telemetry-signals pipeline; key-value lookup by record key."

  lifecycle {
    prevent_destroy = true
  }
}
