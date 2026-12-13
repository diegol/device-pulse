mock_provider "confluent" {}

variables {
  organization_id               = "test-organization"
  environment_id                = "env-test"
  catalog_name                  = "test-catalog"
  database_name                 = "test-database"
  flink_compute_pool_id         = "lfcp-test"
  service_account_id            = "sa-test"
  flink_rest_endpoint           = "https://flink.invalid"
  flink_api_key                 = "test-placeholder"
  flink_api_secret              = "test-placeholder"
  schema_registry_cluster_id    = "lsrc-test"
  schema_registry_rest_endpoint = "https://registry.invalid"
  schema_registry_api_key       = "test-placeholder"
  schema_registry_api_secret    = "test-placeholder"
  enable_statements             = true
  mappings_reviewed             = true
  start_aggregation             = true
  aggregation_stopped           = true
}

run "pause_preserves_statement" {
  command = plan
  assert {
    condition     = length(confluent_flink_statement.aggregate) == 1 && confluent_flink_statement.aggregate[0].stopped
    error_message = "Pausing must retain the statement resource rather than deleting it."
  }
}

run "late_proof_requires_isolated_writer" {
  command = plan
  variables {
    enable_late_proof = true
  }
  assert {
    condition     = length(confluent_flink_statement.late_proof) == 1 && !confluent_flink_statement.late_proof[0].stopped
    error_message = "An approved late proof must be independently runnable while the base writer stays stopped."
  }
}

run "late_proof_blocks_two_active_writers" {
  command = plan
  variables {
    enable_late_proof   = true
    aggregation_stopped = false
  }
  expect_failures = [confluent_flink_statement.late_proof]
}

run "stopped_proof_allows_retained_base_to_run" {
  command = plan
  variables {
    enable_late_proof   = true
    aggregation_stopped = false
    late_proof_stopped  = true
  }
  assert {
    condition     = !confluent_flink_statement.aggregate[0].stopped && confluent_flink_statement.late_proof[0].stopped
    error_message = "A retained stopped proof must not force deletion before the base writer can resume."
  }
}
