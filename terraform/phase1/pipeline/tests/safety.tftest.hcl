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
}

run "statements_disabled_by_default" {
  command = plan

  assert {
    condition     = length(confluent_schema.aggregated) == 2
    error_message = "Both key and value schemas must be declared."
  }
  assert {
    condition     = length(confluent_flink_statement.aggregate) == 0
    error_message = "Aggregation must not start by default."
  }
  assert {
    condition     = length(confluent_flink_statement.source_watermark) == 0
    error_message = "Source metadata must not change by default."
  }
}

run "unreviewed_mappings_block_startup" {
  command = plan
  variables {
    enable_statements = true
  }
  expect_failures = [confluent_flink_statement.source_startup]
}

run "metadata_setup_does_not_start_writer" {
  command = plan
  variables {
    enable_statements = true
    mappings_reviewed = true
  }
  assert {
    condition     = length(confluent_flink_statement.aggregate) == 0 && length(confluent_flink_statement.source_watermark) == 1
    error_message = "Metadata preparation must not implicitly start the writer."
  }
}

run "reviewed_plan_has_explicit_time_policy" {
  command = plan
  variables {
    enable_statements = true
    mappings_reviewed = true
    start_aggregation = true
  }
  assert {
    condition     = length(confluent_flink_statement.aggregate) == 1
    error_message = "Reviewed enablement must include the aggregate statement."
  }
  assert {
    condition     = confluent_flink_statement.aggregate[0].properties["sql.tables.scan.idle-timeout"] == "60 s"
    error_message = "The accepted fixed idleness target must be explicit."
  }
  assert {
    condition     = strcontains(confluent_flink_statement.source_watermark[0].statement, "INTERVAL '30' SECOND")
    error_message = "The accepted watermark delay must be explicit."
  }
  assert {
    condition     = strcontains(confluent_flink_statement.source_startup[0].statement, "latest-offset")
    error_message = "Initial live-only source position must be visible for review."
  }
}
