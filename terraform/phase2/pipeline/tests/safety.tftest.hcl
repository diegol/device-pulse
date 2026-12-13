mock_provider "confluent" {}

variables {
  organization_id               = "test-org"
  environment_id                = "env-test"
  catalog_name                  = "test-env"
  database_name                 = "test-cluster"
  flink_compute_pool_id         = "lfcp-test"
  service_account_id            = "sa-test"
  flink_rest_endpoint           = "https://flink.invalid"
  flink_api_key                 = "test-placeholder"
  flink_api_secret              = "test-placeholder"
  schema_registry_cluster_id    = "lsrc-test"
  schema_registry_rest_endpoint = "https://registry.invalid"
  schema_registry_api_key       = "test-placeholder"
  schema_registry_api_secret    = "test-placeholder"
  input_view_ready              = true
  inline_queries_reviewed       = true
}

run "schemas_only_by_default" {
  command = plan
  assert {
    condition     = length(confluent_schema.phase2) == 8 && length(confluent_flink_statement.writer) == 0 && length(confluent_flink_statement.format) == 0
    error_message = "Default plans must not start statements or modify table metadata."
  }
}

run "metadata_requires_review" {
  command = plan
  variables {
    enable_metadata = true
  }
  expect_failures = [confluent_flink_statement.format]
}

run "writers_require_metadata" {
  command = plan
  variables {
    enable_writers         = true
    mappings_reviewed      = true
    input_policy_reviewed  = true
    replay_policy_reviewed = true
  }
  expect_failures = [confluent_flink_statement.writer]
}

run "writers_require_replay_review" {
  command = plan
  variables {
    enable_metadata       = true
    enable_writers        = true
    mappings_reviewed     = true
    input_policy_reviewed = true
  }
  expect_failures = [confluent_flink_statement.writer]
}

run "reviewed_writers_start_paused" {
  command = plan
  variables {
    enable_metadata        = true
    enable_writers         = true
    mappings_reviewed      = true
    input_policy_reviewed  = true
    replay_policy_reviewed = true
  }
  assert {
    condition     = length(confluent_flink_statement.writer) == 4 && alltrue([for w in confluent_flink_statement.writer : w.stopped])
    error_message = "All four writers must be retained and paused by default."
  }
  assert {
    condition     = confluent_flink_statement.writer["state"].properties["sql.local-time-zone"] == "UTC"
    error_message = "Event IDs require a pinned timezone."
  }
  assert {
    condition     = alltrue([for w in confluent_flink_statement.writer : !strcontains(w.statement, "CREATE VIEW") && !strcontains(w.statement, "FROM `phase2_alert_evaluations`") && !strcontains(w.statement, "FROM `phase2_input_windows`")])
    error_message = "Writers must inline the reviewed definitions rather than depend on the failed nested evaluator view."
  }
}

run "independent_pause_control" {
  command = plan
  variables {
    enable_metadata        = true
    enable_writers         = true
    mappings_reviewed      = true
    input_policy_reviewed  = true
    replay_policy_reviewed = true
    writers_stopped = {
      scalar     = true
      metric_avg = true
      state      = false
      events     = true
      rejections = true
    }
  }
  assert {
    condition     = !confluent_flink_statement.writer["state"].stopped && confluent_flink_statement.writer["scalar"].stopped && confluent_flink_statement.writer["metric_avg"].stopped && confluent_flink_statement.writer["events"].stopped && confluent_flink_statement.writer["rejections"].stopped
    error_message = "Resuming one writer must not resume or remove another."
  }
}

run "writers_require_catalog_readiness" {
  command = plan
  variables {
    enable_metadata        = true
    enable_writers         = true
    mappings_reviewed      = true
    input_policy_reviewed  = true
    replay_policy_reviewed = true
    input_view_ready       = false
  }
  expect_failures = [confluent_flink_statement.writer]
}

run "writers_require_inline_query_review" {
  command = plan
  variables {
    enable_metadata         = true
    enable_writers          = true
    mappings_reviewed       = true
    input_policy_reviewed   = true
    replay_policy_reviewed  = true
    inline_queries_reviewed = false
  }
  expect_failures = [confluent_flink_statement.writer]
}

run "incomplete_pause_map_rejected" {
  command = plan
  variables {
    writers_stopped = { state = true }
  }
  expect_failures = [var.writers_stopped]
}
