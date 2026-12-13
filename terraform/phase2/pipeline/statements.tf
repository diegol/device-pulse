locals {
  sql_dir = "${path.module}/../../../sql"
  statement_properties = {
    "sql.current-catalog"          = var.catalog_name
    "sql.current-database"         = var.database_name
    "sql.local-time-zone"          = "UTC"
    "sql.tables.scan.idle-timeout" = "60 s"
  }
  formats = {
    scalar     = "scalar-source.sql"
    state      = "state-format.sql"
    events     = "events-format.sql"
    rejections = "rejections-format-v2.sql"
  }
  writers = {
    # metric_avg is the sole scalar writer under the ADR-0010 naming
    # convention (descriptive name, no -v1 on first deploy). The retired
    # phase2-scalar-v1 writer was deleted from the cloud and removed here.
    metric_avg = "aggregate-device-app-1m.sql"
    state      = "alerts-state.sql"
    events     = "alerts-events.sql"
    rejections = "alerts-rejections.sql"
  }
  # ADR-0010: <family>-<role>[-<statistic>][-<period>], -vN on replacement
  # only. Existing phase2-* statements are replaced under the new names on
  # next apply.
  writer_names = {
    metric_avg = "metric-avg-1m"
    state      = "alerts-state"
    events     = "alerts-events"
    rejections = "alerts-rejections"
  }
  format_names = {
    scalar     = "scalar-format"
    state      = "alerts-state-format"
    events     = "alerts-events-format"
    rejections = "rejections-format"
  }
  input_query = trimsuffix(trimspace(trimprefix(file("${local.sql_dir}/input-windows.sql"), "CREATE VIEW IF NOT EXISTS `phase2_input_windows` AS\n")), ";")
  evaluation_query = replace(
    trimsuffix(trimspace(trimprefix(file("${local.sql_dir}/alert-evaluations.sql"), "CREATE VIEW `phase2_alert_evaluations` AS\n")), ";"),
    "FROM `phase2_input_windows`", "FROM (${local.input_query}) AS finalized_input"
  )
  writer_sql = {
    for name, filename in local.writers : name => name == "metric_avg" ? file("${local.sql_dir}/${filename}") : replace(
      replace(file("${local.sql_dir}/${filename}"), "FROM `phase2_alert_evaluations`", "FROM (${local.evaluation_query}) AS final_evaluation"),
      "FROM `phase2_input_windows`", "FROM (${local.input_query}) AS input_window"
    )
  }
}

resource "confluent_flink_statement" "format" {
  for_each       = var.enable_metadata ? local.formats : {}
  statement_name = local.format_names[each.key]
  statement      = file("${local.sql_dir}/${each.value}")
  properties     = local.statement_properties
  depends_on     = [confluent_subject_config.phase2]
  lifecycle {
    prevent_destroy = true
    precondition {
      condition     = var.mappings_reviewed && var.input_policy_reviewed
      error_message = "Review real mappings, the 30-second scalar watermark, one-second duplicate finalization, fixed app scope, and rejection output before metadata changes."
    }
  }
}

resource "confluent_flink_statement" "watermark" {
  count          = var.enable_metadata ? 1 : 0
  statement_name = "scalar-watermark"
  statement      = file("${local.sql_dir}/scalar-watermark.sql")
  properties     = local.statement_properties
  depends_on     = [confluent_flink_statement.format]
  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_flink_statement" "input_view" {
  count          = var.enable_metadata ? 1 : 0
  statement_name = "alert-input-windows"
  statement      = file("${local.sql_dir}/input-windows.sql")
  properties     = local.statement_properties
  depends_on     = [confluent_flink_statement.watermark]
  lifecycle {
    prevent_destroy = true
  }
}

# alerts.recent materialization (ADR-0007): format ALTER only — the writer
# is the alerts-recent/ Python projector (impl repo). Two Flink writer
# statements FAILED provisioning and were removed: CC Flink cannot produce
# the contracted ARRAY<ROW> events column (COLLECT -> MULTISET; no
# multiset->ARRAY cast) nor ordered per-device aggregation.
resource "confluent_flink_statement" "recent_format" {
  count          = var.enable_recent ? 1 : 0
  statement_name = "alerts-recent-format"
  statement      = file("${local.sql_dir}/recent-format.sql")
  properties     = local.statement_properties
  lifecycle {
    prevent_destroy = true
  }
}

resource "confluent_flink_statement" "writer" {
  for_each       = var.enable_writers ? local.writers : {}
  statement_name = local.writer_names[each.key]
  statement      = local.writer_sql[each.key]
  stopped        = var.writers_stopped[each.key]
  properties     = local.statement_properties
  depends_on     = [confluent_flink_statement.input_view]
  lifecycle {
    prevent_destroy = true
    precondition {
      condition     = var.enable_metadata && var.mappings_reviewed && var.input_policy_reviewed && var.replay_policy_reviewed && var.input_view_ready && var.inline_queries_reviewed
      error_message = "Writer resources require retained metadata, confirmed input-view catalog visibility, byte-identical reviewed inline EXPLAIN queries, and approved mapping/input/replay policies."
    }
  }
}
