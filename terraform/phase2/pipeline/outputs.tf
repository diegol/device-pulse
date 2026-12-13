output "schema_ids" {
  value = { for name, schema in confluent_schema.phase2 : name => schema.id }
}
output "writer_ids" {
  value = { for name, statement in confluent_flink_statement.writer : name => statement.id }
}
output "writer_sql_sha256" {
  value = { for name, sql in local.writer_sql : name => sha256(sql) }
}
output "sql_sha256" {
  value = { for name, path in merge(local.formats, local.writers, {
    watermark = "scalar-watermark.sql", input = "input-windows.sql", evaluation = "alert-evaluations.sql"
  }) : name => filesha256("${local.sql_dir}/${path}") }
}
