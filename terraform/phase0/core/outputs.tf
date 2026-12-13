output "environment_id" {
  value = local.environment
}

output "kafka_cluster_id" {
  value = confluent_kafka_cluster.this.id
}

output "bootstrap_servers" {
  value = confluent_kafka_cluster.this.bootstrap_endpoint
}

output "kafka_rest_endpoint" {
  value = confluent_kafka_cluster.this.rest_endpoint
}

output "schema_registry_url" {
  value = data.confluent_schema_registry_cluster.this.rest_endpoint
}

output "schema_registry_cluster_id" {
  value = data.confluent_schema_registry_cluster.this.id
}

output "kafka_api_key" {
  value     = confluent_api_key.app_manager_kafka.id
  sensitive = true
}

output "kafka_api_secret" {
  value     = confluent_api_key.app_manager_kafka.secret
  sensitive = true
}

output "schema_registry_api_key" {
  value     = confluent_api_key.app_manager_sr.id
  sensitive = true
}

output "schema_registry_api_secret" {
  value     = confluent_api_key.app_manager_sr.secret
  sensitive = true
}

output "flink_compute_pool_id" {
  value = var.flink_max_cfu > 0 ? confluent_flink_compute_pool.this[0].id : ""
}

output "flink_api_key" {
  value     = var.flink_max_cfu > 0 ? confluent_api_key.app_manager_flink[0].id : ""
  sensitive = true
}

output "flink_api_secret" {
  value     = var.flink_max_cfu > 0 ? confluent_api_key.app_manager_flink[0].secret : ""
  sensitive = true
}

output "service_account_id" {
  value = confluent_service_account.app_manager.id
}
