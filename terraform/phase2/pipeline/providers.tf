provider "confluent" {
  organization_id               = var.organization_id
  environment_id                = var.environment_id
  flink_compute_pool_id         = var.flink_compute_pool_id
  flink_principal_id            = var.service_account_id
  flink_rest_endpoint           = var.flink_rest_endpoint
  flink_api_key                 = var.flink_api_key
  flink_api_secret              = var.flink_api_secret
  schema_registry_id            = var.schema_registry_cluster_id
  schema_registry_rest_endpoint = var.schema_registry_rest_endpoint
  schema_registry_api_key       = var.schema_registry_api_key
  schema_registry_api_secret    = var.schema_registry_api_secret
}
