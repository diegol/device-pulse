variable "organization_id" {
  type = string
}

variable "environment_id" {
  type = string
}

variable "catalog_name" {
  type = string
}

variable "database_name" {
  type = string
}

variable "flink_compute_pool_id" {
  type = string
}

variable "service_account_id" {
  type = string
}

variable "flink_rest_endpoint" {
  type = string
}

variable "flink_api_key" {
  type      = string
  sensitive = true
}

variable "flink_api_secret" {
  type      = string
  sensitive = true
}

variable "schema_registry_cluster_id" {
  type = string
}

variable "schema_registry_rest_endpoint" {
  type = string
}

variable "schema_registry_api_key" {
  type      = string
  sensitive = true
}

variable "schema_registry_api_secret" {
  type      = string
  sensitive = true
}

variable "enable_statements" {
  type    = bool
  default = false
}

variable "start_aggregation" {
  type    = bool
  default = false
}

variable "aggregation_stopped" {
  type    = bool
  default = false
}

variable "enable_late_proof" {
  type    = bool
  default = false
}

variable "late_proof_stopped" {
  type    = bool
  default = false
}

variable "mappings_reviewed" {
  type    = bool
  default = false
}
