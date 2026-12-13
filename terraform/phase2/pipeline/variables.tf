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
variable "enable_metadata" {
  type    = bool
  default = false
}
variable "enable_writers" {
  type    = bool
  default = false
}
variable "mappings_reviewed" {
  type    = bool
  default = false
}
variable "input_policy_reviewed" {
  type    = bool
  default = false
}
variable "replay_policy_reviewed" {
  type    = bool
  default = false
}
variable "input_view_ready" {
  type    = bool
  default = false
}
variable "inline_queries_reviewed" {
  type    = bool
  default = false
}
variable "enable_recent" {
  type    = bool
  default = false
}
variable "recent_stopped" {
  type    = bool
  default = false
  # Reserved: no Flink recent writer exists (CC dialect cannot express the
  # contracted shape); kept so plans can gate future statements safely.
}
variable "writers_stopped" {
  type = map(bool)
  default = {
    metric_avg = true
    state      = true
    events     = true
    rejections = true
  }
  validation {
    condition     = toset(keys(var.writers_stopped)) == toset(["metric_avg", "state", "events", "rejections"])
    error_message = "Explicit pause status is required for all four Phase 2 writers."
  }
}
