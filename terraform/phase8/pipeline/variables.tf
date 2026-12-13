# Fed from credentials.env as TF_VAR_* — same convention as terraform/phase0/pipeline.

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

variable "kafka_cluster_id" {
  type = string
}

variable "confluent_cloud_api_key" {
  type      = string
  sensitive = true
}

variable "confluent_cloud_api_secret" {
  type      = string
  sensitive = true
}

variable "rtce_connection_api_key" {
  description = "Global-scope API key embedded in CREATE CONNECTION diagnosis_rtce (cloud keys return 404 against the RTCE endpoint)"
  type        = string
  sensitive   = true
}

variable "adopted" {
  type    = bool
  default = false
  # The four live objects were created via Flink REST during bring-up;
  # import blocks below adopt them. Gate keep plans honest until reviewed.
}

variable "statements_stopped" {
  type = map(bool)
  default = {
    pipeline = false
    dedupe   = false
  }
  validation {
    condition     = toset(keys(var.statements_stopped)) == toset(["pipeline", "dedupe"])
    error_message = "Explicit pause status is required for both retained statements."
  }
}
