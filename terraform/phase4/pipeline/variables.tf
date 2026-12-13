# Fed from credentials.env as TF_VAR_* — same convention as terraform/phase0/pipeline.

variable "environment_id" {
  type = string
}

variable "kafka_cluster_id" {
  type = string
}

variable "kafka_rest_endpoint" {
  description = "Cluster REST endpoint (phase0 core output kafka_rest_endpoint)"
  type        = string
}

variable "kafka_api_key" {
  type      = string
  sensitive = true
}

variable "kafka_api_secret" {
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
