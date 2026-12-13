# Fed from credentials.env as TF_VAR_* — see ../core and scripts/write-credentials-env.sh.

variable "environment_id" {
  type = string
}

variable "kafka_cluster_id" {
  type = string
}

variable "kafka_rest_endpoint" {
  description = "Cluster REST endpoint (core output kafka_rest_endpoint)"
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
  description = "Schema Registry cluster ID (core output schema_registry_cluster_id)"
  type        = string
}

variable "schema_registry_rest_endpoint" {
  description = "Schema Registry REST endpoint (core output schema_registry_url)"
  type        = string
}

variable "schema_registry_api_key" {
  type      = string
  sensitive = true
}

variable "schema_registry_api_secret" {
  type      = string
  sensitive = true
}
