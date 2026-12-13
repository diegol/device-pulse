# Fed from credentials.env as TF_VAR_* — same convention as terraform/phase0/pipeline.

variable "environment_id" {
  type = string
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
