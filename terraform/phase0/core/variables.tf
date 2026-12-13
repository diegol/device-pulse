variable "environment_name" {
  description = "Confluent Cloud environment name for this solution"
  type        = string
  default     = "confluent-telemetry-signals"
}

variable "existing_environment_id" {
  description = "Reuse an existing environment (env-xxxxx) instead of creating one. Leave empty to create."
  type        = string
  default     = ""
}

variable "cloud_provider" {
  description = "Cloud provider for the Kafka cluster"
  type        = string
  default     = "AWS"
}

variable "region" {
  description = "Cloud region for the Kafka cluster"
  type        = string
  default     = "us-east-1"
}

variable "cluster_availability" {
  description = "SINGLE_ZONE (cheaper) or MULTI_ZONE"
  type        = string
  default     = "SINGLE_ZONE"
}

variable "flink_max_cfu" {
  description = "Max CFU for the Flink compute pool. 0 disables the pool."
  type        = number
  default     = 5
}
