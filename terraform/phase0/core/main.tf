provider "confluent" {
  # Auth comes from the environment:
  #   CONFLUENT_CLOUD_API_KEY / CONFLUENT_CLOUD_API_SECRET  (non-interactive)
  # or `confluent login` SSO is used via `confluent` CLI for plan-time reads.
}

locals {
  create_env   = var.existing_environment_id == ""
  environment  = local.create_env ? confluent_environment.this[0].id : var.existing_environment_id
  display_name = var.environment_name
}

resource "confluent_environment" "this" {
  count        = local.create_env ? 1 : 0
  display_name = local.display_name

  stream_governance {
    package = "ESSENTIALS"
  }
}

resource "confluent_kafka_cluster" "this" {
  display_name = "${local.display_name}-cluster"
  availability = var.cluster_availability
  cloud        = var.cloud_provider
  region       = var.region

  basic {}

  environment {
    id = local.environment
  }
}

data "confluent_schema_registry_cluster" "this" {
  environment {
    id = local.environment
  }

  depends_on = [confluent_kafka_cluster.this]
}

resource "confluent_service_account" "app_manager" {
  display_name = "${local.display_name}-app-manager"
  description  = "Manages topics, schemas, and Flink statements for ${local.display_name}"
}

data "confluent_organization" "main" {}

locals {
  env_crn = local.create_env ? confluent_environment.this[0].resource_name : "crn://confluent.cloud/organization=${data.confluent_organization.main.id}/environment=${var.existing_environment_id}"
}

resource "confluent_role_binding" "app_manager_env_admin" {
  principal   = "User:${confluent_service_account.app_manager.id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = local.env_crn
}

resource "confluent_api_key" "app_manager_kafka" {
  display_name = "${local.display_name}-kafka-key"
  description  = "Kafka API key for the app-manager service account"

  owner {
    id          = confluent_service_account.app_manager.id
    api_version = confluent_service_account.app_manager.api_version
    kind        = confluent_service_account.app_manager.kind
  }

  managed_resource {
    id          = confluent_kafka_cluster.this.id
    api_version = confluent_kafka_cluster.this.api_version
    kind        = confluent_kafka_cluster.this.kind

    environment {
      id = local.environment
    }
  }

  depends_on = [confluent_role_binding.app_manager_env_admin]
}

resource "confluent_api_key" "app_manager_sr" {
  display_name = "${local.display_name}-sr-key"
  description  = "Schema Registry API key for the app-manager service account"

  owner {
    id          = confluent_service_account.app_manager.id
    api_version = confluent_service_account.app_manager.api_version
    kind        = confluent_service_account.app_manager.kind
  }

  managed_resource {
    id          = data.confluent_schema_registry_cluster.this.id
    api_version = data.confluent_schema_registry_cluster.this.api_version
    kind        = data.confluent_schema_registry_cluster.this.kind

    environment {
      id = local.environment
    }
  }

  depends_on = [confluent_role_binding.app_manager_env_admin]
}

resource "confluent_flink_compute_pool" "this" {
  count        = var.flink_max_cfu > 0 ? 1 : 0
  display_name = "${local.display_name}-flink"
  cloud        = var.cloud_provider
  region       = var.region
  max_cfu      = var.flink_max_cfu

  environment {
    id = local.environment
  }
}

data "confluent_flink_region" "this" {
  cloud  = var.cloud_provider
  region = var.region
}

resource "confluent_api_key" "app_manager_flink" {
  count        = var.flink_max_cfu > 0 ? 1 : 0
  display_name = "${local.display_name}-flink-key"
  description  = "Flink API key for the app-manager service account"

  owner {
    id          = confluent_service_account.app_manager.id
    api_version = confluent_service_account.app_manager.api_version
    kind        = confluent_service_account.app_manager.kind
  }

  managed_resource {
    id          = data.confluent_flink_region.this.id
    api_version = data.confluent_flink_region.this.api_version
    kind        = data.confluent_flink_region.this.kind

    environment {
      id = local.environment
    }
  }

  depends_on = [confluent_role_binding.app_manager_env_admin]
}
