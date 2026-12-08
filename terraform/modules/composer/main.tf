# Cloud Composer 2 (Airflow) for orchestrating batch + streaming pipelines.
# Highest always-on cost in lab (~$250-300/mo when running) — always cost-gated off when idle.

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}

data "google_project" "current" {
  project_id = var.project_id
}

# Required by Cloud Composer 2 when creating environments with custom VPC/service accounts.
resource "google_project_iam_member" "composer_service_agent_ext" {
  project = var.project_id
  role    = "roles/composer.ServiceAgentV2Ext"
  member  = "serviceAccount:service-${data.google_project.current.number}@cloudcomposer-accounts.iam.gserviceaccount.com"
}

resource "google_composer_environment" "pipeline" {
  name    = "${var.name_prefix}-composer"
  project = var.project_id
  region  = var.region
  labels  = var.labels

  config {
    environment_size = var.environment_size

    software_config {
      image_version = var.image_version
      env_variables = var.airflow_env_variables
    }

    workloads_config {
      scheduler {
        cpu        = 0.5
        memory_gb  = 1.875
        storage_gb = 1
        count      = 1
      }

      web_server {
        cpu        = 0.5
        memory_gb  = 1.875
        storage_gb = 1
      }

      worker {
        cpu        = 0.5
        memory_gb  = 1.875
        storage_gb = 1
        min_count  = 1
        max_count  = 2
      }
    }

    node_config {
      network         = var.network_self_link
      subnetwork      = var.subnet_self_link
      service_account = var.service_account_email

      ip_allocation_policy {
        cluster_secondary_range_name  = var.pods_range_name
        services_secondary_range_name = var.services_range_name
      }
    }
  }

  depends_on = [google_project_iam_member.composer_service_agent_ext]
}
