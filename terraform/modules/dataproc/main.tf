# Dataproc (PySpark) for cleansing, DQ checks, and SCD Type 2 transforms.
# Prefer ephemeral / on-demand single-node clusters in lab to control cost.

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}

resource "google_dataproc_cluster" "spark" {
  name    = "${var.name_prefix}-spark"
  project = var.project_id
  region  = var.region
  labels  = var.labels

  cluster_config {
    staging_bucket = var.staging_bucket_name
    temp_bucket    = var.staging_bucket_name

    gce_cluster_config {
      subnetwork             = var.subnet_self_link
      internal_ip_only       = true
      service_account        = var.service_account_email
      service_account_scopes = ["https://www.googleapis.com/auth/cloud-platform"]
      tags                   = ["${var.name_prefix}-dataproc"]
    }

    master_config {
      num_instances = 1
      machine_type  = var.master_machine_type

      disk_config {
        boot_disk_type    = "pd-standard"
        boot_disk_size_gb = var.master_disk_size_gb
      }
    }

    worker_config {
      num_instances = var.num_workers
      machine_type  = var.num_workers > 0 ? var.worker_machine_type : null

      dynamic "disk_config" {
        for_each = var.num_workers > 0 ? [1] : []
        content {
          boot_disk_type    = "pd-standard"
          boot_disk_size_gb = var.worker_disk_size_gb
        }
      }
    }

    software_config {
      image_version       = var.image_version
      override_properties = var.num_workers == 0 ? { "dataproc:dataproc.allow.zero.workers" = "true" } : {}
    }

    lifecycle_config {
      idle_delete_ttl = var.idle_delete_ttl
    }
  }
}
