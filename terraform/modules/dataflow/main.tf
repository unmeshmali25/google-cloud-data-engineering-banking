# Cloud Dataflow (Apache Beam) prerequisites — serverless ingestion from Cloud SQL and Pub/Sub to GCS.
# Zero idle cost: provisions only the worker service account and least-privilege IAM bindings.

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}

resource "google_service_account" "dataflow" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-dataflow-sa"
  display_name = "Dataflow Worker Service Account (${var.name_prefix})"
}

locals {
  worker_roles = toset([
    "roles/dataflow.worker",
    "roles/storage.objectAdmin",
    "roles/pubsub.subscriber",
    "roles/pubsub.publisher",
    "roles/pubsub.viewer",
    "roles/bigquery.dataEditor",
    "roles/bigquery.jobUser",
    "roles/cloudsql.client",
    "roles/logging.logWriter",
  ])
}

resource "google_project_iam_member" "worker_roles" {
  for_each = local.worker_roles

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.dataflow.email}"
}

resource "google_project_iam_member" "composer_dataflow_developer" {
  project = var.project_id
  role    = "roles/dataflow.developer"
  member  = "serviceAccount:${var.composer_sa_email}"
}

resource "google_service_account_iam_member" "composer_act_as_dataflow" {
  service_account_id = google_service_account.dataflow.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${var.composer_sa_email}"
}
