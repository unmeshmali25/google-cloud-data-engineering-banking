# IAM & service accounts for least-privilege pipeline access.

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}

resource "google_service_account" "dataproc" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-dataproc-sa"
  display_name = "Dataproc Runtime Service Account (${var.name_prefix})"
}

resource "google_service_account" "composer" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-composer-sa"
  display_name = "Cloud Composer Runtime Service Account (${var.name_prefix})"
}

resource "google_service_account" "pubsub_consumer" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-pubsub-sa"
  display_name = "Pub/Sub Consumer Service Account (${var.name_prefix})"
}

resource "google_service_account" "cicd" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-cicd-sa"
  display_name = "Cloud Build CI/CD Service Account (${var.name_prefix})"
}

# Note: Project-level Storage and BigQuery bindings here can be narrowed to
# per-bucket and per-dataset IAM bindings once those modules are implemented.
locals {
  sa_roles = {
    dataproc = {
      email = google_service_account.dataproc.email
      roles = [
        "roles/dataproc.worker",
        "roles/bigquery.dataEditor",
        "roles/bigquery.jobUser",
        "roles/bigquery.readSessionUser",
        "roles/storage.objectAdmin",
        "roles/logging.logWriter",
      ]
    }
    composer = {
      email = google_service_account.composer.email
      roles = [
        "roles/composer.worker",
        "roles/dataproc.editor",
        "roles/bigquery.dataEditor",
        "roles/bigquery.jobUser",
        "roles/storage.objectAdmin",
      ]
    }
    pubsub_consumer = {
      email = google_service_account.pubsub_consumer.email
      roles = [
        "roles/pubsub.subscriber",
        "roles/pubsub.publisher",
        "roles/bigquery.dataEditor",
        "roles/storage.objectCreator",
      ]
    }
    cicd = {
      email = google_service_account.cicd.email
      roles = [
        "roles/logging.logWriter",
        "roles/storage.objectAdmin",
        "roles/artifactregistry.writer",
      ]
    }
  }

  iam_bindings = merge([
    for sa_key, cfg in local.sa_roles : {
      for role in cfg.roles :
      "${sa_key}:${role}" => {
        email = cfg.email
        role  = role
      }
    }
  ]...)
}

resource "google_project_iam_member" "sa_roles" {
  for_each = local.iam_bindings

  project = var.project_id
  role    = each.value.role
  member  = "serviceAccount:${each.value.email}"
}

resource "google_service_account_iam_member" "composer_act_as_dataproc" {
  service_account_id = google_service_account.dataproc.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.composer.email}"
}
