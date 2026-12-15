locals {
  foundation_apis = toset([
    "iam.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "compute.googleapis.com",
    "servicenetworking.googleapis.com",
  ])

  data_layer_apis = toset([
    "storage.googleapis.com",
    "bigquery.googleapis.com",
    "bigquerystorage.googleapis.com",
    "pubsub.googleapis.com",
  ])

  cloud_sql_apis = toset([
    "sqladmin.googleapis.com",
  ])

  dataproc_apis = toset([
    "dataproc.googleapis.com",
  ])

  dataflow_apis = toset([
    "dataflow.googleapis.com",
  ])

  cicd_apis = toset([
    "artifactregistry.googleapis.com",
    "cloudbuild.googleapis.com",
  ])

  composer_apis = toset([
    "composer.googleapis.com",
  ])

  secret_manager_apis = toset([
    "secretmanager.googleapis.com",
  ])
}

resource "google_project_service" "foundation" {
  for_each = local.foundation_apis

  project                    = var.project_id
  service                    = each.value
  disable_dependent_services = false
  disable_on_destroy         = false
}

resource "google_project_service" "data_layer" {
  for_each = local.data_layer_apis

  project                    = var.project_id
  service                    = each.value
  disable_dependent_services = false
  disable_on_destroy         = false
}

resource "google_project_service" "cloud_sql" {
  for_each = local.cloud_sql_apis

  project                    = var.project_id
  service                    = each.value
  disable_dependent_services = false
  disable_on_destroy         = false
}

resource "google_project_service" "dataproc" {
  for_each = local.dataproc_apis

  project                    = var.project_id
  service                    = each.value
  disable_dependent_services = false
  disable_on_destroy         = false
}

resource "google_project_service" "dataflow" {
  for_each = local.dataflow_apis

  project                    = var.project_id
  service                    = each.value
  disable_dependent_services = false
  disable_on_destroy         = false
}

resource "google_project_service" "cicd" {
  for_each = local.cicd_apis

  project                    = var.project_id
  service                    = each.value
  disable_dependent_services = false
  disable_on_destroy         = false
}

resource "google_project_service" "composer" {
  for_each = local.composer_apis

  project                    = var.project_id
  service                    = each.value
  disable_dependent_services = false
  disable_on_destroy         = false
}

resource "google_project_service" "secret_manager" {
  for_each = local.secret_manager_apis

  project                    = var.project_id
  service                    = each.value
  disable_dependent_services = false
  disable_on_destroy         = false
}
