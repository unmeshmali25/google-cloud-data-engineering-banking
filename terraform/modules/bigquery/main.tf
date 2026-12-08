# BigQuery datasets for Medallion architecture: bronze / silver / gold.

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}

locals {
  dataset_prefix = replace(var.name_prefix, "-", "_")
}

resource "google_bigquery_dataset" "bronze" {
  dataset_id                 = "${local.dataset_prefix}_bronze"
  project                    = var.project_id
  location                   = var.region
  friendly_name              = "Banking Bronze (Raw)"
  description                = "Raw immutable banking data landed from GCS and Pub/Sub."
  delete_contents_on_destroy = var.delete_contents_on_destroy
  labels                     = var.labels
}

resource "google_bigquery_dataset" "silver" {
  dataset_id                 = "${local.dataset_prefix}_silver"
  project                    = var.project_id
  location                   = var.region
  friendly_name              = "Banking Silver (Cleansed)"
  description                = "Cleansed, validated, and SCD Type 2 conformed banking tables."
  delete_contents_on_destroy = var.delete_contents_on_destroy
  labels                     = var.labels
}

resource "google_bigquery_dataset" "gold" {
  dataset_id                 = "${local.dataset_prefix}_gold"
  project                    = var.project_id
  location                   = var.region
  friendly_name              = "Banking Gold (Curated)"
  description                = "Business-ready Fact and Dimension models for analytics and BI."
  delete_contents_on_destroy = var.delete_contents_on_destroy
  labels                     = var.labels
}
