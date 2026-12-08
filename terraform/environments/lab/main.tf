# Lab environment composition for the banking data platform.
# Foundation (APIs, IAM, networking) and Data Layer (storage, bigquery, pubsub) are implemented;
# remaining compute/source modules are stubbed for upcoming PRs.

locals {
  name_prefix = "banking-${var.environment}"
}

module "iam" {
  source = "../../modules/iam"

  project_id  = var.project_id
  name_prefix = local.name_prefix
  labels      = var.labels

  depends_on = [google_project_service.foundation]
}

module "networking" {
  source = "../../modules/networking"

  project_id  = var.project_id
  region      = var.region
  name_prefix = local.name_prefix
  labels      = var.labels

  depends_on = [google_project_service.foundation]
}

module "storage" {
  source = "../../modules/storage"

  project_id  = var.project_id
  region      = var.region
  name_prefix = local.name_prefix
  labels      = var.labels

  depends_on = [google_project_service.data_layer]
}

module "cloud_sql" {
  source = "../../modules/cloud_sql"

  project_id  = var.project_id
  region      = var.region
  name_prefix = local.name_prefix
  labels      = var.labels

  # network_id = module.networking.network_id
}

module "pubsub" {
  source = "../../modules/pubsub"

  project_id  = var.project_id
  name_prefix = local.name_prefix
  labels      = var.labels

  depends_on = [google_project_service.data_layer]
}

module "bigquery" {
  source = "../../modules/bigquery"

  project_id  = var.project_id
  region      = var.region
  name_prefix = local.name_prefix
  labels      = var.labels

  depends_on = [google_project_service.data_layer]
}

module "dataproc" {
  source = "../../modules/dataproc"

  project_id  = var.project_id
  region      = var.region
  name_prefix = local.name_prefix
  labels      = var.labels

  # network_id = module.networking.network_id
  # subnet_id  = module.networking.subnet_id
}

module "composer" {
  source = "../../modules/composer"

  project_id  = var.project_id
  region      = var.region
  name_prefix = local.name_prefix
  labels      = var.labels

  # network_id = module.networking.network_id
  # subnet_id  = module.networking.subnet_id
}

module "cicd" {
  source = "../../modules/cicd"

  project_id  = var.project_id
  region      = var.region
  name_prefix = local.name_prefix
  labels      = var.labels
}
