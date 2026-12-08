# Lab environment composition for the banking data platform.
# All modules except Cloud Composer are implemented; Composer remains stubbed for the final PR.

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
  count  = var.enable_cloud_sql ? 1 : 0
  source = "../../modules/cloud_sql"

  project_id  = var.project_id
  region      = var.region
  name_prefix = local.name_prefix
  labels      = var.labels
  network_id  = module.networking.network_id

  depends_on = [
    google_project_service.cloud_sql,
    module.networking,
  ]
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
  count  = var.enable_dataproc ? 1 : 0
  source = "../../modules/dataproc"

  project_id            = var.project_id
  region                = var.region
  name_prefix           = local.name_prefix
  labels                = var.labels
  subnet_self_link      = module.networking.subnet_self_link
  service_account_email = module.iam.dataproc_sa_email
  staging_bucket_name   = module.storage.scripts_bucket_name

  depends_on = [
    google_project_service.dataproc,
    module.iam,
    module.networking,
    module.storage,
  ]
}

module "dataflow" {
  source = "../../modules/dataflow"

  project_id          = var.project_id
  region              = var.region
  name_prefix         = local.name_prefix
  labels              = var.labels
  subnet_self_link    = module.networking.subnet_self_link
  staging_bucket_name = module.storage.scripts_bucket_name
  composer_sa_email   = module.iam.composer_sa_email

  depends_on = [
    google_project_service.dataflow,
    module.iam,
    module.networking,
    module.storage,
  ]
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

  project_id            = var.project_id
  region                = var.region
  name_prefix           = local.name_prefix
  labels                = var.labels
  cicd_sa_email         = module.iam.cicd_sa_email
  scripts_bucket_name   = module.storage.scripts_bucket_name
  enable_github_trigger = var.enable_github_trigger

  depends_on = [
    google_project_service.cicd,
    module.iam,
    module.storage,
  ]
}
