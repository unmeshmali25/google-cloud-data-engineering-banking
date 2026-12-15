# Lab environment composition for the banking data platform.
# All lab Terraform modules are implemented; Cloud SQL, Dataproc, and Cloud Composer are cost-gated off by default.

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

  secret_accessor_service_accounts = {
    dataflow = module.dataflow.worker_sa_email
    composer = module.iam.composer_sa_email
  }

  depends_on = [
    google_project_service.cloud_sql,
    google_project_service.secret_manager,
    module.networking,
    module.iam,
    module.dataflow,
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
  count  = var.enable_composer ? 1 : 0
  source = "../../modules/composer"

  project_id            = var.project_id
  region                = var.region
  name_prefix           = local.name_prefix
  labels                = var.labels
  network_self_link     = module.networking.network_self_link
  subnet_self_link      = module.networking.subnet_self_link
  pods_range_name       = module.networking.pods_range_name
  services_range_name   = module.networking.services_range_name
  service_account_email = module.iam.composer_sa_email

  airflow_env_variables = {
    GCP_PROJECT_ID           = var.project_id
    GCP_REGION               = var.region
    RAW_BUCKET               = module.storage.raw_bucket_name
    SCRIPTS_BUCKET           = module.storage.scripts_bucket_name
    BRONZE_DATASET           = module.bigquery.bronze_dataset_id
    SILVER_DATASET           = module.bigquery.silver_dataset_id
    GOLD_DATASET             = module.bigquery.gold_dataset_id
    METADATA_DATASET         = module.bigquery.metadata_dataset_id
    CLOUDSQL_PASSWORD_SECRET = "${local.name_prefix}-cloudsql-password"
    DATAPROC_SA              = module.iam.dataproc_sa_email
    DATAFLOW_SA              = module.dataflow.worker_sa_email
    SUBNET_SELF_LINK         = module.networking.subnet_self_link
    CLOUDSQL_CONNECTION_NAME = try(module.cloud_sql[0].instance_connection_name, "")
  }

  depends_on = [
    google_project_service.composer,
    module.iam,
    module.networking,
    module.storage,
    module.bigquery,
    module.dataflow,
  ]
}

module "cicd" {
  source = "../../modules/cicd"

  project_id              = var.project_id
  region                  = var.region
  name_prefix             = local.name_prefix
  labels                  = var.labels
  cicd_sa_email           = module.iam.cicd_sa_email
  scripts_bucket_name     = module.storage.scripts_bucket_name
  composer_dag_gcs_prefix = try(module.composer[0].dag_gcs_prefix, "")
  enable_github_trigger   = var.enable_github_trigger

  depends_on = [
    google_project_service.cicd,
    module.iam,
    module.storage,
  ]
}
