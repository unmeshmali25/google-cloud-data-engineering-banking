output "dataproc_sa_email" {
  description = "Email of the Dataproc runtime service account"
  value       = module.iam.dataproc_sa_email
}

output "composer_sa_email" {
  description = "Email of the Cloud Composer runtime service account"
  value       = module.iam.composer_sa_email
}

output "pubsub_consumer_sa_email" {
  description = "Email of the Pub/Sub consumer service account"
  value       = module.iam.pubsub_consumer_sa_email
}

output "cicd_sa_email" {
  description = "Email of the Cloud Build CI/CD service account"
  value       = module.iam.cicd_sa_email
}

output "network_id" {
  description = "VPC network ID"
  value       = module.networking.network_id
}

output "subnet_id" {
  description = "Primary subnet ID"
  value       = module.networking.subnet_id
}

output "pods_range_name" {
  description = "Secondary IP range name for pods"
  value       = module.networking.pods_range_name
}

output "services_range_name" {
  description = "Secondary IP range name for services"
  value       = module.networking.services_range_name
}

output "raw_bucket_name" {
  description = "Name of the raw landing GCS bucket"
  value       = module.storage.raw_bucket_name
}

output "scripts_bucket_name" {
  description = "Name of the scripts/staging GCS bucket"
  value       = module.storage.scripts_bucket_name
}

output "archive_bucket_name" {
  description = "Name of the archive GCS bucket"
  value       = module.storage.archive_bucket_name
}

output "bronze_dataset_id" {
  description = "BigQuery dataset ID for the Bronze layer"
  value       = module.bigquery.bronze_dataset_id
}

output "silver_dataset_id" {
  description = "BigQuery dataset ID for the Silver layer"
  value       = module.bigquery.silver_dataset_id
}

output "gold_dataset_id" {
  description = "BigQuery dataset ID for the Gold layer"
  value       = module.bigquery.gold_dataset_id
}

output "metadata_dataset_id" {
  description = "BigQuery dataset ID for pipeline metadata and audit logs"
  value       = module.bigquery.metadata_dataset_id
}

output "transactions_topic_name" {
  description = "Name of the transactions Pub/Sub topic"
  value       = module.pubsub.transactions_topic_name
}

output "transactions_subscription_name" {
  description = "Name of the transactions Pub/Sub subscription"
  value       = module.pubsub.transactions_subscription_name
}

output "transactions_dlq_topic_name" {
  description = "Name of the transactions dead-letter Pub/Sub topic"
  value       = module.pubsub.transactions_dlq_topic_name
}

output "transactions_dlq_subscription_name" {
  description = "Name of the transactions dead-letter Pub/Sub subscription"
  value       = module.pubsub.transactions_dlq_subscription_name
}

output "cloud_sql_instance_name" {
  description = "Cloud SQL instance name (null when disabled)"
  value       = try(module.cloud_sql[0].instance_name, null)
}

output "cloud_sql_connection_name" {
  description = "Cloud SQL instance connection name (null when disabled)"
  value       = try(module.cloud_sql[0].instance_connection_name, null)
}

output "cloud_sql_private_ip" {
  description = "Private IP address of the Cloud SQL instance (null when disabled)"
  value       = try(module.cloud_sql[0].private_ip_address, null)
}

output "cloud_sql_database_name" {
  description = "Core banking database name (null when disabled)"
  value       = try(module.cloud_sql[0].database_name, null)
}

output "cloud_sql_db_user" {
  description = "Application database user name (null when disabled)"
  value       = try(module.cloud_sql[0].db_user, null)
}

output "cloud_sql_db_password" {
  description = "Generated password for the application database user (null when disabled)"
  value       = try(module.cloud_sql[0].db_password, null)
  sensitive   = true
}

output "cloud_sql_password_secret_id" {
  description = "Secret Manager secret ID storing the Cloud SQL password (null when disabled)"
  value       = try(module.cloud_sql[0].db_password_secret_id, null)
}

output "dataproc_cluster_name" {
  description = "Dataproc cluster name (null when disabled)"
  value       = try(module.dataproc[0].cluster_name, null)
}

output "dataproc_cluster_region" {
  description = "Dataproc cluster region (null when disabled)"
  value       = try(module.dataproc[0].region, null)
}

output "dataproc_staging_bucket" {
  description = "Dataproc staging bucket name (null when disabled)"
  value       = try(module.dataproc[0].staging_bucket, null)
}

output "dataflow_worker_sa_email" {
  description = "Email of the Dataflow worker service account"
  value       = module.dataflow.worker_sa_email
}

output "dataflow_staging_location" {
  description = "GCS path for Dataflow job staging files"
  value       = module.dataflow.staging_location
}

output "dataflow_temp_location" {
  description = "GCS path for Dataflow job temporary files"
  value       = module.dataflow.temp_location
}

output "artifact_registry_repo_url" {
  description = "Artifact Registry Docker repository URL"
  value       = module.cicd.artifact_registry_repo_url
}

output "cloudbuild_trigger_id" {
  description = "Cloud Build GitHub trigger ID (null until enable_github_trigger = true)"
  value       = module.cicd.trigger_id
}

output "composer_environment_name" {
  description = "Cloud Composer environment name (null when disabled)"
  value       = try(module.composer[0].environment_name, null)
}

output "composer_airflow_uri" {
  description = "URL of the Airflow web UI (null when disabled)"
  value       = try(module.composer[0].airflow_uri, null)
}

output "composer_dag_gcs_prefix" {
  description = "GCS bucket prefix where Airflow DAGs are stored (null when disabled)"
  value       = try(module.composer[0].dag_gcs_prefix, null)
}
