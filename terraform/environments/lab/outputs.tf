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
