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
