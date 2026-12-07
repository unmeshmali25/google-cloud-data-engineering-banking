output "dataproc_sa_email" {
  description = "Email of the Dataproc runtime service account"
  value       = google_service_account.dataproc.email
}

output "composer_sa_email" {
  description = "Email of the Cloud Composer runtime service account"
  value       = google_service_account.composer.email
}

output "pubsub_consumer_sa_email" {
  description = "Email of the Pub/Sub consumer service account"
  value       = google_service_account.pubsub_consumer.email
}

output "cicd_sa_email" {
  description = "Email of the Cloud Build CI/CD service account"
  value       = google_service_account.cicd.email
}
