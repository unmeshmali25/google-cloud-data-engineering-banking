output "worker_sa_email" {
  description = "Email of the Dataflow worker service account"
  value       = google_service_account.dataflow.email
}

output "staging_location" {
  description = "GCS path for Dataflow job staging files"
  value       = "gs://${var.staging_bucket_name}/dataflow/staging"
}

output "temp_location" {
  description = "GCS path for Dataflow job temporary files"
  value       = "gs://${var.staging_bucket_name}/dataflow/temp"
}

output "subnetwork" {
  description = "VPC subnetwork self_link for private Dataflow workers"
  value       = var.subnet_self_link
}
