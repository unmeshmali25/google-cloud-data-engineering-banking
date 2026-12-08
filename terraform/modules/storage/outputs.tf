output "raw_bucket_name" {
  description = "Name of the raw landing GCS bucket"
  value       = google_storage_bucket.raw.name
}

output "raw_bucket_url" {
  description = "GCS URL of the raw landing bucket"
  value       = google_storage_bucket.raw.url
}

output "scripts_bucket_name" {
  description = "Name of the scripts/staging GCS bucket"
  value       = google_storage_bucket.scripts.name
}

output "scripts_bucket_url" {
  description = "GCS URL of the scripts/staging bucket"
  value       = google_storage_bucket.scripts.url
}

output "archive_bucket_name" {
  description = "Name of the archive GCS bucket"
  value       = google_storage_bucket.archive.name
}

output "archive_bucket_url" {
  description = "GCS URL of the archive bucket"
  value       = google_storage_bucket.archive.url
}
