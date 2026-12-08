output "bronze_dataset_id" {
  description = "BigQuery dataset ID for the Bronze layer"
  value       = google_bigquery_dataset.bronze.dataset_id
}

output "silver_dataset_id" {
  description = "BigQuery dataset ID for the Silver layer"
  value       = google_bigquery_dataset.silver.dataset_id
}

output "gold_dataset_id" {
  description = "BigQuery dataset ID for the Gold layer"
  value       = google_bigquery_dataset.gold.dataset_id
}
