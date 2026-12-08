output "cluster_name" {
  description = "Dataproc cluster name"
  value       = google_dataproc_cluster.spark.name
}

output "region" {
  description = "Dataproc cluster region"
  value       = google_dataproc_cluster.spark.region
}

output "staging_bucket" {
  description = "GCS bucket used for Dataproc staging and temporary files"
  value       = google_dataproc_cluster.spark.cluster_config[0].staging_bucket
}
