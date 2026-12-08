output "environment_name" {
  description = "Cloud Composer environment name"
  value       = google_composer_environment.pipeline.name
}

output "airflow_uri" {
  description = "URL of the Airflow web UI"
  value       = google_composer_environment.pipeline.config[0].airflow_uri
}

output "dag_gcs_prefix" {
  description = "GCS bucket prefix where Airflow DAGs are stored"
  value       = google_composer_environment.pipeline.config[0].dag_gcs_prefix
}
