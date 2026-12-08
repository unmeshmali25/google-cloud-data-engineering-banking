output "artifact_registry_repo_id" {
  description = "Artifact Registry Docker repository resource ID"
  value       = google_artifact_registry_repository.docker.id
}

output "artifact_registry_repo_url" {
  description = "Artifact Registry Docker repository URL"
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.docker.repository_id}"
}

output "trigger_id" {
  description = "Cloud Build GitHub trigger ID (null until enable_github_trigger = true)"
  value       = try(google_cloudbuild_trigger.main[0].trigger_id, null)
}

output "trigger_name" {
  description = "Cloud Build GitHub trigger name (null until enable_github_trigger = true)"
  value       = try(google_cloudbuild_trigger.main[0].name, null)
}
