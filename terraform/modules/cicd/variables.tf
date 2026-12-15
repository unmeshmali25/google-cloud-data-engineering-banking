variable "project_id" {
  type = string
}

variable "region" {
  type = string
}

variable "name_prefix" {
  type = string
}

variable "labels" {
  type    = map(string)
  default = {}
}

variable "cicd_sa_email" {
  description = "Cloud Build service account email"
  type        = string
}

variable "scripts_bucket_name" {
  description = "GCS scripts bucket name passed to Cloud Build substitutions"
  type        = string
}

variable "composer_dag_gcs_prefix" {
  description = "Cloud Composer DAGs GCS prefix (empty when Composer is disabled)"
  type        = string
  default     = ""
}

variable "enable_github_trigger" {
  description = "Create the GitHub push trigger (requires one-time GitHub App authorization in GCP Console)"
  type        = bool
  default     = false
}

variable "github_owner" {
  description = "GitHub repository owner"
  type        = string
  default     = "unmeshmali25"
}

variable "github_repo" {
  description = "GitHub repository name"
  type        = string
  default     = "google-cloud-data-engineering-banking"
}

variable "cloudbuild_filename" {
  description = "Path to the Cloud Build config file in the repository"
  type        = string
  default     = "cloudbuild.yaml"
}
