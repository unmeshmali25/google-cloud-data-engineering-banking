variable "project_id" {
  description = "GCP project ID for the banking data platform lab"
  type        = string
}

variable "region" {
  description = "Primary GCP region"
  type        = string
  default     = "us-central1"
}

variable "environment" {
  description = "Environment name used in resource naming"
  type        = string
  default     = "lab"
}

variable "labels" {
  description = "Common labels applied to supported resources"
  type        = map(string)
  default = {
    project     = "banking-data-platform"
    environment = "lab"
    managed_by  = "terraform"
  }
}

variable "enable_cloud_sql" {
  description = "Enable the Cloud SQL PostgreSQL instance (billable while running; keep false when idle)"
  type        = bool
  default     = false
}

variable "enable_dataproc" {
  description = "Enable the Dataproc single-node Spark cluster (billable while running; keep false when idle)"
  type        = bool
  default     = false
}

variable "enable_github_trigger" {
  description = "Enable Cloud Build GitHub trigger (requires one-time GitHub App link in GCP Console)"
  type        = bool
  default     = false
}

variable "enable_composer" {
  description = "Enable Cloud Composer 2 environment (highest billable service; keep false when idle)"
  type        = bool
  default     = false
}
