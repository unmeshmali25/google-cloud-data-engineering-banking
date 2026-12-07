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
