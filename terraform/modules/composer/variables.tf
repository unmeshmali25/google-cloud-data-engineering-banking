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

variable "network_self_link" {
  description = "VPC network self_link for Cloud Composer"
  type        = string
}

variable "subnet_self_link" {
  description = "VPC subnetwork self_link for Cloud Composer"
  type        = string
}

variable "pods_range_name" {
  description = "Secondary IP range name for GKE pods"
  type        = string
}

variable "services_range_name" {
  description = "Secondary IP range name for GKE services"
  type        = string
}

variable "service_account_email" {
  description = "Least-privilege runtime service account email for Cloud Composer"
  type        = string
}

variable "image_version" {
  description = "Cloud Composer 2 image version"
  type        = string
  default     = "composer-2-airflow-2"
}

variable "environment_size" {
  description = "Composer 2 environment size"
  type        = string
  default     = "ENVIRONMENT_SIZE_SMALL"
}

variable "airflow_env_variables" {
  description = "Environment variables injected into Airflow workers/scheduler for DAGs"
  type        = map(string)
  default     = {}
}
