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

variable "network_id" {
  description = "VPC network ID for Private Service Access private IP"
  type        = string
}

variable "database_version" {
  description = "Cloud SQL engine version"
  type        = string
  default     = "POSTGRES_15"
}

variable "tier" {
  description = "Cloud SQL machine tier"
  type        = string
  default     = "db-f1-micro"
}

variable "disk_size_gb" {
  description = "Cloud SQL disk size in GB"
  type        = number
  default     = 10
}

variable "database_name" {
  description = "Default application database name"
  type        = string
  default     = "core_banking"
}

variable "db_user" {
  description = "Application database user name"
  type        = string
  default     = "banking_app"
}

variable "secret_accessor_service_accounts" {
  description = "Map of logical name to service account email granted roles/secretmanager.secretAccessor on the DB password secret"
  type        = map(string)
  default     = {}
}
