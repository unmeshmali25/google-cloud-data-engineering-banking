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

variable "subnet_self_link" {
  description = "VPC subnetwork self_link for private Dataflow worker VMs"
  type        = string
}

variable "staging_bucket_name" {
  description = "GCS bucket name used for Dataflow staging and temporary files"
  type        = string
}

variable "composer_sa_email" {
  description = "Cloud Composer service account email allowed to submit Dataflow jobs"
  type        = string
}
