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

variable "force_destroy" {
  description = "Allow Terraform to destroy non-empty lab buckets"
  type        = bool
  default     = true
}

variable "archive_nearline_age_days" {
  description = "Days after creation before archive objects move to NEARLINE"
  type        = number
  default     = 30
}

variable "archive_delete_age_days" {
  description = "Days after creation before archive objects are deleted"
  type        = number
  default     = 90
}
