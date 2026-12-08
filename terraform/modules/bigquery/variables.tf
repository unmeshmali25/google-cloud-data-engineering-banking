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

variable "delete_contents_on_destroy" {
  description = "Allow Terraform to delete tables when destroying lab datasets"
  type        = bool
  default     = true
}
