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

variable "subnet_cidr" {
  description = "Primary subnet CIDR range"
  type        = string
  default     = "10.10.0.0/20"
}

variable "pods_cidr" {
  description = "Secondary CIDR range for GKE/Composer pods"
  type        = string
  default     = "10.20.0.0/16"
}

variable "services_cidr" {
  description = "Secondary CIDR range for GKE/Composer services"
  type        = string
  default     = "10.30.0.0/20"
}

variable "private_service_prefix_length" {
  description = "CIDR prefix length allocated for Private Service Access (Cloud SQL)"
  type        = number
  default     = 20
}
