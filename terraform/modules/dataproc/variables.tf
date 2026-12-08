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
  description = "VPC subnetwork self_link for private Dataproc VMs"
  type        = string
}

variable "service_account_email" {
  description = "Least-privilege runtime service account email for Dataproc VMs"
  type        = string
}

variable "staging_bucket_name" {
  description = "GCS bucket name for Dataproc staging and temporary files"
  type        = string
}

variable "image_version" {
  description = "Dataproc image version"
  type        = string
  default     = "2.2-debian12"
}

variable "master_machine_type" {
  description = "Machine type for the master node"
  type        = string
  default     = "e2-standard-2"
}

variable "master_disk_size_gb" {
  description = "Boot disk size in GB for the master node (Dataproc minimum is 30)"
  type        = number
  default     = 30
}

variable "num_workers" {
  description = "Number of worker nodes (0 for cost-minimized single-node lab cluster)"
  type        = number
  default     = 0
}

variable "worker_machine_type" {
  description = "Machine type for worker nodes when num_workers > 0"
  type        = string
  default     = "e2-standard-2"
}

variable "worker_disk_size_gb" {
  description = "Boot disk size in GB for worker nodes when num_workers > 0"
  type        = number
  default     = 30
}

variable "idle_delete_ttl" {
  description = "Idle duration before Dataproc automatically deletes the cluster (safety net)"
  type        = string
  default     = "1800s"
}
