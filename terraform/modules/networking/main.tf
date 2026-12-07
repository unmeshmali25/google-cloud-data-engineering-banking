# VPC / subnet for Cloud SQL private IP, Dataproc, and Composer.
# Keep lab networking minimal to control cost.

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}
