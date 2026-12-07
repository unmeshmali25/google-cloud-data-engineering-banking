# Cloud Build + GitHub connection for CI/CD of infra and pipeline code.

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}
