# IAM & service accounts for least-privilege pipeline access.
# Planned: runtime SAs for Dataproc, Composer, Cloud Build, and Pub/Sub consumers.

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}
