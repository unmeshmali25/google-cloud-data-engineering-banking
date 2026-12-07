# GCS data lake / staging buckets (raw landing, scripts, archives).

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}
