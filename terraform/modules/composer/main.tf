# Cloud Composer (Airflow) for orchestrating batch + streaming pipelines.
# Expensive in lab — implement last / tear down when idle.

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}
