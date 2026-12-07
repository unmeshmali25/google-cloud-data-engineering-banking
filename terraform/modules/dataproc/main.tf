# Dataproc (PySpark) for cleansing, DQ checks, and SCD Type 2 transforms.
# Prefer ephemeral / on-demand clusters in lab to control cost.

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}
