# Cloud Build + Artifact Registry for CI/CD of pipeline code and custom images.

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}

resource "google_artifact_registry_repository" "docker" {
  project                = var.project_id
  location               = var.region
  repository_id          = "${var.name_prefix}-docker"
  description            = "Docker images for banking data platform pipelines (${var.name_prefix})"
  format                 = "DOCKER"
  labels                 = var.labels
  cleanup_policy_dry_run = false

  cleanup_policies {
    id     = "keep-recent"
    action = "KEEP"

    most_recent_versions {
      keep_count = 5
    }
  }

  cleanup_policies {
    id     = "delete-untagged"
    action = "DELETE"

    condition {
      tag_state  = "UNTAGGED"
      older_than = "604800s"
    }
  }
}

resource "google_cloudbuild_trigger" "main" {
  count = var.enable_github_trigger ? 1 : 0

  project         = var.project_id
  location        = var.region
  name            = "${var.name_prefix}-deploy-main"
  description     = "Deploy banking pipeline assets on push to main"
  service_account = "projects/${var.project_id}/serviceAccounts/${var.cicd_sa_email}"
  filename        = var.cloudbuild_filename

  github {
    owner = var.github_owner
    name  = var.github_repo

    push {
      branch = "^main$"
    }
  }

  substitutions = {
    _SCRIPTS_BUCKET       = var.scripts_bucket_name
    _ARTIFACT_REPO        = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.docker.repository_id}"
    _COMPOSER_DAGS_BUCKET = trimsuffix(trimsuffix(trimprefix(var.composer_dag_gcs_prefix, "gs://"), "/"), "/dags")
  }
}
