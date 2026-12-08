# Agent Instructions

Project-specific context and guardrails automatically loaded across coding sessions.

## Architecture
- **Platform:** End-to-end banking data platform on GCP (`us-central1`, `lab` environment, `banking-lab` naming prefix).
- **Sources:** Cloud SQL PostgreSQL 15 (`core_banking` OLTP) and Cloud Pub/Sub (`banking-lab-transactions` + dead-letter queue).
- **Ingestion:** Cloud Dataflow (Apache Beam) moves Cloud SQL (batch) and Pub/Sub (streaming) into GCS raw landing (`banking-lab-raw-*`).
- **Processing & Warehouse:** Cloud Dataproc (PySpark) transforms GCS raw files into BigQuery Medallion datasets (`banking_lab_bronze` -> `banking_lab_silver` with SCD Type 2 -> `banking_lab_gold` facts & dimensions).
- **Orchestration & CI/CD:** Cloud Composer 2 (Airflow) orchestrates pipelines; Cloud Build (`cloudbuild.yaml`) + Artifact Registry (`banking-lab-docker`) handle CI/CD.

## Cost & Security Guardrails
- **Keep idle cost at $0:** Hourly-billed modules (`cloud_sql`, `dataproc`, `composer`) are gated behind `enable_cloud_sql`, `enable_dataproc`, and `enable_composer` (all `false` by default). **Never** run `terraform apply` with any of these set to `true` unless the user explicitly asks to spin them up.
- **Never commit local/secret files:** `NOTES.md`, `terraform/environments/lab/terraform.tfvars`, and `*.tfstate*` must stay gitignored and untracked.
- **IAM:** Always use non-authoritative `*_iam_member` resources (never `*_iam_binding` or `*_iam_policy`).
- **APIs:** Keep `google_project_service` sets separated by layer in `terraform/environments/lab/apis.tf` with `disable_on_destroy = false`.

## Repository Layout
- `terraform/environments/lab/` — Lab root composition (`apis.tf`, `main.tf`, `variables.tf`, `outputs.tf`, `providers.tf`, `terraform.tfvars.example`).
- `terraform/modules/` — 10 env-agnostic modules: `iam`, `networking`, `storage`, `bigquery`, `pubsub`, `cloud_sql`, `dataproc`, `dataflow`, `cicd`, `composer`.
- `cloudbuild.yaml` — Starter Cloud Build pipeline (`CLOUD_LOGGING_ONLY` under `banking-lab-cicd-sa`).
- `NOTES.md` — Local-only (gitignored) running study notes and PR log.

## Workflow & Style Preferences
- Work on feature branches (`feat/...`, `docs/...`), always write PR descriptions using the `pr-writer` skill before opening PRs against `main` with `gh pr create`, and wait for merge before syncing `main` and deleting the local branch.
- Before Terraform PRs, verify with `terraform fmt -check -recursive terraform`, `terraform validate`, and `terraform plan` (plus a dry-run `-var="enable_<service>=true"` plan for cost-gated modules without applying).
- After a PR is merged, update local `NOTES.md` (`## PR Log`, subsectioned by PR with a **single-line what + why**), sync `main`, and delete the merged local branch.
- Keep conceptual explanations short and plain. Keep `README.md` high-level and scannable (no Mermaid diagrams unless requested).
