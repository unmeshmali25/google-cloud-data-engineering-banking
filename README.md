# End-to-End Banking Data Platform on Google Cloud

This repository builds a production-style banking data platform on **Google Cloud Platform (GCP)**, inspired by [*A Real Banking Project on Google Cloud for Data Engineers*](https://www.udemy.com/course/end-to-end-gcp-data-engineering-project-banking-domain/). It unifies batch core-banking records and real-time financial transactions into an analytics-ready **Medallion Lakehouse (Bronze → Silver → Gold)** with Fact/Dimension modeling and Slowly Changing Dimension (SCD Type 2) history tracking.

All cloud infrastructure is provisioned reproducibly with **Terraform** using least-privilege IAM, private VPC networking, and built-in **cost gates** so the lab environment stays at **$0 when idle**.

## How the Platform Works

```mermaid
flowchart LR
  subgraph Sources["Banking Sources"]
    SQL["Cloud SQL (Core Banking)"]
    PS["Cloud Pub/Sub (Live Events)"]
  end

  subgraph Ingest["Ingestion & Quality"]
    DFB["Dataflow (Batch)"]
    GCS["Cloud Storage (Raw)"]
    DP["Dataproc (PySpark)"]
    DFS["Dataflow (Streaming)"]
  end

  subgraph Lakehouse["BigQuery Lakehouse"]
    BR["Bronze (Raw)"]
    SI["Silver (Cleansed & History)"]
    GO["Gold (Executive Analytics)"]
  end

  SQL --> DFB --> GCS --> DP --> BR
  PS --> DFS --> BR
  BR --> SI --> GO
```

1. **Ingest (Batch + Streaming):** Transactional banking records from **Cloud SQL (PostgreSQL)** and real-time transaction events from **Cloud Pub/Sub** are ingested into **Google Cloud Storage (GCS)** raw landing zones using serverless **Cloud Dataflow (Apache Beam)**.
2. **Transform & Model (Medallion):** **Cloud Dataproc (PySpark)** cleanses, validates, and transforms raw data into **BigQuery** across three layers — **Bronze** (raw), **Silver** (deduplicated, SCD Type 2 history), and **Gold** (BI-ready facts and dimensions).
3. **Orchestrate & Deploy:** **Cloud Composer (Airflow)** schedules end-to-end pipeline dependencies, while **Cloud Build** and **Artifact Registry** automate deployments from GitHub.

## GCP Architecture Overview

| Service | Layer | Purpose |
| --- | --- | --- |
| **VPC & Private Networking** | Foundation | Isolated custom VPC with Private Google Access, Private Service Access peering, and GKE secondary CIDRs. |
| **IAM & Service Accounts** | Security | Dedicated least-privilege service accounts per workload (Dataproc, Dataflow, Composer, Pub/Sub, CI/CD). |
| **Cloud SQL (PostgreSQL 15)** | Source (OLTP) | Private-IP operational core-banking database (customers, accounts, transactions). |
| **Cloud Pub/Sub** | Source (Streaming) | Decoupled real-time event backbone with dead-letter queue (DLQ) retry handling. |
| **Google Cloud Storage (GCS)** | Data Lake | Raw landing, pipeline scripts/staging, and lifecycle-managed archive buckets. |
| **Cloud Dataflow (Apache Beam)** | Ingestion | Serverless batch and streaming ingestion from Cloud SQL and Pub/Sub into GCS. |
| **Cloud Dataproc (PySpark)** | Processing | Managed Spark compute for cleansing, data-quality checks, and SCD Type 2 transforms into BigQuery. |
| **BigQuery** | Data Warehouse | Serverless analytical warehouse hosting Bronze, Silver, and Gold datasets. |
| **Cloud Composer 2 (Airflow)** | Orchestration | Managed Airflow environment coordinating multi-step data pipelines. |
| **Cloud Build & Artifact Registry** | CI/CD | Automated build/sync pipeline and Docker image repository with cleanup policies. |

## Cost-Control Highlights

- **$0 Idle Baseline:** Networking, IAM, GCS, BigQuery, Pub/Sub, Dataflow prerequisites, Artifact Registry, and Cloud Build incur $0 while idle.
- **On-Demand Compute Gates:** Hourly-billed services (`enable_cloud_sql`, `enable_dataproc`, `enable_composer`) default to `false` in Terraform so they are created only during active lab sessions and torn down cleanly afterward.
- **Built-In Safeguards:** Dataproc includes a 30-minute idle auto-delete TTL, GCS/Artifact Registry enforce retention cleanup policies, and Cloud SQL uses a random name suffix for clean teardown/recreate cycles.

## Repository Structure

```text
├── terraform/
│   ├── environments/lab/   # Lab environment wiring, APIs, variables, and cost gates
│   └── modules/            # 10 reusable GCP Terraform modules
├── db/                     # Alembic migrations & deterministic Core Banking PostgreSQL seeds
├── sql/bigquery/           # Parameterized BigQuery DDLs, metadata seeds, Silver & Gold transforms
├── pipelines/
│   ├── dataflow/           # Apache Beam batch Cloud SQL CDC & Pub/Sub streaming pipelines
│   └── dataproc/           # PySpark GCS Parquet -> BigQuery Bronze ingestion & DQ checks
├── scripts/                # BigQuery DDL/transform runners & Pub/Sub synthetic producer
├── airflow/
│   ├── dags/               # Cloud Composer 2 orchestration DAGs and shared config
│   └── tests/              # Offline SQL render & Airflow DagBag integrity tests
├── cloudbuild.yaml         # Cloud Build validation & GCS asset sync pipeline
└── AGENTS.md               # Coding-agent context and safety guardrails
```

## Quick Start (Infrastructure)

```bash
cp terraform/environments/lab/terraform.tfvars.example terraform/environments/lab/terraform.tfvars
terraform -chdir=terraform/environments/lab init
terraform -chdir=terraform/environments/lab plan
terraform -chdir=terraform/environments/lab apply
```

To spin up an hourly-billed service for a lab session (and tear it back down afterward):

```bash
terraform -chdir=terraform/environments/lab apply -var="enable_cloud_sql=true"
terraform -chdir=terraform/environments/lab apply -var="enable_cloud_sql=false"
```
