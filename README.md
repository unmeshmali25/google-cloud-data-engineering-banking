# End-to-End GCP Data Engineering Project — Banking Domain

## Purpose

This project implements an end-to-end banking data platform on Google Cloud Platform (GCP), following the Udemy course [*A Real Banking Project on Google Cloud for Data Engineers*](https://www.udemy.com/course/end-to-end-gcp-data-engineering-project-banking-domain/). It ingests both batch core-banking records and real-time financial transactions into a **Medallion Architecture (Bronze → Silver → Gold)** with Fact/Dimension modeling and SCD Type 2 history tracking, provisioned reproducibly using **Terraform**.

## Services & Why We Use Them

| Service | Role | Why We Use It |
| --- | --- | --- |
| **Cloud SQL** | Transactional source database (OLTP) | Simulates a core banking operational database (customers, accounts, transactions) for batch ingestion. |
| **Cloud Pub/Sub** | Real-time event ingestion | Reliable, decoupled messaging backbone for streaming live financial transactions. |
| **Google Cloud Storage (GCS)** | Data Lake & staging layer | Durable, low-cost object storage for raw landing files, scripts, and staging zones. |
| **Cloud Dataflow (Apache Beam)** | Serverless batch & streaming ingestion | Moves batch records from Cloud SQL and streaming events from Pub/Sub into GCS raw landing zones. |
| **Cloud Dataproc (PySpark)** | Distributed processing | Managed Apache Spark for scalable cleansing, data-quality checks, and SCD Type 2 transformations. |
| **BigQuery** | Enterprise Data Warehouse | Serverless analytical warehouse hosting Bronze, Silver, and Gold datasets for SQL analytics and BI reporting. |
| **Cloud Composer (Apache Airflow)** | Workflow orchestration | Managed Airflow to schedule, monitor, and manage pipeline dependencies. |
| **Cloud Build & GitHub** | CI/CD | Automates testing and deployment of pipeline and infrastructure changes. |
| **IAM & Service Accounts** | Security & access control | Enforces least-privilege permissions across all pipeline components. |
| **Terraform** | Infrastructure as Code (IaC) | Commissions, version-controls, and tears down GCP resources reproducibly while keeping lab costs controlled. |
