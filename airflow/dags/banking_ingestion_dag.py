"""Batch CDC ingestion DAG: Cloud SQL PostgreSQL -> GCS Parquet via Dataflow."""

from __future__ import annotations

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.providers.apache.beam.hooks.beam import BeamRunnerType
from airflow.providers.apache.beam.operators.beam import BeamRunPythonPipelineOperator

from banking_config import (
    CLOUDSQL_CONNECTION_NAME,
    CLOUDSQL_DB_NAME,
    CLOUDSQL_DB_USER,
    CLOUDSQL_PASSWORD_SECRET,
    DATAFLOW_SA,
    DEFAULT_ARGS,
    METADATA_DATASET,
    PROJECT_ID,
    RAW_BUCKET,
    REGION,
    SCRIPTS_BUCKET,
    START_DATE,
    SUBNET_SELF_LINK,
)

PIPELINE_PY_FILE = f"gs://{SCRIPTS_BUCKET}/pipelines/dataflow/cloudsql_cdc_pipeline.py"

PIPELINE_OPTIONS: dict[str, str] = {
    "project-id": PROJECT_ID,
    "region": REGION,
    "metadata-dataset": METADATA_DATASET,
    "raw-bucket": RAW_BUCKET,
    "scripts-bucket": SCRIPTS_BUCKET,
    "service-account-email": DATAFLOW_SA,
    "instance-connection-name": "{{ dag_run.conf.get('instance_connection_name') or params.instance_connection_name }}",
    "db-name": CLOUDSQL_DB_NAME,
    "db-user": CLOUDSQL_DB_USER,
    "db-password-secret": CLOUDSQL_PASSWORD_SECRET,
    "ip-type": "PRIVATE",
}
if SUBNET_SELF_LINK:
    PIPELINE_OPTIONS["subnetwork"] = SUBNET_SELF_LINK

with DAG(
    dag_id="banking_ingestion_dag",
    description="Extract incremental Cloud SQL PostgreSQL tables to GCS Parquet via Dataflow",
    start_date=START_DATE,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "instance_connection_name": Param(
            CLOUDSQL_CONNECTION_NAME,
            type="string",
            description="Cloud SQL instance connection name (project:region:instance)",
        )
    },
    tags=["banking", "cdc", "dataflow", "batch"],
) as dag:
    start = EmptyOperator(task_id="start")

    run_cloudsql_cdc_dataflow = BeamRunPythonPipelineOperator(
        task_id="run_cloudsql_cdc_dataflow",
        runner=BeamRunnerType.DataflowRunner,
        py_file=PIPELINE_PY_FILE,
        py_interpreter="python3",
        py_system_site_packages=False,
        py_requirements=[
            "apache-beam[gcp]>=2.59,<3.0",
            "cloud-sql-python-connector[pg8000]>=1.12,<2.0",
            "google-cloud-bigquery>=3.25,<4.0",
            "google-cloud-secret-manager>=2.20,<3.0",
            "pyarrow>=14.0",
            "SQLAlchemy>=2.0.36,<3.0",
        ],
        pipeline_options=PIPELINE_OPTIONS,
        dataflow_config={
            "location": REGION,
            "job_name": "banking-lab-cloudsql-cdc-{{ ts_nodash | lower }}",
            "wait_until_finished": True,
        },
    )

    end = EmptyOperator(task_id="end")

    start >> run_cloudsql_cdc_dataflow >> end
