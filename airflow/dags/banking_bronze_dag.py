"""Ephemeral Dataproc PySpark DAG: GCS Parquet -> BigQuery Bronze + DQ & audit."""

from __future__ import annotations

import logging
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocSubmitJobOperator,
)
from airflow.utils.trigger_rule import TriggerRule

from banking_config import (
    BRONZE_DATASET,
    DATAPROC_SA,
    DEFAULT_ARGS,
    METADATA_DATASET,
    PROJECT_ID,
    REGION,
    SCRIPTS_BUCKET,
    START_DATE,
    SUBNET_SELF_LINK,
)

LOGGER = logging.getLogger(__name__)
CLUSTER_NAME = "banking-lab-bronze-{{ ts_nodash | lower }}"
PYSPARK_MAIN_FILE = f"gs://{SCRIPTS_BUCKET}/pipelines/dataproc/bronze_gcs_to_bq.py"

GCE_CLUSTER_CONFIG: dict[str, Any] = {
    "internal_ip_only": True,
    "service_account": DATAPROC_SA,
    "service_account_scopes": ["https://www.googleapis.com/auth/cloud-platform"],
    "tags": ["banking-lab-dataproc"],
}
if SUBNET_SELF_LINK:
    GCE_CLUSTER_CONFIG["subnetwork_uri"] = SUBNET_SELF_LINK

CLUSTER_CONFIG: dict[str, Any] = {
    "config_bucket": SCRIPTS_BUCKET,
    "temp_bucket": SCRIPTS_BUCKET,
    "gce_cluster_config": GCE_CLUSTER_CONFIG,
    "master_config": {
        "num_instances": 1,
        "machine_type_uri": "e2-standard-2",
        "disk_config": {
            "boot_disk_type": "pd-standard",
            "boot_disk_size_gb": 30,
        },
    },
    "worker_config": {
        "num_instances": 0,
    },
    "software_config": {
        "image_version": "2.2-debian12",
        "properties": {"dataproc:dataproc.allow.zero.workers": "true"},
    },
    "lifecycle_config": {
        "idle_delete_ttl": {"seconds": 1800},
    },
}


@task(task_id="delete_dataproc_cluster", trigger_rule=TriggerRule.ALL_DONE)
def delete_dataproc_cluster(cluster_name: str) -> None:
    """Delete the ephemeral Dataproc cluster, ignoring NotFound if creation failed."""
    from airflow.providers.google.cloud.hooks.dataproc import DataprocHook
    from google.api_core.exceptions import NotFound

    hook = DataprocHook()
    try:
        hook.delete_cluster(
            project_id=PROJECT_ID,
            region=REGION,
            cluster_name=cluster_name,
        )
    except NotFound:
        LOGGER.info(
            "Dataproc cluster %s already absent in %s/%s; skipping deletion.",
            cluster_name,
            PROJECT_ID,
            REGION,
        )


with DAG(
    dag_id="banking_bronze_dag",
    description="Spin up ephemeral Dataproc cluster, load GCS Parquet into Bronze, then delete cluster",
    start_date=START_DATE,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["banking", "bronze", "dataproc", "pyspark"],
) as dag:
    start = EmptyOperator(task_id="start")

    create_dataproc_cluster = DataprocCreateClusterOperator(
        task_id="create_dataproc_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        cluster_config=CLUSTER_CONFIG,
    )

    submit_bronze_pyspark_job = DataprocSubmitJobOperator(
        task_id="submit_bronze_pyspark_job",
        project_id=PROJECT_ID,
        region=REGION,
        job={
            "reference": {"project_id": PROJECT_ID},
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": PYSPARK_MAIN_FILE,
                "args": [
                    f"--project-id={PROJECT_ID}",
                    f"--bronze-dataset={BRONZE_DATASET}",
                    f"--metadata-dataset={METADATA_DATASET}",
                    f"--temp-bucket={SCRIPTS_BUCKET}",
                    "--run-id={{ run_id }}",
                ],
            },
        },
    )

    delete_cluster = delete_dataproc_cluster(cluster_name=CLUSTER_NAME)

    end = EmptyOperator(task_id="end")

    start >> create_dataproc_cluster >> submit_bronze_pyspark_job >> delete_cluster
    [submit_bronze_pyspark_job, delete_cluster] >> end
