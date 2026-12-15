"""Manual launcher DAG for Pub/Sub -> DLQ / BigQuery Bronze streaming Dataflow."""

from __future__ import annotations

from typing import Any

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.apache.beam.hooks.beam import BeamRunnerType
from airflow.providers.apache.beam.operators.beam import BeamRunPythonPipelineOperator
from airflow.providers.google.cloud.operators.dataflow import CheckJobRunning

from banking_config import (
    BRONZE_DATASET,
    DATAFLOW_SA,
    DEFAULT_ARGS,
    PROJECT_ID,
    PUBSUB_DLQ_TOPIC,
    PUBSUB_SUBSCRIPTION,
    REGION,
    SCRIPTS_BUCKET,
    START_DATE,
    STREAMING_JOB_NAME,
    SUBNET_SELF_LINK,
)

STREAMING_PY_FILE = f"gs://{SCRIPTS_BUCKET}/pipelines/dataflow/streaming_transactions_pipeline.py"

PIPELINE_OPTIONS: dict[str, Any] = {
    "project-id": PROJECT_ID,
    "region": REGION,
    "bronze-dataset": BRONZE_DATASET,
    "scripts-bucket": SCRIPTS_BUCKET,
    "input-subscription": PUBSUB_SUBSCRIPTION,
    "deadletter-topic": PUBSUB_DLQ_TOPIC,
    "output-table": f"{PROJECT_ID}:{BRONZE_DATASET}.bronze_streaming_transactions",
    "service-account-email": DATAFLOW_SA,
    "no-wait": True,
}
if SUBNET_SELF_LINK:
    PIPELINE_OPTIONS["subnetwork"] = SUBNET_SELF_LINK

with DAG(
    dag_id="banking_streaming_ingestion_dag",
    description="Launch unbounded Dataflow streaming pipeline for Pub/Sub transactions",
    start_date=START_DATE,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["banking", "streaming", "dataflow", "pubsub"],
) as dag:
    start = EmptyOperator(task_id="start")

    launch_streaming_dataflow = BeamRunPythonPipelineOperator(
        task_id="launch_streaming_dataflow",
        runner=BeamRunnerType.DataflowRunner,
        py_file=STREAMING_PY_FILE,
        py_interpreter="python3",
        py_system_site_packages=False,
        py_requirements=["apache-beam[gcp]>=2.59,<3.0"],
        pipeline_options=PIPELINE_OPTIONS,
        dataflow_config={
            "location": REGION,
            "job_name": STREAMING_JOB_NAME,
            "append_job_name": False,
            "check_if_running": CheckJobRunning.FinishIfRunning,
            "wait_until_finished": False,
        },
    )

    end = EmptyOperator(task_id="end")

    start >> launch_streaming_dataflow >> end
