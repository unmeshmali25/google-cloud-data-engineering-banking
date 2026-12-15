"""Manual lifecycle DAG to drain and stop the running streaming Dataflow job."""

from __future__ import annotations

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.dataflow import DataflowStopJobOperator

from banking_config import (
    DEFAULT_ARGS,
    PROJECT_ID,
    REGION,
    START_DATE,
    STREAMING_JOB_NAME,
)

with DAG(
    dag_id="banking_streaming_stop_dag",
    description="Drain and stop the Pub/Sub streaming Dataflow job",
    start_date=START_DATE,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["banking", "streaming", "dataflow", "lifecycle"],
) as dag:
    start = EmptyOperator(task_id="start")

    drain_streaming_dataflow = DataflowStopJobOperator(
        task_id="drain_streaming_dataflow",
        project_id=PROJECT_ID,
        location=REGION,
        job_name_prefix=STREAMING_JOB_NAME,
        drain_pipeline=True,
    )

    end = EmptyOperator(task_id="end")

    start >> drain_streaming_dataflow >> end
