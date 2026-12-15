"""Master orchestration DAG chaining ingestion -> bronze -> silver -> gold."""

from __future__ import annotations

from datetime import timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from banking_config import DEFAULT_ARGS, MASTER_DAG_SCHEDULE, START_DATE

with DAG(
    dag_id="banking_master_dag",
    description="End-to-end batch orchestration: Cloud SQL CDC -> Bronze -> Silver -> Gold",
    start_date=START_DATE,
    schedule=MASTER_DAG_SCHEDULE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["banking", "master", "orchestration"],
) as dag:
    start = EmptyOperator(task_id="start")

    trigger_ingestion_dag = TriggerDagRunOperator(
        task_id="trigger_ingestion_dag",
        trigger_dag_id="banking_ingestion_dag",
        conf={
            "instance_connection_name": "{{ dag_run.conf.get('instance_connection_name', '') }}",
        },
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        execution_timeout=timedelta(minutes=30),
    )

    trigger_bronze_dag = TriggerDagRunOperator(
        task_id="trigger_bronze_dag",
        trigger_dag_id="banking_bronze_dag",
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        execution_timeout=timedelta(minutes=60),
    )

    trigger_silver_dag = TriggerDagRunOperator(
        task_id="trigger_silver_dag",
        trigger_dag_id="banking_silver_dag",
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        execution_timeout=timedelta(minutes=30),
    )

    trigger_gold_dag = TriggerDagRunOperator(
        task_id="trigger_gold_dag",
        trigger_dag_id="banking_gold_dag",
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        execution_timeout=timedelta(minutes=30),
    )

    end = EmptyOperator(task_id="end")

    (
        start
        >> trigger_ingestion_dag
        >> trigger_bronze_dag
        >> trigger_silver_dag
        >> trigger_gold_dag
        >> end
    )
