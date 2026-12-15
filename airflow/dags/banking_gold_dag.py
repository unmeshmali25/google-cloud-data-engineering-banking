"""Silver -> Gold BigQuery analytical aggregates and fraud indicators DAG."""

from __future__ import annotations

from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

from banking_config import (
    BQ_LOCATION,
    DEFAULT_ARGS,
    PROJECT_ID,
    START_DATE,
    build_bq_query_job_config,
    load_and_render_gcs_sql,
)

GOLD_TRANSFORM_SPECS = (
    ("sql/bigquery/transforms/gold/01_customer_360.sql", "customer_360"),
    ("sql/bigquery/transforms/gold/02_daily_account_balance.sql", "daily_account_balance"),
    ("sql/bigquery/transforms/gold/03_daily_transaction_summary.sql", "daily_transaction_summary"),
    ("sql/bigquery/transforms/gold/04_fraud_indicators.sql", "fraud_indicators"),
)


@task
def prepare_gold_query(sql_blob: str, table_name: str) -> dict[str, Any]:
    """Download, render, and package a Gold BigQuery transform job configuration."""
    rendered_sql = load_and_render_gcs_sql(sql_blob)
    return build_bq_query_job_config(rendered_sql, layer="gold", table_name=table_name)


with DAG(
    dag_id="banking_gold_dag",
    description="Run parallel Gold KPI aggregate and fraud indicator BigQuery transforms",
    start_date=START_DATE,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["banking", "gold", "bigquery", "analytics"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    for sql_blob, table_name in GOLD_TRANSFORM_SPECS:
        render_task = prepare_gold_query.override(task_id=f"render_{table_name}")(
            sql_blob=sql_blob,
            table_name=table_name,
        )
        load_task = BigQueryInsertJobOperator(
            task_id=f"load_{table_name}",
            project_id=PROJECT_ID,
            location=BQ_LOCATION,
            configuration=render_task,
        )
        start >> render_task >> load_task >> end
