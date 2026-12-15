"""Bronze -> Silver BigQuery transforms DAG (SCD Type 2 dims then fact_transactions)."""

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


@task
def prepare_silver_query(sql_blob: str, table_name: str) -> dict[str, Any]:
    """Download, render, and package a Silver BigQuery transform job configuration."""
    rendered_sql = load_and_render_gcs_sql(sql_blob)
    return build_bq_query_job_config(rendered_sql, layer="silver", table_name=table_name)


def _build_silver_step(sql_blob: str, table_name: str) -> tuple[Any, BigQueryInsertJobOperator]:
    """Create paired render and execute tasks for a Silver target table."""
    render_task = prepare_silver_query.override(task_id=f"render_{table_name}")(
        sql_blob=sql_blob,
        table_name=table_name,
    )
    load_task = BigQueryInsertJobOperator(
        task_id=f"load_{table_name}",
        project_id=PROJECT_ID,
        location=BQ_LOCATION,
        configuration=render_task,
    )
    render_task >> load_task
    return render_task, load_task


with DAG(
    dag_id="banking_silver_dag",
    description="Run Silver SCD2 dimension and fact_transactions BigQuery transforms",
    start_date=START_DATE,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["banking", "silver", "bigquery", "scd2"],
) as dag:
    start = EmptyOperator(task_id="start")

    render_dim_customer, load_dim_customer = _build_silver_step(
        "sql/bigquery/transforms/silver/01_dim_customer.sql",
        "dim_customer",
    )
    render_dim_account, load_dim_account = _build_silver_step(
        "sql/bigquery/transforms/silver/02_dim_account.sql",
        "dim_account",
    )
    render_fact_transactions, load_fact_transactions = _build_silver_step(
        "sql/bigquery/transforms/silver/03_fact_transactions.sql",
        "fact_transactions",
    )

    end = EmptyOperator(task_id="end")

    start >> [render_dim_customer, render_dim_account]
    [load_dim_customer, load_dim_account] >> render_fact_transactions
    load_fact_transactions >> end
