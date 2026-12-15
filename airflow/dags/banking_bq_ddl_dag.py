"""Bootstrap DAG to apply BigQuery DDLs and metadata seeds from GCS."""

from __future__ import annotations

from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator

from banking_config import (
    BQ_LOCATION,
    DEFAULT_ARGS,
    PROJECT_ID,
    SCRIPTS_BUCKET,
    START_DATE,
    build_sql_context,
    render_sql,
)

DDL_LAYER_ORDER = ("metadata", "bronze", "silver", "gold")


def _execute_gcs_sql_objects(object_names: list[str]) -> list[str]:
    """Download, render, and execute ordered SQL objects sequentially in BigQuery."""
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from airflow.providers.google.cloud.hooks.gcs import GCSHook

    if not PROJECT_ID or not SCRIPTS_BUCKET:
        raise ValueError("GCP_PROJECT_ID and SCRIPTS_BUCKET must be configured")

    gcs_hook = GCSHook()
    bq_hook = BigQueryHook(location=BQ_LOCATION, use_legacy_sql=False)
    context = build_sql_context()
    executed: list[str] = []

    for object_name in object_names:
        raw_bytes = gcs_hook.download(bucket_name=SCRIPTS_BUCKET, object_name=object_name)
        sql_text = raw_bytes.decode("utf-8") if isinstance(raw_bytes, bytes) else str(raw_bytes)
        rendered_sql = render_sql(sql_text, context, source_name=object_name)
        job = bq_hook.insert_job(
            configuration={
                "query": {
                    "query": rendered_sql,
                    "useLegacySql": False,
                }
            },
            project_id=PROJECT_ID,
            location=BQ_LOCATION,
        )
        job.result()
        executed.append(object_name)

    return executed


with DAG(
    dag_id="banking_bq_ddl_dag",
    description="Apply parameterized BigQuery DDLs and metadata seeds from GCS",
    start_date=START_DATE,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["banking", "bigquery", "ddl", "bootstrap"],
) as dag:
    start = EmptyOperator(task_id="start")

    @task
    def apply_bigquery_ddl() -> list[str]:
        """Discover and apply BigQuery DDL scripts in canonical layer order."""
        from airflow.providers.google.cloud.hooks.gcs import GCSHook

        gcs_hook = GCSHook()
        ddl_objects: list[str] = []
        for layer in DDL_LAYER_ORDER:
            prefix = f"sql/bigquery/ddl/{layer}/"
            layer_objects = sorted(
                name
                for name in gcs_hook.list(bucket_name=SCRIPTS_BUCKET, prefix=prefix)
                if name.endswith(".sql")
            )
            if not layer_objects:
                raise ValueError(f"No DDL SQL files found in gs://{SCRIPTS_BUCKET}/{prefix}")
            ddl_objects.extend(layer_objects)

        return _execute_gcs_sql_objects(ddl_objects)

    @task
    def apply_bigquery_seeds() -> list[str]:
        """Discover and apply idempotent BigQuery metadata seed scripts."""
        from airflow.providers.google.cloud.hooks.gcs import GCSHook

        gcs_hook = GCSHook()
        prefix = "sql/bigquery/seed/"
        seed_objects = sorted(
            name
            for name in gcs_hook.list(bucket_name=SCRIPTS_BUCKET, prefix=prefix)
            if name.endswith(".sql")
        )
        if not seed_objects:
            raise ValueError(f"No seed SQL files found in gs://{SCRIPTS_BUCKET}/{prefix}")

        return _execute_gcs_sql_objects(seed_objects)

    end = EmptyOperator(task_id="end")

    ddl_task = apply_bigquery_ddl()
    seed_task = apply_bigquery_seeds()
    start >> ddl_task >> seed_task >> end
