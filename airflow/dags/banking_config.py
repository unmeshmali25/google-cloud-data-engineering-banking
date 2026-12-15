"""Shared configuration and SQL rendering helpers for Banking Data Platform DAGs."""

from __future__ import annotations

import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any

PLACEHOLDER_PATTERN = re.compile(r"\{([a-z_]+)\}")


def _env(name: str, default: str = "") -> str:
    """Read an environment variable and return a stripped value or default."""
    value = os.environ.get(name, "").strip()
    return value if value else default


ENV = _env("BANKING_ENV", "lab")
PROJECT_ID = _env("GCP_PROJECT_ID", "")
REGION = _env("GCP_REGION", "us-central1")
BQ_LOCATION = REGION

RAW_BUCKET = _env("RAW_BUCKET", f"banking-lab-raw-{PROJECT_ID}" if PROJECT_ID else "")
SCRIPTS_BUCKET = _env("SCRIPTS_BUCKET", f"banking-lab-scripts-{PROJECT_ID}" if PROJECT_ID else "")

BRONZE_DATASET = _env("BRONZE_DATASET", "banking_lab_bronze")
SILVER_DATASET = _env("SILVER_DATASET", "banking_lab_silver")
GOLD_DATASET = _env("GOLD_DATASET", "banking_lab_gold")
METADATA_DATASET = _env("METADATA_DATASET", "banking_lab_metadata")

CLOUDSQL_PASSWORD_SECRET = _env("CLOUDSQL_PASSWORD_SECRET", "banking-lab-cloudsql-password")
CLOUDSQL_CONNECTION_NAME = _env("CLOUDSQL_CONNECTION_NAME", "")
CLOUDSQL_DB_NAME = _env("CLOUDSQL_DB_NAME", "core_banking")
CLOUDSQL_DB_USER = _env("CLOUDSQL_DB_USER", "banking_app")

DATAPROC_SA = _env(
    "DATAPROC_SA",
    f"banking-lab-dataproc-sa@{PROJECT_ID}.iam.gserviceaccount.com" if PROJECT_ID else "",
)
DATAFLOW_SA = _env(
    "DATAFLOW_SA",
    f"banking-lab-dataflow-sa@{PROJECT_ID}.iam.gserviceaccount.com" if PROJECT_ID else "",
)
SUBNET_SELF_LINK = _env("SUBNET_SELF_LINK", "")

PUBSUB_SUBSCRIPTION = _env(
    "PUBSUB_SUBSCRIPTION",
    f"projects/{PROJECT_ID}/subscriptions/banking-lab-transactions-sub" if PROJECT_ID else "",
)
PUBSUB_DLQ_TOPIC = _env(
    "PUBSUB_DLQ_TOPIC",
    f"projects/{PROJECT_ID}/topics/banking-lab-transactions-dlq" if PROJECT_ID else "",
)
STREAMING_JOB_NAME = _env("STREAMING_JOB_NAME", "banking-lab-streaming-transactions")

_raw_schedule = _env("MASTER_DAG_SCHEDULE", "")
MASTER_DAG_SCHEDULE: str | None = _raw_schedule if _raw_schedule else None

START_DATE = datetime(2026, 1, 1, tzinfo=timezone.utc)

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}


def build_sql_context() -> dict[str, str]:
    """Build SQL placeholder substitution context matching scripts/apply_bq_ddl.py."""
    return {
        "project_id": PROJECT_ID,
        "location": BQ_LOCATION,
        "metadata_dataset": METADATA_DATASET,
        "bronze_dataset": BRONZE_DATASET,
        "silver_dataset": SILVER_DATASET,
        "gold_dataset": GOLD_DATASET,
        "raw_bucket": RAW_BUCKET,
    }


def render_sql(sql_text: str, context: dict[str, str], source_name: str = "<sql>") -> str:
    """Substitute known {key} placeholders and fail fast on unknown placeholders."""

    def _replace(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in context:
            raise ValueError(f"Unknown placeholder '{{{key}}}' in {source_name}")
        return context[key]

    return PLACEHOLDER_PATTERN.sub(_replace, sql_text)


def load_and_render_gcs_sql(
    object_name: str,
    bucket_name: str | None = None,
    context: dict[str, str] | None = None,
) -> str:
    """Download a SQL file from GCS via Airflow GCSHook and render placeholders."""
    from airflow.providers.google.cloud.hooks.gcs import GCSHook

    target_bucket = bucket_name or SCRIPTS_BUCKET
    if not target_bucket:
        raise ValueError("SCRIPTS_BUCKET must be configured to load SQL files from GCS")

    gcs_hook = GCSHook()
    raw_bytes = gcs_hook.download(bucket_name=target_bucket, object_name=object_name)
    sql_text = raw_bytes.decode("utf-8") if isinstance(raw_bytes, bytes) else str(raw_bytes)
    return render_sql(sql_text, context or build_sql_context(), source_name=object_name)


def build_bq_query_job_config(sql: str, layer: str, table_name: str) -> dict[str, Any]:
    """Construct a BigQueryInsertJobOperator query configuration with standard labels."""
    return {
        "query": {
            "query": sql,
            "useLegacySql": False,
        },
        "labels": {
            "layer": layer.lower(),
            "table": table_name.lower(),
            "domain": "banking",
            "env": ENV.lower(),
        },
    }
