#!/usr/bin/env python3
"""Dataflow batch CDC pipeline: Cloud SQL PostgreSQL -> GCS Parquet."""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

import apache_beam as beam
import pyarrow as pa
import sqlalchemy
from apache_beam.io.parquetio import WriteToParquet
from apache_beam.options.pipeline_options import GoogleCloudOptions, PipelineOptions, WorkerOptions
from apache_beam.transforms.util import Reshuffle

LOGGER = logging.getLogger("cloudsql-cdc")

IDENTIFIER_RE = re.compile(r"^[a-z_][a-z0-9_]*$")
INT_PG_TYPES = frozenset({"bigint", "integer", "smallint", "int8", "int4", "int2"})
DECIMAL_PG_TYPES = frozenset({"numeric", "decimal", "money"})
FLOAT_PG_TYPES = frozenset({"double precision", "real", "float8", "float4"})
BOOL_PG_TYPES = frozenset({"boolean", "bool"})
TIMESTAMP_PG_TYPES = frozenset(
    {"timestamp without time zone", "timestamp with time zone", "timestamp"}
)


def validate_identifier(name: str, label: str) -> str:
    """Validate SQL/BigQuery identifier names to prevent unsafe query interpolation."""
    cleaned = name.strip()
    if not IDENTIFIER_RE.match(cleaned):
        raise ValueError(f"Invalid {label} identifier: {name!r}")
    return cleaned


def pg_type_to_arrow(pg_data_type: str) -> pa.DataType:
    """Map PostgreSQL information_schema data_type to a decimal-safe PyArrow type."""
    normalized = pg_data_type.strip().lower()
    if normalized in INT_PG_TYPES:
        return pa.int64()
    if normalized in DECIMAL_PG_TYPES or normalized.startswith(("numeric(", "decimal(")):
        return pa.string()
    if normalized in FLOAT_PG_TYPES:
        return pa.float64()
    if normalized in BOOL_PG_TYPES:
        return pa.bool_()
    if normalized in TIMESTAMP_PG_TYPES:
        return pa.timestamp("us")
    if normalized == "date":
        return pa.date32()
    return pa.string()


def _to_naive_utc(value: Any) -> Any:
    """Convert timezone-aware datetimes to naive UTC while leaving other values unchanged."""
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def normalize_row(row: dict[str, Any]) -> dict[str, Any]:
    """Normalize Decimal and timezone-aware datetime values for Parquet output."""
    normalized: dict[str, Any] = {}
    for key, value in row.items():
        if isinstance(value, Decimal):
            normalized[key] = str(value)
        elif isinstance(value, datetime):
            normalized[key] = _to_naive_utc(value)
        elif isinstance(value, date):
            normalized[key] = value
        else:
            normalized[key] = value
    return normalized


def build_parquet_prefix(gcs_raw_prefix: str, table_name: str, run_ts: datetime) -> str:
    """Build deterministic Parquet file prefix directly under cloudsql/<table>/."""
    table = validate_identifier(table_name, "table_name")
    base = gcs_raw_prefix.rstrip("/")
    return f"{base}/{table}/ingestion_date={run_ts:%Y-%m-%d}_{run_ts:%H%M%S}"


def fetch_secret_value(project_id: str, secret_id: str, version: str = "latest") -> str:
    """Fetch secret payload from GCP Secret Manager without logging its contents."""
    from google.cloud import secretmanager

    client = secretmanager.SecretManagerServiceClient()
    secret_path = f"projects/{project_id}/secrets/{secret_id}/versions/{version}"
    response = client.access_secret_version(request={"name": secret_path})
    return response.payload.data.decode("utf-8")


def create_db_engine(db_config: dict[str, Any]) -> tuple[sqlalchemy.Engine, Any]:
    """Create a SQLAlchemy engine from a local URL or Cloud SQL Python Connector."""
    database_url = str(db_config.get("database_url") or "").strip()
    if database_url:
        return sqlalchemy.create_engine(database_url, pool_pre_ping=True), None

    from google.cloud.sql.connector import Connector, IPTypes

    password = fetch_secret_value(db_config["project_id"], db_config["db_password_secret"])
    ip_mode = str(db_config.get("ip_type") or "PRIVATE").upper()
    ip_type = IPTypes.PRIVATE if ip_mode == "PRIVATE" else IPTypes.PUBLIC

    connector = Connector()
    instance_connection_name = db_config["instance_connection_name"]
    db_user = db_config["db_user"]
    db_name = db_config["db_name"]

    def _getconn():
        return connector.connect(
            instance_connection_name,
            "pg8000",
            user=db_user,
            password=password,
            db=db_name,
            ip_type=ip_type,
        )

    engine = sqlalchemy.create_engine(
        "postgresql+pg8000://",
        creator=_getconn,
        pool_size=5,
        max_overflow=2,
        pool_timeout=30,
        pool_recycle=1800,
    )
    return engine, connector


def infer_postgres_schema(
    engine: sqlalchemy.Engine,
    table_name: str,
    db_schema: str = "public",
) -> pa.Schema:
    """Infer a PyArrow Parquet schema from PostgreSQL information_schema.columns."""
    table = validate_identifier(table_name, "table_name")
    schema = validate_identifier(db_schema, "db_schema")

    query = sqlalchemy.text(
        """
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = :db_schema
          AND table_name = :table_name
        ORDER BY ordinal_position
        """
    )
    with engine.connect() as conn:
        rows = conn.execute(query, {"db_schema": schema, "table_name": table}).fetchall()

    if not rows:
        raise ValueError(f"No columns found for {schema}.{table} in information_schema")

    return pa.schema([pa.field(col_name, pg_type_to_arrow(data_type)) for col_name, data_type in rows])


def get_active_cdc_tables(
    project_id: str,
    metadata_dataset: str,
    cdc_config_table: str,
    table_filter: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Read active Cloud SQL CDC table configs and watermarks from BigQuery."""
    from google.cloud import bigquery

    dataset = validate_identifier(metadata_dataset, "metadata_dataset")
    table = validate_identifier(cdc_config_table, "cdc_config_table")

    client = bigquery.Client(project=project_id)
    query = f"""
        SELECT source, table_name, primary_key, watermark_column, last_success_ts
        FROM `{project_id}.{dataset}.{table}`
        WHERE is_active = TRUE
          AND source = 'cloudsql'
        ORDER BY table_name
    """
    rows = [dict(row.items()) for row in client.query(query).result()]

    if not table_filter:
        return rows

    requested = [validate_identifier(name, "table_name") for name in table_filter]
    by_name = {row["table_name"]: row for row in rows}
    missing = [name for name in requested if name not in by_name]
    if missing:
        raise ValueError(f"Requested tables not active in cdc_config: {', '.join(missing)}")
    return [by_name[name] for name in requested]


def update_watermark(
    project_id: str,
    metadata_dataset: str,
    cdc_config_table: str,
    table_name: str,
    new_ts: datetime,
) -> None:
    """Update last_success_ts watermark in BigQuery cdc_config after successful extraction."""
    from google.cloud import bigquery

    dataset = validate_identifier(metadata_dataset, "metadata_dataset")
    cdc_table = validate_identifier(cdc_config_table, "cdc_config_table")
    target_table = validate_identifier(table_name, "table_name")

    client = bigquery.Client(project=project_id)
    query = f"""
        UPDATE `{project_id}.{dataset}.{cdc_table}`
        SET last_success_ts = @new_ts
        WHERE source = 'cloudsql'
          AND table_name = @table_name
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("new_ts", "TIMESTAMP", new_ts),
            bigquery.ScalarQueryParameter("table_name", "STRING", target_table),
        ]
    )
    client.query(query, job_config=job_config).result()


class ReadFromPostgres(beam.DoFn):
    """Extract bounded incremental rows from a PostgreSQL/SQLAlchemy table."""

    def __init__(
        self,
        table_name: str,
        watermark_column: str,
        last_ts: datetime | str,
        upper_ts: datetime | str,
        db_config: dict[str, Any],
    ) -> None:
        self.table_name = validate_identifier(table_name, "table_name")
        self.watermark_column = validate_identifier(watermark_column, "watermark_column")
        raw_schema = str(db_config.get("db_schema") or "").strip()
        self.db_schema = validate_identifier(raw_schema, "db_schema") if raw_schema else ""
        self.last_ts = last_ts
        self.upper_ts = upper_ts
        self.db_config = db_config
        self.engine: sqlalchemy.Engine | None = None
        self.connector: Any = None

    def setup(self) -> None:
        self.engine, self.connector = create_db_engine(self.db_config)

    def teardown(self) -> None:
        if self.engine is not None:
            self.engine.dispose()
            self.engine = None
        if self.connector is not None:
            self.connector.close()
            self.connector = None

    def process(self, element: Any):
        assert self.engine is not None
        qualified_table = f"{self.db_schema}.{self.table_name}" if self.db_schema else self.table_name
        query = sqlalchemy.text(
            f"""
            SELECT *
            FROM {qualified_table}
            WHERE {self.watermark_column} > :last_ts
              AND {self.watermark_column} <= :upper_ts
            """
        )
        params = {
            "last_ts": _to_naive_utc(self.last_ts),
            "upper_ts": _to_naive_utc(self.upper_ts),
        }
        with self.engine.connect() as conn:
            result = conn.execute(query, params)
            for row in result:
                yield dict(row._mapping)


class ExtractTableToParquet(beam.PTransform):
    """Read incremental rows from PostgreSQL, normalize values, and write Parquet shards."""

    def __init__(
        self,
        table_name: str,
        watermark_column: str,
        last_ts: datetime | str,
        upper_ts: datetime | str,
        db_config: dict[str, Any],
        schema: pa.Schema,
        file_path_prefix: str,
    ) -> None:
        super().__init__()
        self.table_name = table_name
        self.watermark_column = watermark_column
        self.last_ts = last_ts
        self.upper_ts = upper_ts
        self.db_config = db_config
        self.schema = schema
        self.file_path_prefix = file_path_prefix

    def expand(self, pbegin: beam.pvalue.PBegin):
        return (
            pbegin
            | "Start" >> beam.Create([None])
            | "ReadPostgres"
            >> beam.ParDo(
                ReadFromPostgres(
                    table_name=self.table_name,
                    watermark_column=self.watermark_column,
                    last_ts=self.last_ts,
                    upper_ts=self.upper_ts,
                    db_config=self.db_config,
                )
            )
            | "NormalizeRow" >> beam.Map(normalize_row)
            | "Reshuffle" >> Reshuffle()
            | "WriteParquet"
            >> WriteToParquet(
                file_path_prefix=self.file_path_prefix,
                schema=self.schema,
                file_name_suffix=".parquet",
            )
        )


def parse_args(argv: list[str] | None = None) -> tuple[argparse.Namespace, list[str]]:
    """Parse CDC batch pipeline flags while forwarding unknown Beam flags."""
    parser = argparse.ArgumentParser(
        description="Dataflow batch CDC job: Cloud SQL PostgreSQL -> GCS Parquet."
    )
    parser.add_argument(
        "--project-id",
        default=os.environ.get("GCP_PROJECT_ID", ""),
        help="GCP project ID (default: $GCP_PROJECT_ID)",
    )
    parser.add_argument(
        "--region",
        default=os.environ.get("GCP_REGION", "us-central1"),
        help="Dataflow region (default: $GCP_REGION or us-central1)",
    )
    parser.add_argument(
        "--metadata-dataset",
        default=os.environ.get("METADATA_DATASET", "banking_lab_metadata"),
        help="BigQuery metadata dataset (default: $METADATA_DATASET or banking_lab_metadata)",
    )
    parser.add_argument(
        "--cdc-config-table",
        default="cdc_config",
        help="Metadata CDC watermark table name (default: cdc_config)",
    )
    parser.add_argument(
        "--raw-bucket",
        default=os.environ.get("RAW_BUCKET", ""),
        help="Raw landing GCS bucket (default: $RAW_BUCKET or banking-lab-raw-<project_id>)",
    )
    parser.add_argument(
        "--scripts-bucket",
        default=os.environ.get("SCRIPTS_BUCKET", ""),
        help="Staging/temp GCS bucket (default: $SCRIPTS_BUCKET or banking-lab-scripts-<project_id>)",
    )
    parser.add_argument(
        "--gcs-raw-prefix",
        default="",
        help="Target GCS prefix for Cloud SQL Parquet files (default: gs://<raw_bucket>/cloudsql)",
    )
    parser.add_argument(
        "--temp-location",
        default="",
        help="Dataflow GCS temp location (default: gs://<scripts_bucket>/dataflow/temp)",
    )
    parser.add_argument(
        "--staging-location",
        default="",
        help="Dataflow GCS staging location (default: gs://<scripts_bucket>/dataflow/staging)",
    )
    parser.add_argument(
        "--service-account-email",
        default=os.environ.get("DATAFLOW_SA", ""),
        help="Dataflow worker SA email (default: $DATAFLOW_SA or banking-lab-dataflow-sa@<project_id>.iam.gserviceaccount.com)",
    )
    parser.add_argument(
        "--subnetwork",
        default=os.environ.get("SUBNET_SELF_LINK", ""),
        help="Optional VPC subnetwork self_link for private Dataflow workers (default: $SUBNET_SELF_LINK)",
    )
    parser.add_argument(
        "--instance-connection-name",
        default=os.environ.get("CLOUDSQL_CONNECTION_NAME", ""),
        help="Cloud SQL instance connection name project:region:instance (default: $CLOUDSQL_CONNECTION_NAME)",
    )
    parser.add_argument(
        "--db-name",
        default=os.environ.get("CLOUDSQL_DB_NAME", "core_banking"),
        help="PostgreSQL database name (default: $CLOUDSQL_DB_NAME or core_banking)",
    )
    parser.add_argument(
        "--db-user",
        default=os.environ.get("CLOUDSQL_DB_USER", "banking_app"),
        help="PostgreSQL user name (default: $CLOUDSQL_DB_USER or banking_app)",
    )
    parser.add_argument(
        "--db-password-secret",
        default=os.environ.get("CLOUDSQL_PASSWORD_SECRET", "banking-lab-cloudsql-password"),
        help="Secret Manager secret ID holding Cloud SQL password (default: $CLOUDSQL_PASSWORD_SECRET or banking-lab-cloudsql-password)",
    )
    parser.add_argument(
        "--db-schema",
        default="public",
        help="PostgreSQL schema containing source tables (default: public)",
    )
    parser.add_argument(
        "--ip-type",
        choices=("PRIVATE", "PUBLIC"),
        default="PRIVATE",
        help="Cloud SQL Python Connector IP type (default: PRIVATE)",
    )
    parser.add_argument(
        "--database-url",
        default="",
        help="Optional local SQLAlchemy URL for offline/local PostgreSQL testing",
    )
    parser.add_argument(
        "--tables",
        default="",
        help="Optional comma-separated subset of active cdc_config tables to extract",
    )

    args, beam_args = parser.parse_known_args(argv)
    if not args.project_id.strip():
        parser.error("--project-id or GCP_PROJECT_ID is required")

    return args, beam_args


def build_runtime_config(args: argparse.Namespace) -> dict[str, Any]:
    """Resolve parameterized GCP and Cloud SQL configuration from CLI args."""
    project_id = args.project_id.strip()
    raw_bucket = args.raw_bucket.strip() or f"banking-lab-raw-{project_id}"
    scripts_bucket = args.scripts_bucket.strip() or f"banking-lab-scripts-{project_id}"
    tables = [item.strip() for item in args.tables.split(",") if item.strip()]

    return {
        "project_id": project_id,
        "region": args.region.strip(),
        "metadata_dataset": args.metadata_dataset.strip(),
        "cdc_config_table": args.cdc_config_table.strip(),
        "raw_bucket": raw_bucket,
        "scripts_bucket": scripts_bucket,
        "gcs_raw_prefix": (args.gcs_raw_prefix.strip() or f"gs://{raw_bucket}/cloudsql"),
        "temp_location": (args.temp_location.strip() or f"gs://{scripts_bucket}/dataflow/temp"),
        "staging_location": (
            args.staging_location.strip() or f"gs://{scripts_bucket}/dataflow/staging"
        ),
        "service_account_email": (
            args.service_account_email.strip()
            or f"banking-lab-dataflow-sa@{project_id}.iam.gserviceaccount.com"
        ),
        "subnetwork": args.subnetwork.strip(),
        "tables": tables,
        "db_config": {
            "project_id": project_id,
            "instance_connection_name": args.instance_connection_name.strip(),
            "db_name": args.db_name.strip(),
            "db_user": args.db_user.strip(),
            "db_password_secret": args.db_password_secret.strip(),
            "db_schema": args.db_schema.strip(),
            "ip_type": args.ip_type,
            "database_url": args.database_url.strip(),
        },
    }


def run(argv: list[str] | None = None) -> None:
    """Orchestrate metadata lookup, Beam Parquet extraction, and watermark update."""
    args, beam_args = parse_args(argv)
    cfg = build_runtime_config(args)
    db_config = cfg["db_config"]

    if not db_config["database_url"] and not db_config["instance_connection_name"]:
        raise ValueError(
            "--instance-connection-name (or $CLOUDSQL_CONNECTION_NAME) is required "
            "when --database-url is not set"
        )

    run_ts = datetime.now(timezone.utc)
    active_tables = get_active_cdc_tables(
        project_id=cfg["project_id"],
        metadata_dataset=cfg["metadata_dataset"],
        cdc_config_table=cfg["cdc_config_table"],
        table_filter=cfg["tables"],
    )
    if not active_tables:
        LOGGER.info("No active Cloud SQL tables found in cdc_config; exiting cleanly.")
        return

    table_schemas: dict[str, pa.Schema] = {}
    driver_engine, driver_connector = create_db_engine(db_config)
    try:
        for table_cfg in active_tables:
            table_name = table_cfg["table_name"]
            table_schemas[table_name] = infer_postgres_schema(
                driver_engine,
                table_name=table_name,
                db_schema=db_config["db_schema"] or "public",
            )
    finally:
        driver_engine.dispose()
        if driver_connector is not None:
            driver_connector.close()

    pipeline_options = PipelineOptions(
        beam_args,
        save_main_session=True,
        project=cfg["project_id"],
        region=cfg["region"],
        temp_location=cfg["temp_location"],
        staging_location=cfg["staging_location"],
    )

    google_opts = pipeline_options.view_as(GoogleCloudOptions)
    if cfg["service_account_email"]:
        google_opts.service_account_email = cfg["service_account_email"]

    if cfg["subnetwork"]:
        worker_opts = pipeline_options.view_as(WorkerOptions)
        worker_opts.subnetwork = cfg["subnetwork"]
        worker_opts.use_public_ips = False

    LOGGER.info(
        "Starting batch CDC extraction for %d table(s) up to %s",
        len(active_tables),
        run_ts.isoformat(),
    )

    with beam.Pipeline(options=pipeline_options) as pipeline:
        for table_cfg in active_tables:
            table_name = table_cfg["table_name"]
            last_ts = table_cfg["last_success_ts"] or datetime(1970, 1, 1, tzinfo=timezone.utc)
            prefix = build_parquet_prefix(cfg["gcs_raw_prefix"], table_name, run_ts)

            pipeline | f"Extract-{table_name}" >> ExtractTableToParquet(
                table_name=table_name,
                watermark_column=table_cfg["watermark_column"],
                last_ts=last_ts,
                upper_ts=run_ts,
                db_config=db_config,
                schema=table_schemas[table_name],
                file_path_prefix=prefix,
            )

    for table_cfg in active_tables:
        update_watermark(
            project_id=cfg["project_id"],
            metadata_dataset=cfg["metadata_dataset"],
            cdc_config_table=cfg["cdc_config_table"],
            table_name=table_cfg["table_name"],
            new_ts=run_ts,
        )

    LOGGER.info("Batch CDC pipeline completed and watermarks updated to %s", run_ts.isoformat())


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    run()
