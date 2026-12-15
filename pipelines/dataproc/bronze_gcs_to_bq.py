#!/usr/bin/env python3
"""Dataproc PySpark job: GCS Parquet -> BigQuery Bronze with DQ checks & audit log."""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
import traceback
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

LOGGER = logging.getLogger("bronze-gcs-to-bq")

IDENTIFIER_RE = re.compile(r"^[a-z_][a-z0-9_]*$")

SOURCE_SCHEMA_MAP: dict[str, StructType] = {
    "customers": StructType(
        [
            StructField("customer_id", LongType(), True),
            StructField("first_name", StringType(), True),
            StructField("last_name", StringType(), True),
            StructField("date_of_birth", DateType(), True),
            StructField("email", StringType(), True),
            StructField("phone", StringType(), True),
            StructField("kyc_status", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True),
        ]
    ),
    "accounts": StructType(
        [
            StructField("account_id", LongType(), True),
            StructField("customer_id", LongType(), True),
            StructField("account_type", StringType(), True),
            StructField("balance", StringType(), True),
            StructField("currency", StringType(), True),
            StructField("status", StringType(), True),
            StructField("opened_date", DateType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True),
        ]
    ),
    "transactions": StructType(
        [
            StructField("transaction_id", LongType(), True),
            StructField("account_id", LongType(), True),
            StructField("transaction_type", StringType(), True),
            StructField("amount", StringType(), True),
            StructField("transaction_ts", TimestampType(), True),
            StructField("channel", StringType(), True),
            StructField("status", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True),
        ]
    ),
}

AUDIT_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("source_table", StringType(), False),
        StructField("target_table", StringType(), False),
        StructField("status", StringType(), False),
        StructField("records_read", LongType(), True),
        StructField("records_written", LongType(), True),
        StructField("start_ts", TimestampType(), True),
        StructField("end_ts", TimestampType(), True),
        StructField("error_message", StringType(), True),
        StructField("created_at", TimestampType(), False),
    ]
)


class DataQualityError(Exception):
    """Raised when one or more ERROR-severity data quality rules fail."""


def validate_identifier(name: str, label: str) -> str:
    """Validate SQL/BigQuery identifier names to prevent unsafe interpolation."""
    cleaned = name.strip()
    if not IDENTIFIER_RE.match(cleaned):
        raise ValueError(f"Invalid {label} identifier: {name!r}")
    return cleaned


def _to_naive_utc(ts: datetime | None) -> datetime | None:
    """Normalize datetime to naive UTC for Spark TimestampType consistency."""
    if ts is None:
        return None
    if ts.tzinfo is not None:
        return ts.astimezone(timezone.utc).replace(tzinfo=None)
    return ts


def deduplicate_cdc(df: DataFrame, primary_key: str, watermark_column: str) -> DataFrame:
    """Keep the latest row per primary_key ordered by watermark_column and stamp bronze_load_ts."""
    pk = validate_identifier(primary_key, "primary_key")
    watermark = validate_identifier(watermark_column, "watermark_column")

    window_spec = Window.partitionBy(pk).orderBy(F.col(watermark).desc_nulls_last())
    return (
        df.withColumn("rn", F.row_number().over(window_spec))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .withColumn("bronze_load_ts", F.current_timestamp())
    )


def evaluate_dq_rules(
    df: DataFrame,
    rules: list[dict[str, Any]],
) -> tuple[list[str], list[str]]:
    """Evaluate active data_quality_rules against df and return (errors, warnings)."""
    errors: list[str] = []
    warnings: list[str] = []

    for rule in rules:
        column_name = validate_identifier(str(rule["column_name"]), "column_name")
        rule_type = str(rule["rule_type"]).strip().upper()
        rule_value = rule.get("rule_value")
        severity = str(rule.get("severity") or "ERROR").strip().upper()

        if rule_type == "NOT_NULL":
            violations = df.filter(F.col(column_name).isNull()).count()
        elif rule_type == "UNIQUE":
            violations = df.groupBy(column_name).count().filter(F.col("count") > 1).count()
        elif rule_type == "RANGE":
            predicate = str(rule_value or "").strip()
            if not predicate:
                raise ValueError(f"RANGE rule on column {column_name!r} requires a rule_value expression")
            expr_col = F.expr(predicate)
            violations = df.filter((~expr_col) | expr_col.isNull()).count()
        else:
            raise ValueError(f"Unsupported rule_type: {rule_type!r}")

        if violations > 0:
            message = f"{rule_type} check failed on '{column_name}' ({violations} violation(s))"
            if severity == "ERROR":
                errors.append(message)
            else:
                warnings.append(message)

    return errors, warnings


def process_table_dataframe(
    df: DataFrame,
    primary_key: str,
    watermark_column: str,
    rules: list[dict[str, Any]],
) -> tuple[DataFrame, int, int, list[str]]:
    """Count input rows, deduplicate CDC updates, enforce DQ rules, and return cached Bronze DF."""
    records_read = df.count()
    if records_read == 0:
        raise ValueError("Source dataset is empty")

    bronze_df = deduplicate_cdc(df, primary_key, watermark_column).cache()
    records_written = bronze_df.count()
    errors, warnings = evaluate_dq_rules(bronze_df, rules)
    if errors:
        bronze_df.unpersist()
        raise DataQualityError("; ".join(errors))

    return bronze_df, records_read, records_written, warnings


def build_audit_record(
    run_id: str,
    source_table: str,
    target_table: str,
    status: str,
    records_read: int,
    records_written: int,
    start_ts: datetime,
    end_ts: datetime | None,
    error_message: str | None = None,
) -> dict[str, Any]:
    """Construct a BigQuery ingestion_audit_log record matching AUDIT_SCHEMA."""
    return {
        "run_id": run_id,
        "source_table": source_table,
        "target_table": target_table,
        "status": status,
        "records_read": int(records_read),
        "records_written": int(records_written),
        "start_ts": _to_naive_utc(start_ts),
        "end_ts": _to_naive_utc(end_ts),
        "error_message": error_message[:2000] if error_message else None,
        "created_at": datetime.now(timezone.utc).replace(tzinfo=None),
    }


def write_audit_log(
    spark: SparkSession,
    project_id: str,
    metadata_dataset: str,
    temp_bucket: str,
    audit_record: dict[str, Any],
) -> None:
    """Append a single table run receipt to banking_lab_metadata.ingestion_audit_log."""
    audit_df = spark.createDataFrame([audit_record], schema=AUDIT_SCHEMA)
    (
        audit_df.write.format("bigquery")
        .option("table", f"{project_id}.{metadata_dataset}.ingestion_audit_log")
        .option("temporaryGcsBucket", temp_bucket)
        .mode("append")
        .save()
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments with Terraform/Composer env var defaults."""
    parser = argparse.ArgumentParser(
        description="Dataproc PySpark Bronze loader: GCS Parquet -> BigQuery Bronze."
    )
    parser.add_argument(
        "--project-id",
        default=os.environ.get("GCP_PROJECT_ID", ""),
        help="GCP project ID (default: $GCP_PROJECT_ID)",
    )
    parser.add_argument(
        "--bronze-dataset",
        default=os.environ.get("BRONZE_DATASET", "banking_lab_bronze"),
        help="Target BigQuery Bronze dataset (default: $BRONZE_DATASET or banking_lab_bronze)",
    )
    parser.add_argument(
        "--metadata-dataset",
        default=os.environ.get("METADATA_DATASET", "banking_lab_metadata"),
        help="BigQuery metadata dataset (default: $METADATA_DATASET or banking_lab_metadata)",
    )
    parser.add_argument(
        "--temp-bucket",
        default=os.environ.get("SCRIPTS_BUCKET", ""),
        help="Temporary GCS bucket for BigQuery Spark connector (default: $SCRIPTS_BUCKET or banking-lab-scripts-<project_id>)",
    )
    parser.add_argument(
        "--tables",
        default="",
        help="Optional comma-separated subset of source_table names to process",
    )
    parser.add_argument(
        "--run-id",
        default="",
        help="Optional run identifier stored in ingestion_audit_log (default: UTC timestamp)",
    )
    parser.add_argument(
        "--no-fail-on-error",
        action="store_true",
        help="Exit 0 even if one or more tables fail during ingestion",
    )

    args = parser.parse_args(argv)
    if not args.project_id.strip():
        parser.error("--project-id or GCP_PROJECT_ID is required")
    return args


def build_runtime_config(args: argparse.Namespace) -> dict[str, Any]:
    """Resolve parameterized BigQuery, GCS, and run configuration from CLI args."""
    project_id = args.project_id.strip()
    bronze_dataset = validate_identifier(args.bronze_dataset, "bronze_dataset")
    metadata_dataset = validate_identifier(args.metadata_dataset, "metadata_dataset")
    temp_bucket = args.temp_bucket.strip() or f"banking-lab-scripts-{project_id}"
    tables = [validate_identifier(item, "source_table") for item in args.tables.split(",") if item.strip()]
    run_id = args.run_id.strip() or datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")

    return {
        "project_id": project_id,
        "bronze_dataset": bronze_dataset,
        "metadata_dataset": metadata_dataset,
        "temp_bucket": temp_bucket,
        "tables": tables,
        "run_id": run_id,
        "fail_on_error": not args.no_fail_on_error,
    }


def run(argv: list[str] | None = None) -> int:
    """Execute metadata-driven Bronze ingestion on Dataproc Spark."""
    args = parse_args(argv)
    cfg = build_runtime_config(args)

    spark = (
        SparkSession.builder.appName("banking-bronze-gcs-to-bq")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    failures: list[str] = []
    try:
        metadata_rows = (
            spark.read.format("bigquery")
            .option(
                "table",
                f"{cfg['project_id']}.{cfg['metadata_dataset']}.table_ingestion_config",
            )
            .option("temporaryGcsBucket", cfg["temp_bucket"])
            .load()
            .filter(
                (F.col("is_active") == F.lit(True))
                & (F.col("target_dataset") == F.lit(cfg["bronze_dataset"]))
            )
            .orderBy("source_table")
            .collect()
        )

        if cfg["tables"]:
            requested = set(cfg["tables"])
            metadata_rows = [row for row in metadata_rows if row.source_table in requested]

        dq_rows = (
            spark.read.format("bigquery")
            .option(
                "table",
                f"{cfg['project_id']}.{cfg['metadata_dataset']}.data_quality_rules",
            )
            .option("temporaryGcsBucket", cfg["temp_bucket"])
            .load()
            .filter(F.col("is_active") == F.lit(True))
            .collect()
        )

        rules_by_table: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for rule in dq_rows:
            rules_by_table[rule.source_table].append(rule.asDict())

        for row in metadata_rows:
            source_table = validate_identifier(row.source_table, "source_table")
            target_table = validate_identifier(row.target_table, "target_table")
            primary_key = row.primary_key
            watermark_column = row.watermark_column
            source_path = row.source_path

            start_ts = datetime.now(timezone.utc)
            records_read = 0
            records_written = 0
            status = "STARTED"
            error_message: str | None = None
            bronze_df: DataFrame | None = None

            try:
                LOGGER.info("Starting Bronze ingestion for table=%s from %s", source_table, source_path)
                if source_table not in SOURCE_SCHEMA_MAP:
                    raise ValueError(f"Explicit schema not defined for source_table={source_table!r}")
                if not primary_key or not watermark_column:
                    raise ValueError(f"Missing primary_key or watermark_column for {source_table}")

                raw_df = spark.read.schema(SOURCE_SCHEMA_MAP[source_table]).parquet(source_path)
                bronze_df, records_read, records_written, warnings = process_table_dataframe(
                    raw_df,
                    primary_key=primary_key,
                    watermark_column=watermark_column,
                    rules=rules_by_table.get(source_table, []),
                )

                for warn in warnings:
                    LOGGER.warning("DQ warning for %s: %s", source_table, warn)

                (
                    bronze_df.write.format("bigquery")
                    .option(
                        "table",
                        f"{cfg['project_id']}.{cfg['bronze_dataset']}.{target_table}",
                    )
                    .option("temporaryGcsBucket", cfg["temp_bucket"])
                    .mode("append")
                    .save()
                )
                status = "SUCCESS"
                LOGGER.info(
                    "Completed Bronze ingestion for %s (read=%d, written=%d)",
                    source_table,
                    records_read,
                    records_written,
                )
            except Exception as exc:  # noqa: BLE001 - intentional table-level fault isolation
                status = "FAILED"
                error_message = str(exc)
                failures.append(f"{source_table}: {exc}")
                LOGGER.error("Failed Bronze ingestion for %s: %s\n%s", source_table, exc, traceback.format_exc())
            finally:
                if bronze_df is not None:
                    bronze_df.unpersist()
                end_ts = datetime.now(timezone.utc)
                audit_record = build_audit_record(
                    run_id=cfg["run_id"],
                    source_table=source_table,
                    target_table=target_table,
                    status=status,
                    records_read=records_read,
                    records_written=records_written,
                    start_ts=start_ts,
                    end_ts=end_ts,
                    error_message=error_message,
                )
                write_audit_log(
                    spark=spark,
                    project_id=cfg["project_id"],
                    metadata_dataset=cfg["metadata_dataset"],
                    temp_bucket=cfg["temp_bucket"],
                    audit_record=audit_record,
                )
    finally:
        spark.stop()

    if failures and cfg["fail_on_error"]:
        LOGGER.error("Bronze job failed for %d table(s): %s", len(failures), "; ".join(failures))
        return 1

    LOGGER.info("Bronze ingestion job finished cleanly (run_id=%s)", cfg["run_id"])
    return 0


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    raise SystemExit(run())
