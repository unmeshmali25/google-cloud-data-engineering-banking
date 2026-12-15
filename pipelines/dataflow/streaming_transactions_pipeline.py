#!/usr/bin/env python3
"""Dataflow streaming pipeline: Pub/Sub transactions -> DLQ / BigQuery Bronze."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

import apache_beam as beam
from apache_beam.io.gcp.bigquery import (
    BigQueryDisposition,
    RetryStrategy,
    WriteToBigQuery,
)
from apache_beam.io.gcp.pubsub import ReadFromPubSub, WriteToPubSub
from apache_beam.options.pipeline_options import GoogleCloudOptions, PipelineOptions, WorkerOptions
from apache_beam.transforms.trigger import AccumulationMode
from apache_beam.transforms.window import FixedWindows

LOGGER = logging.getLogger("streaming-transactions")

DEADLETTER_TAG = "deadletter"
REQUIRED_FIELDS = (
    "event_id",
    "transaction_id",
    "account_id",
    "customer_id",
    "amount",
    "currency",
    "transaction_type",
    "channel",
    "event_ts",
)
STRING_FIELDS = (
    "event_id",
    "transaction_id",
    "currency",
    "transaction_type",
    "channel",
    "event_ts",
)
INT_FIELDS = ("account_id", "customer_id")
BQ_COLUMNS = (
    "event_id",
    "transaction_id",
    "account_id",
    "customer_id",
    "amount",
    "currency",
    "transaction_type",
    "channel",
    "merchant",
    "status",
    "event_ts",
    "ingest_ts",
)


def build_deadletter_payload(raw_message: bytes, error: str) -> bytes:
    """Wrap an invalid raw message and error reason as a UTF-8 JSON DLQ payload."""
    decoded = raw_message.decode("utf-8", errors="replace")
    envelope = {
        "error": error,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "raw_message": decoded,
    }
    return json.dumps(envelope).encode("utf-8")


def parse_and_validate_event(raw_message: bytes) -> dict[str, Any]:
    """Parse, validate, and normalize a Pub/Sub transaction JSON payload."""
    try:
        payload_text = raw_message.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(f"Invalid UTF-8 payload: {exc}") from exc

    try:
        event = json.loads(payload_text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON payload: {exc.msg}") from exc

    if not isinstance(event, dict):
        raise ValueError("JSON payload must be an object")

    for field in REQUIRED_FIELDS:
        if field not in event or event[field] is None:
            raise ValueError(f"Missing required field: {field}")

    for field in STRING_FIELDS:
        value = event[field]
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Field '{field}' must be a non-empty string")

    for field in INT_FIELDS:
        value = event[field]
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"Field '{field}' must be an integer")

    raw_amount = event["amount"]
    if isinstance(raw_amount, bool):
        raise ValueError("Field 'amount' must be a positive decimal")
    try:
        amount = Decimal(str(raw_amount))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"Invalid amount value: {raw_amount!r}") from exc
    if not amount.is_finite() or amount <= 0:
        raise ValueError(f"Field 'amount' must be finite and > 0, got {raw_amount!r}")

    raw_ts = event["event_ts"].strip()
    try:
        parsed_ts = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"Invalid event_ts timestamp: {raw_ts!r}") from exc
    if parsed_ts.tzinfo is None:
        parsed_ts = parsed_ts.replace(tzinfo=timezone.utc)
    utc_ts = parsed_ts.astimezone(timezone.utc)

    merchant = event.get("merchant")
    if merchant is not None and not isinstance(merchant, str):
        raise ValueError("Field 'merchant' must be a string when present")

    status = event.get("status")
    if status is not None and not isinstance(status, str):
        raise ValueError("Field 'status' must be a string when present")

    return {
        "event_id": event["event_id"].strip(),
        "transaction_id": event["transaction_id"].strip(),
        "account_id": event["account_id"],
        "customer_id": event["customer_id"],
        "amount": f"{amount:.2f}",
        "currency": event["currency"].strip(),
        "transaction_type": event["transaction_type"].strip(),
        "channel": event["channel"].strip(),
        "merchant": merchant.strip() if isinstance(merchant, str) else None,
        "status": status.strip() if isinstance(status, str) else None,
        "event_ts": utc_ts.isoformat(),
        "ingest_ts": datetime.now(timezone.utc).isoformat(),
        "_event_time": utc_ts.timestamp(),
    }


def format_for_bigquery(event: dict[str, Any]) -> dict[str, Any]:
    """Strip internal Beam metadata and project columns matching bronze_streaming_transactions."""
    return {col: event.get(col) for col in BQ_COLUMNS}


class ParseAndValidateEvent(beam.DoFn):
    """Route valid transaction events to main output and invalid payloads to deadletter."""

    def process(self, message: bytes):
        try:
            yield parse_and_validate_event(message)
        except Exception as exc:  # noqa: BLE001 - intentional DLQ boundary
            LOGGER.warning("Routing invalid message to DLQ: %s", exc)
            yield beam.pvalue.TaggedOutput(
                DEADLETTER_TAG,
                build_deadletter_payload(message, str(exc)),
            )


class KeepFirstRecord(beam.CombineFn):
    """Keep the first non-None record per event_id within a window."""

    def create_accumulator(self):
        return None

    def add_input(self, accumulator, element):
        return accumulator if accumulator is not None else element

    def merge_accumulators(self, accumulators):
        for acc in accumulators:
            if acc is not None:
                return acc
        return None

    def extract_output(self, accumulator):
        return accumulator


class ProcessBankingEvents(beam.PTransform):
    """Validate, window, deduplicate by event_id, and format Pub/Sub events for BigQuery."""

    def __init__(self, window_seconds: int = 60, allowed_lateness_seconds: int = 300) -> None:
        super().__init__()
        self.window_seconds = window_seconds
        self.allowed_lateness_seconds = allowed_lateness_seconds

    def expand(self, pcoll: beam.PCollection):
        events = pcoll | "ParseAndValidate" >> beam.ParDo(
            ParseAndValidateEvent()
        ).with_outputs(DEADLETTER_TAG, main="valid")

        bq_rows = (
            events.valid
            | "AssignEventTime"
            >> beam.Map(lambda e: beam.window.TimestampedValue(e, e["_event_time"]))
            | "WindowInto"
            >> beam.WindowInto(
                FixedWindows(self.window_seconds),
                allowed_lateness=self.allowed_lateness_seconds,
                accumulation_mode=AccumulationMode.DISCARDING,
            )
            | "KeyByEventId" >> beam.Map(lambda e: (e["event_id"], e))
            | "DeduplicateByEventId" >> beam.CombinePerKey(KeepFirstRecord())
            | "DropKey" >> beam.Values()
            | "FormatForBigQuery" >> beam.Map(format_for_bigquery)
        )

        return bq_rows, events[DEADLETTER_TAG]


def parse_args(argv: list[str] | None = None) -> tuple[argparse.Namespace, list[str]]:
    """Parse pipeline configuration flags while forwarding unknown Beam flags."""
    parser = argparse.ArgumentParser(
        description="Dataflow streaming job: Pub/Sub banking transactions -> BigQuery Bronze + DLQ."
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
        "--bronze-dataset",
        default=os.environ.get("BRONZE_DATASET", "banking_lab_bronze"),
        help="Target BigQuery Bronze dataset (default: $BRONZE_DATASET or banking_lab_bronze)",
    )
    parser.add_argument(
        "--scripts-bucket",
        default=os.environ.get("SCRIPTS_BUCKET", ""),
        help="Staging/temp GCS bucket (default: $SCRIPTS_BUCKET or banking-lab-scripts-<project_id>)",
    )
    parser.add_argument(
        "--input-subscription",
        default="",
        help="Full Pub/Sub subscription path (default: projects/<project_id>/subscriptions/banking-lab-transactions-sub)",
    )
    parser.add_argument(
        "--deadletter-topic",
        default="",
        help="Full Pub/Sub DLQ topic path (default: projects/<project_id>/topics/banking-lab-transactions-dlq)",
    )
    parser.add_argument(
        "--output-table",
        default="",
        help="Target BigQuery table (default: <project_id>:<bronze_dataset>.bronze_streaming_transactions)",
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
        "--window-seconds",
        type=int,
        default=60,
        help="Fixed window duration in seconds for deduplication (default: 60)",
    )
    parser.add_argument(
        "--allowed-lateness-seconds",
        type=int,
        default=300,
        help="Allowed lateness in seconds for late events (default: 300)",
    )
    parser.add_argument(
        "--no-wait",
        action="store_true",
        help="Submit asynchronously without blocking on wait_until_finish",
    )

    args, beam_args = parser.parse_known_args(argv)
    if not args.project_id.strip():
        parser.error("--project-id or GCP_PROJECT_ID is required")
    if args.window_seconds <= 0:
        parser.error("--window-seconds must be > 0")
    if args.allowed_lateness_seconds < 0:
        parser.error("--allowed-lateness-seconds must be >= 0")

    return args, beam_args


def build_runtime_config(args: argparse.Namespace) -> dict[str, Any]:
    """Resolve parameterized GCP resource paths from parsed CLI arguments."""
    project_id = args.project_id.strip()
    region = args.region.strip()
    bronze_dataset = args.bronze_dataset.strip()
    scripts_bucket = args.scripts_bucket.strip() or f"banking-lab-scripts-{project_id}"

    return {
        "project_id": project_id,
        "region": region,
        "bronze_dataset": bronze_dataset,
        "scripts_bucket": scripts_bucket,
        "input_subscription": (
            args.input_subscription.strip()
            or f"projects/{project_id}/subscriptions/banking-lab-transactions-sub"
        ),
        "deadletter_topic": (
            args.deadletter_topic.strip()
            or f"projects/{project_id}/topics/banking-lab-transactions-dlq"
        ),
        "output_table": (
            args.output_table.strip()
            or f"{project_id}:{bronze_dataset}.bronze_streaming_transactions"
        ),
        "temp_location": (
            args.temp_location.strip() or f"gs://{scripts_bucket}/dataflow/temp"
        ),
        "staging_location": (
            args.staging_location.strip() or f"gs://{scripts_bucket}/dataflow/staging"
        ),
        "service_account_email": (
            args.service_account_email.strip()
            or f"banking-lab-dataflow-sa@{project_id}.iam.gserviceaccount.com"
        ),
        "subnetwork": args.subnetwork.strip(),
        "window_seconds": args.window_seconds,
        "allowed_lateness_seconds": args.allowed_lateness_seconds,
        "no_wait": args.no_wait,
    }


def run(argv: list[str] | None = None) -> None:
    """Build and execute the streaming Dataflow pipeline."""
    args, beam_args = parse_args(argv)
    cfg = build_runtime_config(args)

    pipeline_options = PipelineOptions(
        beam_args,
        streaming=True,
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
        "Starting streaming pipeline subscription=%s -> table=%s (dlq=%s)",
        cfg["input_subscription"],
        cfg["output_table"],
        cfg["deadletter_topic"],
    )

    pipeline = beam.Pipeline(options=pipeline_options)
    raw_messages = pipeline | "ReadFromPubSub" >> ReadFromPubSub(
        subscription=cfg["input_subscription"]
    )

    bq_rows, deadletter_bytes = raw_messages | "ProcessBankingEvents" >> ProcessBankingEvents(
        window_seconds=cfg["window_seconds"],
        allowed_lateness_seconds=cfg["allowed_lateness_seconds"],
    )

    deadletter_bytes | "WriteDeadLetter" >> WriteToPubSub(
        topic=cfg["deadletter_topic"]
    )

    bq_rows | "WriteToBigQuery" >> WriteToBigQuery(
        table=cfg["output_table"],
        method=WriteToBigQuery.Method.STREAMING_INSERTS,
        write_disposition=BigQueryDisposition.WRITE_APPEND,
        create_disposition=BigQueryDisposition.CREATE_NEVER,
        insert_retry_strategy=RetryStrategy.RETRY_ON_TRANSIENT_ERROR,
    )

    result = pipeline.run()
    job_id = result.job_id() if hasattr(result, "job_id") else None
    if job_id:
        LOGGER.info("Submitted streaming Dataflow job_id=%s", job_id)
    if not cfg["no_wait"]:
        result.wait_until_finish()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    run()
