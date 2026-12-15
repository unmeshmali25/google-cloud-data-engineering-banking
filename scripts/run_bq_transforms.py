#!/usr/bin/env python3
"""Render and run parameterized BigQuery Silver and Gold transform scripts."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

try:
    from scripts import apply_bq_ddl as bq_runner
except ImportError:
    import apply_bq_ddl as bq_runner

DEFAULT_TRANSFORMS_DIR = bq_runner.REPO_ROOT / "sql" / "bigquery" / "transforms"
CANONICAL_LAYER_ORDER = ("silver", "gold")


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser with Terraform/Composer env var defaults."""
    parser = argparse.ArgumentParser(
        description="Render and run BigQuery Silver and Gold SQL transforms in deterministic order."
    )
    parser.add_argument(
        "--project-id",
        default=os.environ.get("GCP_PROJECT_ID", ""),
        help="GCP project ID (default: $GCP_PROJECT_ID)",
    )
    parser.add_argument(
        "--location",
        default=os.environ.get("GCP_REGION", "us-central1"),
        help="BigQuery dataset/job location (default: $GCP_REGION or us-central1)",
    )
    parser.add_argument(
        "--metadata-dataset",
        default=os.environ.get("METADATA_DATASET", "banking_lab_metadata"),
        help="Metadata dataset ID (default: $METADATA_DATASET or banking_lab_metadata)",
    )
    parser.add_argument(
        "--bronze-dataset",
        default=os.environ.get("BRONZE_DATASET", "banking_lab_bronze"),
        help="Bronze dataset ID (default: $BRONZE_DATASET or banking_lab_bronze)",
    )
    parser.add_argument(
        "--silver-dataset",
        default=os.environ.get("SILVER_DATASET", "banking_lab_silver"),
        help="Silver dataset ID (default: $SILVER_DATASET or banking_lab_silver)",
    )
    parser.add_argument(
        "--gold-dataset",
        default=os.environ.get("GOLD_DATASET", "banking_lab_gold"),
        help="Gold dataset ID (default: $GOLD_DATASET or banking_lab_gold)",
    )
    parser.add_argument(
        "--sql-dir",
        type=Path,
        default=DEFAULT_TRANSFORMS_DIR,
        help=f"Root directory containing silver/ and gold/ transform folders (default: {DEFAULT_TRANSFORMS_DIR})",
    )
    parser.add_argument(
        "--layers",
        default="silver,gold",
        help="Comma-separated ordered transform layers to run (default: silver,gold)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate SQL with BigQuery dry-run without executing writes",
    )
    parser.add_argument(
        "--render-only",
        action="store_true",
        help="Print rendered SQL to stdout without calling BigQuery",
    )
    parser.add_argument(
        "--backend",
        choices=("auto", "bq", "sdk"),
        default="auto",
        help="BigQuery execution backend (default: auto)",
    )
    return parser


def resolve_layers(raw_layers: list[str]) -> list[str]:
    """Validate layer names and enforce canonical dependency order (silver before gold)."""
    if not raw_layers:
        raise ValueError("At least one transform layer must be specified")
    unknown = [layer for layer in raw_layers if layer not in CANONICAL_LAYER_ORDER]
    if unknown:
        raise ValueError(
            f"Unknown transform layer(s): {', '.join(unknown)}. "
            f"Valid choices: {', '.join(CANONICAL_LAYER_ORDER)}"
        )
    requested = set(raw_layers)
    return [layer for layer in CANONICAL_LAYER_ORDER if layer in requested]


def collect_transform_files(sql_dir: Path, layers: list[str]) -> list[Path]:
    """Collect transform SQL files in canonical layer order and fail fast if missing."""
    ordered_layers = resolve_layers(layers)
    files: list[Path] = []
    for layer in ordered_layers:
        layer_dir = sql_dir / layer
        if not layer_dir.is_dir():
            raise FileNotFoundError(f"Transform layer directory not found: {layer_dir}")
        layer_files = sorted(layer_dir.glob("*.sql"))
        if not layer_files:
            raise ValueError(f"No transform SQL files found in {layer_dir}")
        files.extend(layer_files)
    return files


def main(argv: list[str] | None = None) -> int:
    """CLI entry point."""
    parser = build_parser()
    args = parser.parse_args(argv)

    project_id = args.project_id.strip()
    if not project_id:
        parser.error("--project-id or GCP_PROJECT_ID is required")

    layers = [layer.strip() for layer in args.layers.split(",") if layer.strip()]
    context = {
        "project_id": project_id,
        "location": args.location.strip(),
        "metadata_dataset": args.metadata_dataset.strip(),
        "bronze_dataset": args.bronze_dataset.strip(),
        "silver_dataset": args.silver_dataset.strip(),
        "gold_dataset": args.gold_dataset.strip(),
    }

    try:
        sql_files = collect_transform_files(args.sql_dir, layers)
    except (ValueError, FileNotFoundError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    rendered_entries: list[tuple[Path, str]] = []
    for sql_file in sql_files:
        raw_sql = sql_file.read_text(encoding="utf-8")
        rendered_sql = bq_runner.render_sql(raw_sql, context, sql_file)
        rendered_entries.append((sql_file, rendered_sql))

    if args.render_only:
        for sql_file, rendered_sql in rendered_entries:
            print(f"[RENDER] {bq_runner.format_rel_path(sql_file)}")
            print(rendered_sql.rstrip())
            print()
        return 0

    backend = bq_runner.resolve_backend(args.backend)
    sdk_client = None
    bigquery_mod = None
    if backend == "sdk":
        try:
            from google.cloud import bigquery as bigquery_mod  # type: ignore[no-redef]
        except ImportError as exc:
            raise RuntimeError("google-cloud-bigquery is not installed for --backend=sdk") from exc
        sdk_client = bigquery_mod.Client(project=project_id, location=context["location"])

    status_tag = "[DRY-RUN OK]" if args.dry_run else "[APPLIED]"
    for sql_file, rendered_sql in rendered_entries:
        rel_path = bq_runner.format_rel_path(sql_file)
        if backend == "sdk":
            bq_runner.run_with_sdk(sdk_client, bigquery_mod, rendered_sql, args.dry_run)
        else:
            bq_runner.run_with_bq_cli(rendered_sql, project_id, context["location"], args.dry_run)
        print(f"{status_tag} {rel_path}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
