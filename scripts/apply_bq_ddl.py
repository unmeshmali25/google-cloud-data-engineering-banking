#!/usr/bin/env python3
"""Render and apply BigQuery DDL and seed scripts in deterministic order."""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

PLACEHOLDER_PATTERN = re.compile(r"\{([a-z_]+)\}")
REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SQL_DIR = REPO_ROOT / "sql" / "bigquery"


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser with Terraform/Composer env var defaults."""
    parser = argparse.ArgumentParser(
        description="Render and run parameterized BigQuery DDL and seed SQL files."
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
        "--raw-bucket",
        default=os.environ.get("RAW_BUCKET", ""),
        help="Raw landing GCS bucket name (default: $RAW_BUCKET or banking-lab-raw-<project_id>)",
    )
    parser.add_argument(
        "--sql-dir",
        type=Path,
        default=DEFAULT_SQL_DIR,
        help=f"Root directory containing ddl/ and seed/ SQL folders (default: {DEFAULT_SQL_DIR})",
    )
    parser.add_argument(
        "--scope",
        choices=("all", "ddl", "seed"),
        default="all",
        help="Which SQL phases to run (default: all)",
    )
    parser.add_argument(
        "--layers",
        default="metadata,bronze,silver,gold",
        help="Comma-separated ordered DDL layer directories to run (default: metadata,bronze,silver,gold)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate SQL with BigQuery dry-run without mutating tables",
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


def render_sql(sql_text: str, context: dict[str, str], source_path: Path) -> str:
    """Substitute known {key} placeholders and fail fast on unknown keys."""

    def _replace(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in context:
            raise ValueError(f"Unknown placeholder '{{{key}}}' in {source_path}")
        return context[key]

    return PLACEHOLDER_PATTERN.sub(_replace, sql_text)


def collect_sql_files(sql_dir: Path, scope: str, layers: list[str]) -> list[Path]:
    """Collect SQL files in deterministic DDL-then-seed order."""
    files: list[Path] = []
    if scope in ("all", "ddl"):
        ddl_root = sql_dir / "ddl"
        for layer in layers:
            layer_dir = ddl_root / layer
            if layer_dir.is_dir():
                files.extend(sorted(layer_dir.glob("*.sql")))
    if scope in ("all", "seed"):
        seed_dir = sql_dir / "seed"
        if seed_dir.is_dir():
            files.extend(sorted(seed_dir.glob("*.sql")))
    return files


def resolve_backend(requested: str) -> str:
    """Resolve execution backend ('sdk' if google-cloud-bigquery is available, else 'bq')."""
    if requested != "auto":
        return requested
    try:
        import google.cloud.bigquery  # noqa: F401
    except ImportError:
        return "bq"
    return "sdk"


def run_with_bq_cli(sql: str, project_id: str, location: str, dry_run: bool) -> None:
    """Execute or dry-run SQL via the bq CLI."""
    cmd = [
        "bq",
        "--quiet",
        "query",
        "--use_legacy_sql=false",
        f"--project_id={project_id}",
        f"--location={location}",
    ]
    if dry_run:
        cmd.append("--dry_run")

    result = subprocess.run(cmd, input=sql, text=True, capture_output=True)
    if result.returncode != 0:
        details = "\n".join(part for part in (result.stdout.strip(), result.stderr.strip()) if part)
        raise RuntimeError(f"bq query failed (exit {result.returncode}):\n{details}")


def run_with_sdk(client, bigquery_mod, sql: str, dry_run: bool) -> None:
    """Execute or dry-run SQL via google-cloud-bigquery."""
    job_config = bigquery_mod.QueryJobConfig(use_legacy_sql=False, dry_run=dry_run)
    job = client.query(sql, job_config=job_config)
    if not dry_run:
        job.result()


def format_rel_path(path: Path) -> str:
    """Return path relative to repository root when possible."""
    try:
        return str(path.resolve().relative_to(REPO_ROOT))
    except ValueError:
        return str(path)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point."""
    parser = build_parser()
    args = parser.parse_args(argv)

    project_id = args.project_id.strip()
    if not project_id:
        parser.error("--project-id or GCP_PROJECT_ID is required")

    raw_bucket = args.raw_bucket.strip() or f"banking-lab-raw-{project_id}"
    layers = [layer.strip() for layer in args.layers.split(",") if layer.strip()]

    context = {
        "project_id": project_id,
        "location": args.location.strip(),
        "metadata_dataset": args.metadata_dataset.strip(),
        "bronze_dataset": args.bronze_dataset.strip(),
        "silver_dataset": args.silver_dataset.strip(),
        "gold_dataset": args.gold_dataset.strip(),
        "raw_bucket": raw_bucket,
    }

    sql_files = collect_sql_files(args.sql_dir, args.scope, layers)
    if not sql_files:
        print(f"No SQL files found under {args.sql_dir} for scope={args.scope}", file=sys.stderr)
        return 1

    rendered_entries: list[tuple[Path, str]] = []
    for sql_file in sql_files:
        raw_sql = sql_file.read_text(encoding="utf-8")
        rendered_sql = render_sql(raw_sql, context, sql_file)
        rendered_entries.append((sql_file, rendered_sql))

    if args.render_only:
        for sql_file, rendered_sql in rendered_entries:
            print(f"[RENDER] {format_rel_path(sql_file)}")
            print(rendered_sql.rstrip())
            print()
        return 0

    backend = resolve_backend(args.backend)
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
        rel_path = format_rel_path(sql_file)
        if backend == "sdk":
            run_with_sdk(sdk_client, bigquery_mod, rendered_sql, args.dry_run)
        else:
            run_with_bq_cli(rendered_sql, project_id, context["location"], args.dry_run)
        print(f"{status_tag} {rel_path}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
