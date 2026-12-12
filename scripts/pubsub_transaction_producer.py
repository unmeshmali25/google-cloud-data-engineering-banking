#!/usr/bin/env python3
"""Publish simulated real-time banking transaction events to Cloud Pub/Sub."""

from __future__ import annotations

import argparse
import json
import os
import random
import re
import subprocess
import sys
import time
from datetime import datetime, timezone

CHANNELS = ("ATM", "UPI", "ONLINE", "CARD", "BRANCH")
MERCHANTS = ("AMAZON", "TARGET", "STARBUCKS", "UBER", "DELTA")
TRANSACTION_TYPES = ("DEBIT", "CREDIT")
STATUSES = ("SUCCESS", "FAILED")
STATUS_WEIGHTS = (90, 10)
DEFAULT_TOPIC = "banking-lab-transactions"
MESSAGE_ID_PATTERN = re.compile(r"['\"]?(\d+)['\"]?")


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser for the Pub/Sub transaction producer."""
    parser = argparse.ArgumentParser(
        description="Generate and publish sample banking transaction events to Pub/Sub."
    )
    parser.add_argument(
        "--project-id",
        default=os.environ.get("GCP_PROJECT_ID", ""),
        help="GCP project ID (default: $GCP_PROJECT_ID; optional with --dry-run)",
    )
    parser.add_argument(
        "--topic-id",
        default=os.environ.get("PUBSUB_TRANSACTIONS_TOPIC", DEFAULT_TOPIC),
        help=f"Pub/Sub topic ID (default: $PUBSUB_TRANSACTIONS_TOPIC or {DEFAULT_TOPIC})",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=10,
        help="Number of events to publish; 0 streams until Ctrl-C (default: 10)",
    )
    parser.add_argument(
        "--events-per-second",
        type=float,
        default=2.0,
        help="Target publish rate in events per second (default: 2.0)",
    )
    parser.add_argument(
        "--invalid-rate",
        type=float,
        default=0.0,
        help="Fraction [0.0, 1.0] of malformed payloads for DLQ testing (default: 0.0)",
    )
    parser.add_argument(
        "--duplicate-rate",
        type=float,
        default=0.0,
        help="Fraction [0.0, 1.0] of repeated events for dedup testing (default: 0.0)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional RNG seed for reproducible payloads",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print generated payloads to stdout without publishing to Pub/Sub",
    )
    parser.add_argument(
        "--backend",
        choices=("auto", "sdk", "gcloud"),
        default="auto",
        help="Pub/Sub publishing backend (default: auto)",
    )
    return parser


def generate_valid_event(rng: random.Random) -> dict[str, object]:
    """Generate one valid banking transaction aligned with bronze_streaming_transactions."""
    account_id = rng.randint(1001, 1100)
    customer_id = (account_id - 1001) // 2 + 1
    return {
        "event_id": f"evt_{rng.getrandbits(32):08x}",
        "transaction_id": f"txn_{rng.getrandbits(40):010x}",
        "account_id": account_id,
        "customer_id": customer_id,
        "amount": round(rng.uniform(10.0, 25000.0), 2),
        "currency": "USD",
        "transaction_type": rng.choice(TRANSACTION_TYPES),
        "channel": rng.choice(CHANNELS),
        "merchant": rng.choice(MERCHANTS),
        "status": rng.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0],
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }


def generate_invalid_payload(rng: random.Random, invalid_index: int) -> str:
    """Return either a missing-fields JSON object or corrupt non-JSON text for DLQ tests."""
    if invalid_index % 2 == 0:
        return json.dumps({"event_id": f"evt_{rng.getrandbits(32):08x}", "corrupt": True})
    return "{malformed-json"


def resolve_backend(requested: str) -> str:
    """Use google-cloud-pubsub when installed, otherwise fall back to gcloud CLI."""
    if requested != "auto":
        return requested
    try:
        import google.cloud.pubsub_v1  # noqa: F401
    except ImportError:
        return "gcloud"
    return "sdk"


def publish_with_gcloud(project_id: str, topic_id: str, payload: str) -> str:
    """Publish a single message via gcloud CLI and return its message ID."""
    cmd = [
        "gcloud",
        "--quiet",
        "pubsub",
        "topics",
        "publish",
        topic_id,
        f"--project={project_id}",
        f"--message={payload}",
    ]
    result = subprocess.run(cmd, text=True, capture_output=True)
    if result.returncode != 0:
        details = "\n".join(part for part in (result.stdout.strip(), result.stderr.strip()) if part)
        raise RuntimeError(f"gcloud pubsub publish failed (exit {result.returncode}):\n{details}")

    match = MESSAGE_ID_PATTERN.search(result.stdout)
    return match.group(1) if match else "ok"


def validate_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    """Validate CLI flags and rate bounds."""
    if not args.dry_run and not args.project_id.strip():
        parser.error("--project-id or GCP_PROJECT_ID is required unless --dry-run is set")
    if args.count < 0:
        parser.error("--count must be >= 0")
    if args.events_per_second <= 0:
        parser.error("--events-per-second must be > 0")
    if not 0.0 <= args.invalid_rate <= 1.0:
        parser.error("--invalid-rate must be between 0.0 and 1.0")
    if not 0.0 <= args.duplicate_rate <= 1.0:
        parser.error("--duplicate-rate must be between 0.0 and 1.0")


def main(argv: list[str] | None = None) -> int:
    """CLI entry point."""
    parser = build_parser()
    args = parser.parse_args(argv)
    validate_args(parser, args)

    rng = random.Random(args.seed)
    interval_seconds = 1.0 / args.events_per_second
    project_id = args.project_id.strip()
    topic_id = args.topic_id.strip()

    publisher = None
    topic_path = ""
    backend = "dry-run"
    if not args.dry_run:
        backend = resolve_backend(args.backend)
        if backend == "sdk":
            try:
                from google.cloud import pubsub_v1
            except ImportError as exc:
                raise RuntimeError("google-cloud-pubsub is not installed for --backend=sdk") from exc
            publisher = pubsub_v1.PublisherClient()
            topic_path = publisher.topic_path(project_id, topic_id)

    seen_valid_payloads: list[str] = []
    counts = {"total": 0, "valid": 0, "duplicate": 0, "invalid": 0}

    try:
        while args.count == 0 or counts["total"] < args.count:
            if args.invalid_rate > 0.0 and rng.random() < args.invalid_rate:
                payload = generate_invalid_payload(rng, counts["invalid"])
                kind = "invalid"
                counts["invalid"] += 1
            elif seen_valid_payloads and args.duplicate_rate > 0.0 and rng.random() < args.duplicate_rate:
                payload = rng.choice(seen_valid_payloads)
                kind = "duplicate"
                counts["duplicate"] += 1
            else:
                payload = json.dumps(generate_valid_event(rng))
                seen_valid_payloads.append(payload)
                kind = "valid"
                counts["valid"] += 1

            counts["total"] += 1
            if args.dry_run:
                print(f"[DRY-RUN {kind}] {payload}")
            elif backend == "sdk":
                assert publisher is not None
                msg_id = publisher.publish(topic_path, payload.encode("utf-8")).result(timeout=30)
                print(f"[PUBLISHED {kind} msg_id={msg_id}] {payload}")
            else:
                msg_id = publish_with_gcloud(project_id, topic_id, payload)
                print(f"[PUBLISHED {kind} msg_id={msg_id}] {payload}")

            if args.count == 0 or counts["total"] < args.count:
                time.sleep(interval_seconds)
    except KeyboardInterrupt:
        print("\nStopped by user.", file=sys.stderr)

    print(
        f"Published {counts['total']} events "
        f"(valid={counts['valid']}, duplicate={counts['duplicate']}, invalid={counts['invalid']})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
