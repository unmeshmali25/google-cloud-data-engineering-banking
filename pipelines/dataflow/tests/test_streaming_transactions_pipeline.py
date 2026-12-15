"""Offline Apache Beam TestPipeline tests for streaming_transactions_pipeline."""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to
import apache_beam as beam

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import streaming_transactions_pipeline as stp  # noqa: E402


class TestStreamingTransactionsPipeline(unittest.TestCase):
    """Verify validation, DLQ routing, deduplication, and runtime defaults."""

    def test_valid_events_and_deduplication(self) -> None:
        evt_1 = {
            "event_id": "evt_11111111",
            "transaction_id": "txn_aaaaaaaaaa",
            "account_id": 1001,
            "customer_id": 1,
            "amount": 125.5,
            "currency": "USD",
            "transaction_type": "DEBIT",
            "channel": "CARD",
            "merchant": "AMAZON",
            "status": "SUCCESS",
            "event_ts": "2026-12-11T12:00:10+00:00",
        }
        evt_2 = {
            "event_id": "evt_22222222",
            "transaction_id": "txn_bbbbbbbbbb",
            "account_id": 1042,
            "customer_id": 21,
            "amount": 900.00,
            "currency": "USD",
            "transaction_type": "CREDIT",
            "channel": "UPI",
            "merchant": "TARGET",
            "status": "FAILED",
            "event_ts": "2026-12-11T12:00:25Z",
        }
        inputs = [
            json.dumps(evt_1).encode("utf-8"),
            json.dumps(evt_1).encode("utf-8"),  # duplicate event_id within same window
            json.dumps(evt_2).encode("utf-8"),
        ]

        def _check_valid(rows: list[dict]) -> None:
            self.assertEqual(len(rows), 2)
            by_id = {row["event_id"]: row for row in rows}
            self.assertEqual(set(by_id.keys()), {"evt_11111111", "evt_22222222"})
            for row in rows:
                self.assertEqual(set(row.keys()), set(stp.BQ_COLUMNS))
                self.assertTrue(row["ingest_ts"])
            self.assertEqual(by_id["evt_11111111"]["amount"], "125.50")
            self.assertEqual(by_id["evt_11111111"]["status"], "SUCCESS")
            self.assertEqual(by_id["evt_22222222"]["amount"], "900.00")
            self.assertEqual(by_id["evt_22222222"]["event_ts"], "2026-12-11T12:00:25+00:00")

        with TestPipeline() as pipeline:
            bq_rows, dlq_bytes = (
                pipeline
                | beam.Create(inputs)
                | stp.ProcessBankingEvents(window_seconds=60, allowed_lateness_seconds=0)
            )
            assert_that(bq_rows, _check_valid, label="AssertDedupedValid")
            assert_that(dlq_bytes, equal_to([]), label="AssertNoDLQ")

    def test_invalid_messages_routed_to_deadletter(self) -> None:
        inputs = [
            b"{malformed-json",
            json.dumps({"event_id": "evt_missing", "corrupt": True}).encode("utf-8"),
            json.dumps(
                {
                    "event_id": "evt_neg",
                    "transaction_id": "txn_neg",
                    "account_id": 1001,
                    "customer_id": 1,
                    "amount": -10.0,
                    "currency": "USD",
                    "transaction_type": "DEBIT",
                    "channel": "ATM",
                    "event_ts": "2026-12-11T12:00:00+00:00",
                }
            ).encode("utf-8"),
            json.dumps(
                {
                    "event_id": "evt_bool",
                    "transaction_id": "txn_bool",
                    "account_id": True,
                    "customer_id": 1,
                    "amount": 50.0,
                    "currency": "USD",
                    "transaction_type": "DEBIT",
                    "channel": "ATM",
                    "event_ts": "2026-12-11T12:00:00+00:00",
                }
            ).encode("utf-8"),
            b"\xff\xfe",
        ]

        def _check_dlq(messages: list[bytes]) -> None:
            self.assertEqual(len(messages), 5)
            envelopes = [json.loads(msg.decode("utf-8")) for msg in messages]
            for env in envelopes:
                self.assertIn("error", env)
                self.assertTrue(env["error"])
                self.assertIn("failed_at", env)
                self.assertIn("raw_message", env)
            self.assertEqual(envelopes[0]["raw_message"], "{malformed-json")

        with TestPipeline() as pipeline:
            bq_rows, dlq_bytes = (
                pipeline
                | beam.Create(inputs)
                | stp.ProcessBankingEvents(window_seconds=60, allowed_lateness_seconds=0)
            )
            assert_that(bq_rows, equal_to([]), label="AssertNoValid")
            assert_that(dlq_bytes, _check_dlq, label="AssertDLQEnvelopes")

    def test_build_runtime_config_defaults(self) -> None:
        args, beam_args = stp.parse_args(["--project-id", "banking-data-project-516317"])
        cfg = stp.build_runtime_config(args)

        self.assertEqual(beam_args, [])
        self.assertEqual(
            cfg["input_subscription"],
            "projects/banking-data-project-516317/subscriptions/banking-lab-transactions-sub",
        )
        self.assertEqual(
            cfg["deadletter_topic"],
            "projects/banking-data-project-516317/topics/banking-lab-transactions-dlq",
        )
        self.assertEqual(
            cfg["output_table"],
            "banking-data-project-516317:banking_lab_bronze.bronze_streaming_transactions",
        )
        self.assertEqual(
            cfg["temp_location"],
            "gs://banking-lab-scripts-banking-data-project-516317/dataflow/temp",
        )
        self.assertEqual(
            cfg["staging_location"],
            "gs://banking-lab-scripts-banking-data-project-516317/dataflow/staging",
        )
        self.assertEqual(
            cfg["service_account_email"],
            "banking-lab-dataflow-sa@banking-data-project-516317.iam.gserviceaccount.com",
        )
        self.assertFalse(cfg["no_wait"])

        no_wait_args, _ = stp.parse_args(
            ["--project-id", "banking-data-project-516317", "--no-wait"]
        )
        self.assertTrue(stp.build_runtime_config(no_wait_args)["no_wait"])


if __name__ == "__main__":
    unittest.main()
