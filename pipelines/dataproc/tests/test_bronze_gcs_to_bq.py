"""Offline PySpark unit tests for bronze_gcs_to_bq."""

from __future__ import annotations

import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import bronze_gcs_to_bq as bq_job  # noqa: E402


class TestBronzeGcsToBq(unittest.TestCase):
    """Verify CDC deduplication, DQ checks, empty checks, and audit/config helpers."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("test-bronze-gcs-to-bq")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_deduplicate_cdc_keeps_latest_record(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            parquet_dir = str(Path(tmpdir) / "customers")
            rows = [
                (
                    1,
                    "Neha",
                    "Patel",
                    date(1984, 9, 3),
                    "neha@bank.example",
                    "5555108603",
                    "PENDING",
                    datetime(2026, 12, 10, 10, 0, 0),
                    datetime(2026, 12, 10, 10, 0, 0),
                ),
                (
                    1,
                    "Neha",
                    "Patel",
                    date(1984, 9, 3),
                    "neha@bank.example",
                    "5555108603",
                    "VERIFIED",
                    datetime(2026, 12, 10, 10, 0, 0),
                    datetime(2026, 12, 11, 12, 0, 0),
                ),
                (
                    2,
                    "Ethan",
                    "Bennett",
                    date(1967, 10, 19),
                    "ethan@bank.example",
                    "5558078673",
                    "VERIFIED",
                    datetime(2026, 12, 10, 10, 0, 0),
                    datetime(2026, 12, 10, 10, 0, 0),
                ),
            ]
            self.spark.createDataFrame(
                rows, schema=bq_job.SOURCE_SCHEMA_MAP["customers"]
            ).write.parquet(parquet_dir)

            loaded_df = self.spark.read.schema(bq_job.SOURCE_SCHEMA_MAP["customers"]).parquet(
                parquet_dir
            )
            deduped = bq_job.deduplicate_cdc(loaded_df, "customer_id", "updated_at")
            result = {row.customer_id: row for row in deduped.collect()}

            self.assertEqual(len(result), 2)
            self.assertEqual(result[1].kyc_status, "VERIFIED")
            self.assertIn("bronze_load_ts", deduped.columns)
            self.assertEqual(len(deduped.columns), 10)
            self.assertIsNotNone(result[1].bronze_load_ts)

    def test_dq_rules_pass_on_valid_transactions(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            parquet_dir = str(Path(tmpdir) / "transactions")
            rows = [
                (
                    50001,
                    1001,
                    "DEBIT",
                    "125.50",
                    datetime(2026, 12, 10, 11, 0, 0),
                    "ATM",
                    "SUCCESS",
                    datetime(2026, 12, 10, 11, 0, 0),
                    datetime(2026, 12, 10, 11, 0, 0),
                ),
                (
                    50002,
                    1002,
                    "CREDIT",
                    "499.00",
                    datetime(2026, 12, 10, 11, 5, 0),
                    "ONLINE",
                    "SUCCESS",
                    datetime(2026, 12, 10, 11, 5, 0),
                    datetime(2026, 12, 10, 11, 5, 0),
                ),
            ]
            self.spark.createDataFrame(
                rows, schema=bq_job.SOURCE_SCHEMA_MAP["transactions"]
            ).write.parquet(parquet_dir)

            df = self.spark.read.schema(bq_job.SOURCE_SCHEMA_MAP["transactions"]).parquet(
                parquet_dir
            )
            rules = [
                {"column_name": "transaction_id", "rule_type": "NOT_NULL", "rule_value": None, "severity": "ERROR"},
                {"column_name": "transaction_id", "rule_type": "UNIQUE", "rule_value": None, "severity": "ERROR"},
                {"column_name": "amount", "rule_type": "RANGE", "rule_value": "amount > 0", "severity": "ERROR"},
            ]

            errors, warnings = bq_job.evaluate_dq_rules(df, rules)
            self.assertEqual(errors, [])
            self.assertEqual(warnings, [])

    def test_dq_rules_detect_error_and_warn(self) -> None:
        schema = bq_job.SOURCE_SCHEMA_MAP["transactions"]
        bad_rows = [
            (
                None,
                1001,
                "DEBIT",
                "-10.00",
                datetime(2026, 12, 10, 11, 0, 0),
                "ATM",
                "SUCCESS",
                datetime(2026, 12, 10, 11, 0, 0),
                datetime(2026, 12, 10, 11, 0, 0),
            ),
            (
                50002,
                1002,
                "DEBIT",
                "0.00",
                datetime(2026, 12, 10, 11, 1, 0),
                "ATM",
                "SUCCESS",
                datetime(2026, 12, 10, 11, 1, 0),
                datetime(2026, 12, 10, 11, 1, 0),
            ),
            (
                50002,
                1002,
                "CREDIT",
                "not-numeric",
                datetime(2026, 12, 10, 11, 2, 0),
                "ONLINE",
                "SUCCESS",
                datetime(2026, 12, 10, 11, 2, 0),
                datetime(2026, 12, 10, 11, 2, 0),
            ),
        ]
        bad_df = self.spark.createDataFrame(bad_rows, schema=schema)

        error_rules = [
            {"column_name": "transaction_id", "rule_type": "NOT_NULL", "rule_value": None, "severity": "ERROR"},
            {"column_name": "transaction_id", "rule_type": "UNIQUE", "rule_value": None, "severity": "ERROR"},
            {"column_name": "amount", "rule_type": "RANGE", "rule_value": "amount > 0", "severity": "ERROR"},
        ]
        direct_errors, direct_warnings = bq_job.evaluate_dq_rules(bad_df, error_rules)
        self.assertEqual(direct_warnings, [])
        joined_direct = "; ".join(direct_errors)
        self.assertIn("NOT_NULL", joined_direct)
        self.assertIn("UNIQUE", joined_direct)
        self.assertIn("RANGE", joined_direct)

        with self.assertRaises(bq_job.DataQualityError) as ctx:
            bq_job.process_table_dataframe(bad_df, "transaction_id", "updated_at", error_rules)
        self.assertIn("NOT_NULL", str(ctx.exception))
        self.assertIn("RANGE", str(ctx.exception))

        warn_rules = [dict(rule, severity="WARN") for rule in error_rules]
        bronze_df, read_cnt, write_cnt, warnings = bq_job.process_table_dataframe(
            bad_df, "transaction_id", "updated_at", warn_rules
        )
        try:
            self.assertEqual(read_cnt, 3)
            self.assertEqual(write_cnt, 2)
            self.assertEqual(len(warnings), 2)  # NOT_NULL + RANGE (UNIQUE passes after dedup)
        finally:
            bronze_df.unpersist()

    def test_process_table_dataframe_empty_raises(self) -> None:
        empty_df = self.spark.createDataFrame([], schema=bq_job.SOURCE_SCHEMA_MAP["customers"])
        with self.assertRaises(ValueError):
            bq_job.process_table_dataframe(empty_df, "customer_id", "updated_at", [])

    def test_build_runtime_config_defaults_and_audit_record(self) -> None:
        args = bq_job.parse_args(["--project-id", "banking-data-project-516317"])
        cfg = bq_job.build_runtime_config(args)

        self.assertEqual(cfg["bronze_dataset"], "banking_lab_bronze")
        self.assertEqual(cfg["metadata_dataset"], "banking_lab_metadata")
        self.assertEqual(cfg["temp_bucket"], "banking-lab-scripts-banking-data-project-516317")
        self.assertTrue(cfg["fail_on_error"])

        start_ts = datetime(2026, 12, 15, 16, 0, 0, tzinfo=timezone.utc)
        end_ts = datetime(2026, 12, 15, 16, 0, 12, tzinfo=timezone.utc)
        rec = bq_job.build_audit_record(
            run_id=cfg["run_id"],
            source_table="customers",
            target_table="bronze_customers",
            status="SUCCESS",
            records_read=50,
            records_written=50,
            start_ts=start_ts,
            end_ts=end_ts,
        )
        audit_df = self.spark.createDataFrame([rec], schema=bq_job.AUDIT_SCHEMA)
        self.assertEqual(audit_df.count(), 1)
        self.assertEqual(audit_df.columns[0], "run_id")
        self.assertEqual(len(audit_df.columns), 10)


if __name__ == "__main__":
    unittest.main()
