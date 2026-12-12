"""Offline unit and Apache Beam TestPipeline tests for cloudsql_cdc_pipeline."""

from __future__ import annotations

import sqlite3
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from apache_beam.testing.test_pipeline import TestPipeline

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import cloudsql_cdc_pipeline as cdc  # noqa: E402


class TestCloudSQLCDCPipeline(unittest.TestCase):
    """Verify type mapping, row normalization, SQL safety, config, and Parquet CDC extract."""

    def test_pg_type_to_arrow_mappings(self) -> None:
        self.assertEqual(cdc.pg_type_to_arrow("bigint"), pa.int64())
        self.assertEqual(cdc.pg_type_to_arrow("numeric"), pa.string())
        self.assertEqual(cdc.pg_type_to_arrow("timestamp without time zone"), pa.timestamp("us"))
        self.assertEqual(cdc.pg_type_to_arrow("date"), pa.date32())
        self.assertEqual(cdc.pg_type_to_arrow("character varying"), pa.string())
        self.assertEqual(cdc.pg_type_to_arrow("boolean"), pa.bool_())
        self.assertEqual(cdc.pg_type_to_arrow("double precision"), pa.float64())

    def test_normalize_row_decimal_and_timestamps(self) -> None:
        aware_ts = datetime(2026, 12, 12, 10, 30, 0, tzinfo=timezone.utc)
        opened = date(2025, 4, 23)
        row = {
            "account_id": 1001,
            "balance": Decimal("119249.45"),
            "updated_at": aware_ts,
            "opened_date": opened,
            "notes": None,
        }

        normalized = cdc.normalize_row(row)

        self.assertEqual(normalized["account_id"], 1001)
        self.assertEqual(normalized["balance"], "119249.45")
        self.assertIsInstance(normalized["balance"], str)
        self.assertEqual(normalized["updated_at"], datetime(2026, 12, 12, 10, 30, 0))
        self.assertIsNone(normalized["updated_at"].tzinfo)
        self.assertEqual(normalized["opened_date"], opened)
        self.assertIs(type(normalized["opened_date"]), date)
        self.assertIsNone(normalized["notes"])

    def test_validate_identifier_rejects_sql_injection(self) -> None:
        self.assertEqual(cdc.validate_identifier("customers", "table_name"), "customers")
        self.assertEqual(cdc.validate_identifier("updated_at", "watermark_column"), "updated_at")
        for unsafe in ("customers; DROP TABLE users", "1bad", ""):
            with self.assertRaises(ValueError):
                cdc.validate_identifier(unsafe, "table_name")

    def test_build_runtime_config_defaults(self) -> None:
        args, beam_args = cdc.parse_args(["--project-id", "banking-data-project-516317"])
        cfg = cdc.build_runtime_config(args)
        db_cfg = cfg["db_config"]

        self.assertEqual(beam_args, [])
        self.assertEqual(cfg["metadata_dataset"], "banking_lab_metadata")
        self.assertEqual(
            cfg["gcs_raw_prefix"],
            "gs://banking-lab-raw-banking-data-project-516317/cloudsql",
        )
        self.assertEqual(
            cfg["service_account_email"],
            "banking-lab-dataflow-sa@banking-data-project-516317.iam.gserviceaccount.com",
        )
        self.assertEqual(db_cfg["db_name"], "core_banking")
        self.assertEqual(db_cfg["db_user"], "banking_app")
        self.assertEqual(db_cfg["db_password_secret"], "banking-lab-cloudsql-password")
        self.assertEqual(db_cfg["ip_type"], "PRIVATE")

        run_ts = datetime(2026, 12, 12, 14, 5, 9, tzinfo=timezone.utc)
        self.assertEqual(
            cdc.build_parquet_prefix(cfg["gcs_raw_prefix"], "customers", run_ts),
            "gs://banking-lab-raw-banking-data-project-516317/cloudsql/customers/ingestion_date=2026-12-12_140509",
        )

    def test_extract_table_to_parquet_incremental(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            db_path = tmp_path / "test_core_banking.db"
            out_dir = tmp_path / "parquet_out"
            out_dir.mkdir(parents=True, exist_ok=True)

            conn = sqlite3.connect(db_path)
            conn.execute(
                """
                CREATE TABLE accounts (
                    account_id INTEGER PRIMARY KEY,
                    customer_id INTEGER NOT NULL,
                    balance TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.executemany(
                "INSERT INTO accounts (account_id, customer_id, balance, updated_at) VALUES (?, ?, ?, ?)",
                [
                    (1001, 1, "100.00", "2026-12-10T10:00:00"),
                    (1002, 1, "250.75", "2026-12-12T08:00:00"),
                    (1003, 2, "999.99", "2026-12-12T12:00:00"),
                ],
            )
            conn.commit()
            conn.close()

            schema = pa.schema(
                [
                    pa.field("account_id", pa.int64()),
                    pa.field("customer_id", pa.int64()),
                    pa.field("balance", pa.string()),
                    pa.field("updated_at", pa.string()),
                ]
            )
            prefix = str(out_dir / "ingestion_date=2026-12-12_100000")

            with TestPipeline() as pipeline:
                pipeline | cdc.ExtractTableToParquet(
                    table_name="accounts",
                    watermark_column="updated_at",
                    last_ts="2026-12-11T00:00:00",
                    upper_ts="2026-12-12T10:00:00",
                    db_config={
                        "database_url": f"sqlite:///{db_path}",
                        "db_schema": "",
                    },
                    schema=schema,
                    file_path_prefix=prefix,
                )

            parquet_files = sorted(out_dir.glob("*.parquet"))
            self.assertTrue(parquet_files, "Expected at least one Parquet shard file")
            table = pq.read_table(parquet_files)
            rows = table.to_pylist()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["account_id"], 1002)
            self.assertEqual(rows[0]["balance"], "250.75")
            self.assertEqual(table.schema.field("balance").type, pa.string())


if __name__ == "__main__":
    unittest.main()
