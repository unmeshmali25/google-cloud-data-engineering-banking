"""Offline unit and Airflow DagBag integrity tests for Banking Data Platform DAGs."""

from __future__ import annotations

import os
import re
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parents[2]
DAGS_DIR = REPO_ROOT / "airflow" / "dags"
SQL_DIR = REPO_ROOT / "sql" / "bigquery"

if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))

import banking_config  # noqa: E402

try:
    from airflow.models import DagBag  # type: ignore[import-untyped]
    from airflow.providers.google.cloud.operators.dataflow import (  # type: ignore[import-untyped]
        CheckJobRunning,
        DataflowConfiguration,
    )
    from google.api_core.exceptions import NotFound

    AIRFLOW_AVAILABLE = True
except ImportError:
    DagBag = None  # type: ignore[assignment]
    CheckJobRunning = None  # type: ignore[assignment]
    DataflowConfiguration = None  # type: ignore[assignment]
    NotFound = None  # type: ignore[assignment]
    AIRFLOW_AVAILABLE = False

if os.environ.get("REQUIRE_AIRFLOW_TESTS") == "1" and not AIRFLOW_AVAILABLE:
    raise RuntimeError("REQUIRE_AIRFLOW_TESTS=1 is set but apache-airflow is not installed")

EXPECTED_DAG_IDS = {
    "banking_bq_ddl_dag",
    "banking_ingestion_dag",
    "banking_streaming_ingestion_dag",
    "banking_streaming_stop_dag",
    "banking_bronze_dag",
    "banking_silver_dag",
    "banking_gold_dag",
    "banking_master_dag",
}


class TestBankingConfig(unittest.TestCase):
    """Stdlib tests for SQL rendering and BigQuery job config helpers."""

    def test_render_sql_substitutes_and_rejects_unknown(self) -> None:
        context = {
            "project_id": "test-proj",
            "bronze_dataset": "banking_lab_bronze",
        }
        rendered = banking_config.render_sql(
            "SELECT * FROM `{project_id}.{bronze_dataset}.t`",
            context,
            source_name="test.sql",
        )
        self.assertEqual(rendered, "SELECT * FROM `test-proj.banking_lab_bronze.t`")

        with self.assertRaises(ValueError):
            banking_config.render_sql("SELECT {missing_key}", context, source_name="bad.sql")

    def test_all_repo_sql_files_render_cleanly(self) -> None:
        context = {
            "project_id": "test-project",
            "location": "us-central1",
            "metadata_dataset": "banking_lab_metadata",
            "bronze_dataset": "banking_lab_bronze",
            "silver_dataset": "banking_lab_silver",
            "gold_dataset": "banking_lab_gold",
            "raw_bucket": "banking-lab-raw-test-project",
        }
        sql_files = sorted(SQL_DIR.rglob("*.sql"))
        self.assertGreaterEqual(len(sql_files), 24)
        for sql_file in sql_files:
            rendered = banking_config.render_sql(
                sql_file.read_text(encoding="utf-8"),
                context,
                source_name=str(sql_file.relative_to(REPO_ROOT)),
            )
            leftovers = re.findall(r"\{[a-z_]+\}", rendered)
            self.assertEqual(leftovers, [], f"Unrendered placeholders in {sql_file}: {leftovers}")

    def test_build_bq_query_job_config_labels(self) -> None:
        cfg = banking_config.build_bq_query_job_config(
            "SELECT 1;",
            layer="Silver",
            table_name="Dim_Customer",
        )
        self.assertFalse(cfg["query"]["useLegacySql"])
        self.assertEqual(cfg["query"]["query"], "SELECT 1;")
        self.assertEqual(cfg["labels"]["layer"], "silver")
        self.assertEqual(cfg["labels"]["table"], "dim_customer")
        self.assertEqual(cfg["labels"]["domain"], "banking")
        for key, value in cfg["labels"].items():
            self.assertRegex(key, r"^[a-z0-9_-]+$")
            self.assertRegex(value, r"^[a-z0-9_-]+$")


@unittest.skipUnless(AIRFLOW_AVAILABLE, "apache-airflow not installed in this Python environment")
class TestAirflowDagBag(unittest.TestCase):
    """Airflow DagBag parsing, schedule/retry defaults, and dependency checks."""

    _saved_env: dict[str, str | None] = {}
    dagbag: DagBag

    @classmethod
    def setUpClass(cls) -> None:
        test_env = {
            "GCP_PROJECT_ID": "test-project",
            "GCP_REGION": "us-central1",
            "SUBNET_SELF_LINK": "projects/test-project/regions/us-central1/subnetworks/banking-lab-subnet",
            "CLOUDSQL_CONNECTION_NAME": "test-project:us-central1:banking-lab-pg",
        }
        for key, value in test_env.items():
            cls._saved_env[key] = os.environ.get(key)
            os.environ[key] = value

        sys.modules.pop("banking_config", None)
        cls.dagbag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)

    @classmethod
    def tearDownClass(cls) -> None:
        for key, prev in cls._saved_env.items():
            if prev is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = prev
        sys.modules.pop("banking_config", None)

    def test_dagbag_imports_all_dags_without_errors(self) -> None:
        self.assertEqual(self.dagbag.import_errors, {})
        self.assertEqual(set(self.dagbag.dag_ids), EXPECTED_DAG_IDS)

    def test_global_dag_safeguards(self) -> None:
        for dag_id in EXPECTED_DAG_IDS:
            dag = self.dagbag.dags.get(dag_id)
            self.assertIsNotNone(dag)
            self.assertFalse(dag.catchup, f"{dag_id} must set catchup=False")
            self.assertEqual(dag.max_active_runs, 1, f"{dag_id} must set max_active_runs=1")

    def test_bronze_dag_ephemeral_cluster_and_cleanup(self) -> None:
        dag = self.dagbag.dags["banking_bronze_dag"]
        create_task = dag.get_task("create_dataproc_cluster")
        submit_task = dag.get_task("submit_bronze_pyspark_job")
        delete_task = dag.get_task("delete_dataproc_cluster")
        end_task = dag.get_task("end")

        self.assertIn("submit_bronze_pyspark_job", create_task.downstream_task_ids)
        self.assertIn("delete_dataproc_cluster", submit_task.downstream_task_ids)
        self.assertIn("end", submit_task.downstream_task_ids)
        self.assertIn("end", delete_task.downstream_task_ids)
        self.assertEqual(end_task.upstream_task_ids, {"submit_bronze_pyspark_job", "delete_dataproc_cluster"})
        self.assertEqual(delete_task.trigger_rule, "all_done")
        self.assertEqual(create_task.cluster_config["worker_config"]["num_instances"], 0)
        self.assertIn("subnetwork_uri", create_task.cluster_config["gce_cluster_config"])

        import banking_bronze_dag  # noqa: E402

        mock_hook = MagicMock()
        mock_hook.delete_cluster.side_effect = NotFound("Cluster already absent")
        with patch("airflow.providers.google.cloud.hooks.dataproc.DataprocHook", return_value=mock_hook):
            banking_bronze_dag.delete_dataproc_cluster.function(cluster_name="missing-cluster")
        mock_hook.delete_cluster.assert_called_once()

    def test_silver_dag_dims_precede_fact_transactions(self) -> None:
        dag = self.dagbag.dags["banking_silver_dag"]
        load_dim_customer = dag.get_task("load_dim_customer")
        load_dim_account = dag.get_task("load_dim_account")
        render_fact = dag.get_task("render_fact_transactions")
        load_fact = dag.get_task("load_fact_transactions")

        self.assertIn("render_fact_transactions", load_dim_customer.downstream_task_ids)
        self.assertIn("render_fact_transactions", load_dim_account.downstream_task_ids)
        self.assertIn("load_fact_transactions", render_fact.downstream_task_ids)
        self.assertEqual(load_fact.downstream_task_ids, {"end"})

    def test_gold_dag_parallel_transforms(self) -> None:
        dag = self.dagbag.dags["banking_gold_dag"]
        start = dag.get_task("start")
        expected_tables = (
            "customer_360",
            "daily_account_balance",
            "daily_transaction_summary",
            "fraud_indicators",
        )
        self.assertEqual(
            start.downstream_task_ids,
            {f"render_{table}" for table in expected_tables},
        )
        for table in expected_tables:
            render_task = dag.get_task(f"render_{table}")
            load_task = dag.get_task(f"load_{table}")
            self.assertEqual(render_task.downstream_task_ids, {f"load_{table}"})
            self.assertEqual(load_task.downstream_task_ids, {"end"})

    def test_master_dag_orchestration_chain(self) -> None:
        dag = self.dagbag.dags["banking_master_dag"]
        expected_chain = [
            "start",
            "trigger_ingestion_dag",
            "trigger_bronze_dag",
            "trigger_silver_dag",
            "trigger_gold_dag",
            "end",
        ]
        for upstream, downstream in zip(expected_chain, expected_chain[1:]):
            self.assertIn(downstream, dag.get_task(upstream).downstream_task_ids)

    def test_dataflow_dags_options_and_streaming_non_blocking(self) -> None:
        batch_dag = self.dagbag.dags["banking_ingestion_dag"]
        batch_task = batch_dag.get_task("run_cloudsql_cdc_dataflow")
        self.assertTrue(
            any("cloud-sql-python-connector[pg8000]" in req for req in batch_task.py_requirements)
        )
        self.assertIn("project-id", batch_task.pipeline_options)
        self.assertIn("instance-connection-name", batch_task.pipeline_options)
        self.assertIn("subnetwork", batch_task.pipeline_options)
        self.assertTrue(batch_task.dataflow_config["wait_until_finished"])

        streaming_dag = self.dagbag.dags["banking_streaming_ingestion_dag"]
        streaming_task = streaming_dag.get_task("launch_streaming_dataflow")
        self.assertIn("input-subscription", streaming_task.pipeline_options)
        self.assertIn("deadletter-topic", streaming_task.pipeline_options)
        self.assertIs(streaming_task.pipeline_options["no-wait"], True)
        self.assertFalse(streaming_task.dataflow_config["append_job_name"])
        self.assertEqual(
            streaming_task.dataflow_config["check_if_running"],
            CheckJobRunning.FinishIfRunning,
        )
        self.assertFalse(streaming_task.dataflow_config["wait_until_finished"])

        df_cfg = DataflowConfiguration(**streaming_task.dataflow_config)
        self.assertFalse(df_cfg.append_job_name)
        self.assertEqual(df_cfg.check_if_running, CheckJobRunning.FinishIfRunning)
        self.assertFalse(df_cfg.wait_until_finished)

    def test_streaming_stop_dag_drains_job(self) -> None:
        stop_dag = self.dagbag.dags["banking_streaming_stop_dag"]
        stop_task = stop_dag.get_task("drain_streaming_dataflow")
        self.assertTrue(stop_task.drain_pipeline)
        self.assertEqual(stop_task.job_name, banking_config.STREAMING_JOB_NAME)


if __name__ == "__main__":
    unittest.main()
