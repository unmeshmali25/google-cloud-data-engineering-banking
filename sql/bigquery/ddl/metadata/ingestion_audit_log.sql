CREATE TABLE IF NOT EXISTS `{project_id}.{metadata_dataset}.ingestion_audit_log` (
  run_id STRING NOT NULL,
  source_table STRING NOT NULL,
  target_table STRING NOT NULL,
  status STRING NOT NULL,
  records_read INT64,
  records_written INT64,
  start_ts TIMESTAMP,
  end_ts TIMESTAMP,
  error_message STRING,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(created_at)
CLUSTER BY source_table, status
OPTIONS (
  description = 'Per-table ingestion run audit trail written by pipeline jobs'
);
