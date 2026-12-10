CREATE TABLE IF NOT EXISTS `{project_id}.{metadata_dataset}.cdc_config` (
  source STRING NOT NULL,
  table_name STRING NOT NULL,
  primary_key STRING NOT NULL,
  watermark_column STRING NOT NULL,
  is_active BOOL NOT NULL,
  last_success_ts TIMESTAMP
)
OPTIONS (
  description = 'CDC watermark tracking per source table for Dataflow batch ingestion'
);
