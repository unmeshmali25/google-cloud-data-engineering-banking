CREATE TABLE IF NOT EXISTS `{project_id}.{metadata_dataset}.table_ingestion_config` (
  source_system STRING NOT NULL,
  source_db STRING,
  source_table STRING NOT NULL,
  target_dataset STRING NOT NULL,
  target_table STRING NOT NULL,
  load_type STRING NOT NULL,
  primary_key STRING NOT NULL,
  watermark_column STRING,
  source_path STRING NOT NULL,
  file_format STRING NOT NULL,
  is_active BOOL NOT NULL,
  expected_frequency STRING,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
OPTIONS (
  description = 'Source-to-target ingestion mappings read by Dataproc Bronze jobs'
);
