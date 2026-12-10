CREATE TABLE IF NOT EXISTS `{project_id}.{metadata_dataset}.data_quality_rules` (
  source_table STRING NOT NULL,
  column_name STRING NOT NULL,
  rule_type STRING NOT NULL,
  rule_value STRING,
  severity STRING NOT NULL,
  is_active BOOL NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
OPTIONS (
  description = 'Declarative data quality validation rules applied during Bronze ingestion'
);
