CREATE TABLE IF NOT EXISTS `{project_id}.{bronze_dataset}.bronze_accounts` (
  account_id INT64,
  customer_id INT64,
  account_type STRING,
  balance STRING,
  currency STRING,
  status STRING,
  opened_date DATE,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  bronze_load_ts TIMESTAMP
)
PARTITION BY DATE(bronze_load_ts)
CLUSTER BY account_id
OPTIONS (
  description = 'Raw accounts records landed from Cloud SQL via GCS Parquet (balance stored decimal-safe as STRING)'
);
