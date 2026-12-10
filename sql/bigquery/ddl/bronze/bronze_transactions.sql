CREATE TABLE IF NOT EXISTS `{project_id}.{bronze_dataset}.bronze_transactions` (
  transaction_id INT64,
  account_id INT64,
  transaction_type STRING,
  amount STRING,
  transaction_ts TIMESTAMP,
  channel STRING,
  status STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  bronze_load_ts TIMESTAMP
)
PARTITION BY DATE(bronze_load_ts)
CLUSTER BY transaction_id
OPTIONS (
  description = 'Raw batch transactions landed from Cloud SQL via GCS Parquet (amount stored decimal-safe as STRING)'
);
