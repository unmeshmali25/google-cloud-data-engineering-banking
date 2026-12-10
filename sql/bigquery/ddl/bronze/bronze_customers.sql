CREATE TABLE IF NOT EXISTS `{project_id}.{bronze_dataset}.bronze_customers` (
  customer_id INT64,
  first_name STRING,
  last_name STRING,
  date_of_birth DATE,
  email STRING,
  phone STRING,
  kyc_status STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  bronze_load_ts TIMESTAMP
)
PARTITION BY DATE(bronze_load_ts)
CLUSTER BY customer_id
OPTIONS (
  description = 'Raw customers records landed from Cloud SQL via GCS Parquet'
);
