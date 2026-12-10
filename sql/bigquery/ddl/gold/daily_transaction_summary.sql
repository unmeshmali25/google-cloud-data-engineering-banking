CREATE TABLE IF NOT EXISTS `{project_id}.{gold_dataset}.daily_transaction_summary` (
  transaction_date DATE,
  channel STRING,
  total_transactions INT64,
  total_amount NUMERIC
)
PARTITION BY transaction_date
CLUSTER BY channel
OPTIONS (
  description = 'Daily transaction volume and amount aggregated by payment channel'
);
