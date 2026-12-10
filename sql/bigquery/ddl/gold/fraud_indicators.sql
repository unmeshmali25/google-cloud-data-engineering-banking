CREATE TABLE IF NOT EXISTS `{project_id}.{gold_dataset}.fraud_indicators` (
  account_id INT64,
  suspicious_txn_count INT64,
  suspicious_amount NUMERIC,
  flag_reason STRING,
  snapshot_date DATE
)
PARTITION BY snapshot_date
CLUSTER BY account_id
OPTIONS (
  description = 'Daily flagged high-value or suspicious transaction indicators per account'
);
