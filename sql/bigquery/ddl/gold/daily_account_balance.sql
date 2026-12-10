CREATE TABLE IF NOT EXISTS `{project_id}.{gold_dataset}.daily_account_balance` (
  account_sk STRING,
  account_id INT64,
  customer_id INT64,
  balance NUMERIC,
  balance_date DATE
)
PARTITION BY balance_date
CLUSTER BY account_id
OPTIONS (
  description = 'Daily account balance snapshot keyed to active account surrogate keys'
);
