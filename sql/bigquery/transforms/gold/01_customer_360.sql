MERGE `{project_id}.{gold_dataset}.customer_360` AS tgt
USING (
  WITH latest_balances AS (
    SELECT
      account_id,
      CAST(balance AS NUMERIC) AS balance
    FROM (
      SELECT
        account_id,
        balance,
        ROW_NUMBER() OVER (
          PARTITION BY account_id
          ORDER BY updated_at DESC, bronze_load_ts DESC
        ) AS rn
      FROM `{project_id}.{bronze_dataset}.bronze_accounts`
    )
    WHERE rn = 1
  ),
  account_summary AS (
    SELECT
      a.customer_id,
      COUNT(DISTINCT a.account_sk) AS total_accounts,
      COALESCE(SUM(lb.balance), NUMERIC '0') AS total_balance
    FROM `{project_id}.{silver_dataset}.dim_account` AS a
    LEFT JOIN latest_balances AS lb
      ON a.account_id = lb.account_id
    WHERE a.is_current = TRUE
    GROUP BY a.customer_id
  ),
  txn_summary AS (
    SELECT
      customer_id,
      MAX(transaction_ts) AS last_transaction_ts
    FROM `{project_id}.{silver_dataset}.fact_transactions`
    WHERE status = 'SUCCESS'
    GROUP BY customer_id
  )
  SELECT
    c.customer_sk,
    c.customer_id,
    CONCAT(c.first_name, ' ', c.last_name) AS full_name,
    c.kyc_status,
    COALESCE(acct.total_accounts, 0) AS total_accounts,
    COALESCE(acct.total_balance, NUMERIC '0') AS total_balance,
    txn.last_transaction_ts,
    CURRENT_DATE() AS snapshot_date
  FROM `{project_id}.{silver_dataset}.dim_customer` AS c
  LEFT JOIN account_summary AS acct
    ON c.customer_id = acct.customer_id
  LEFT JOIN txn_summary AS txn
    ON c.customer_id = txn.customer_id
  WHERE c.is_current = TRUE
) AS src
ON tgt.customer_id = src.customer_id
  AND tgt.snapshot_date = src.snapshot_date
WHEN MATCHED THEN
  UPDATE SET
    customer_sk = src.customer_sk,
    full_name = src.full_name,
    kyc_status = src.kyc_status,
    total_accounts = src.total_accounts,
    total_balance = src.total_balance,
    last_transaction_ts = src.last_transaction_ts
WHEN NOT MATCHED THEN
  INSERT (
    customer_sk,
    customer_id,
    full_name,
    kyc_status,
    total_accounts,
    total_balance,
    last_transaction_ts,
    snapshot_date
  )
  VALUES (
    src.customer_sk,
    src.customer_id,
    src.full_name,
    src.kyc_status,
    src.total_accounts,
    src.total_balance,
    src.last_transaction_ts,
    src.snapshot_date
  );
