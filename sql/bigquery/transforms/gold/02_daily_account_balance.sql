MERGE `{project_id}.{gold_dataset}.daily_account_balance` AS tgt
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
  )
  SELECT
    a.account_sk,
    a.account_id,
    a.customer_id,
    lb.balance,
    CURRENT_DATE() AS balance_date
  FROM `{project_id}.{silver_dataset}.dim_account` AS a
  JOIN latest_balances AS lb
    ON a.account_id = lb.account_id
  WHERE a.is_current = TRUE
) AS src
ON tgt.account_id = src.account_id
  AND tgt.balance_date = src.balance_date
WHEN MATCHED THEN
  UPDATE SET
    account_sk = src.account_sk,
    customer_id = src.customer_id,
    balance = src.balance
WHEN NOT MATCHED THEN
  INSERT (
    account_sk,
    account_id,
    customer_id,
    balance,
    balance_date
  )
  VALUES (
    src.account_sk,
    src.account_id,
    src.customer_id,
    src.balance,
    src.balance_date
  );
