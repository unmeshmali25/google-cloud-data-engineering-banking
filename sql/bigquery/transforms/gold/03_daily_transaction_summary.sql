MERGE `{project_id}.{gold_dataset}.daily_transaction_summary` AS tgt
USING (
  SELECT
    DATE(transaction_ts) AS transaction_date,
    channel,
    COUNT(*) AS total_transactions,
    SUM(amount) AS total_amount
  FROM `{project_id}.{silver_dataset}.fact_transactions`
  WHERE status = 'SUCCESS'
  GROUP BY
    transaction_date,
    channel
) AS src
ON tgt.transaction_date = src.transaction_date
  AND tgt.channel = src.channel
WHEN MATCHED THEN
  UPDATE SET
    total_transactions = src.total_transactions,
    total_amount = src.total_amount
WHEN NOT MATCHED THEN
  INSERT (
    transaction_date,
    channel,
    total_transactions,
    total_amount
  )
  VALUES (
    src.transaction_date,
    src.channel,
    src.total_transactions,
    src.total_amount
  );
