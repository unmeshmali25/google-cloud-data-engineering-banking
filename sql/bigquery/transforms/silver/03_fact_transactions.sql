MERGE `{project_id}.{silver_dataset}.fact_transactions` AS tgt
USING (
  WITH latest_accounts AS (
    SELECT
      account_id,
      customer_id,
      currency
    FROM (
      SELECT
        account_id,
        customer_id,
        currency,
        ROW_NUMBER() OVER (
          PARTITION BY account_id
          ORDER BY updated_at DESC, bronze_load_ts DESC
        ) AS rn
      FROM `{project_id}.{bronze_dataset}.bronze_accounts`
    )
    WHERE rn = 1
  ),
  latest_batch_txns AS (
    SELECT
      transaction_id,
      account_id,
      transaction_type,
      amount,
      transaction_ts,
      channel,
      status
    FROM (
      SELECT
        transaction_id,
        account_id,
        transaction_type,
        amount,
        transaction_ts,
        channel,
        status,
        ROW_NUMBER() OVER (
          PARTITION BY transaction_id
          ORDER BY updated_at DESC, bronze_load_ts DESC
        ) AS rn
      FROM `{project_id}.{bronze_dataset}.bronze_transactions`
    )
    WHERE rn = 1
  ),
  unified_transactions AS (
    SELECT
      CAST(bt.transaction_id AS STRING) AS transaction_id,
      bt.account_id,
      a.customer_id,
      bt.transaction_type,
      CAST(bt.amount AS NUMERIC) AS amount,
      a.currency,
      bt.channel,
      CAST(NULL AS STRING) AS merchant,
      bt.status,
      bt.transaction_ts,
      'BATCH' AS source_system,
      1 AS source_priority
    FROM latest_batch_txns AS bt
    -- LEFT JOIN preserves batch transactions if bronze_accounts lags; downstream DQ checks flag null customer_id/currency.
    LEFT JOIN latest_accounts AS a
      ON bt.account_id = a.account_id

    UNION ALL

    SELECT
      transaction_id,
      account_id,
      customer_id,
      transaction_type,
      amount,
      currency,
      channel,
      merchant,
      status,
      event_ts AS transaction_ts,
      'STREAMING' AS source_system,
      2 AS source_priority
    FROM `{project_id}.{bronze_dataset}.bronze_streaming_transactions`
  ),
  deduplicated AS (
    SELECT
      transaction_id,
      account_id,
      customer_id,
      transaction_type,
      amount,
      currency,
      channel,
      merchant,
      status,
      transaction_ts,
      source_system
    FROM (
      SELECT
        transaction_id,
        account_id,
        customer_id,
        transaction_type,
        amount,
        currency,
        channel,
        merchant,
        status,
        transaction_ts,
        source_system,
        ROW_NUMBER() OVER (
          PARTITION BY transaction_id
          ORDER BY source_priority ASC, transaction_ts DESC
        ) AS rn
      FROM unified_transactions
    )
    WHERE rn = 1
  )
  SELECT
    transaction_id,
    account_id,
    customer_id,
    transaction_type,
    amount,
    currency,
    channel,
    merchant,
    status,
    transaction_ts,
    source_system
  FROM deduplicated
) AS src
ON tgt.transaction_id = src.transaction_id
WHEN MATCHED AND (
  tgt.account_id IS DISTINCT FROM src.account_id
  OR tgt.customer_id IS DISTINCT FROM src.customer_id
  OR tgt.transaction_type IS DISTINCT FROM src.transaction_type
  OR tgt.amount IS DISTINCT FROM src.amount
  OR tgt.currency IS DISTINCT FROM src.currency
  OR tgt.channel IS DISTINCT FROM src.channel
  OR tgt.merchant IS DISTINCT FROM src.merchant
  OR tgt.status IS DISTINCT FROM src.status
  OR tgt.transaction_ts IS DISTINCT FROM src.transaction_ts
  OR tgt.source_system IS DISTINCT FROM src.source_system
) THEN
  UPDATE SET
    account_id = src.account_id,
    customer_id = src.customer_id,
    transaction_type = src.transaction_type,
    amount = src.amount,
    currency = src.currency,
    channel = src.channel,
    merchant = src.merchant,
    status = src.status,
    transaction_ts = src.transaction_ts,
    source_system = src.source_system,
    silver_load_ts = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
  INSERT (
    transaction_id,
    account_id,
    customer_id,
    transaction_type,
    amount,
    currency,
    channel,
    merchant,
    status,
    transaction_ts,
    source_system,
    silver_load_ts
  )
  VALUES (
    src.transaction_id,
    src.account_id,
    src.customer_id,
    src.transaction_type,
    src.amount,
    src.currency,
    src.channel,
    src.merchant,
    src.status,
    src.transaction_ts,
    src.source_system,
    CURRENT_TIMESTAMP()
  );
