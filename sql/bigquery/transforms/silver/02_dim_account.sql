MERGE `{project_id}.{silver_dataset}.dim_account` AS tgt
USING (
  WITH run_clock AS (
    SELECT CURRENT_TIMESTAMP() AS run_ts
  ),
  latest_bronze AS (
    SELECT
      ba.account_id,
      ba.customer_id,
      ba.account_type,
      ba.currency,
      ba.status,
      ba.opened_date,
      rc.run_ts
    FROM (
      SELECT
        *,
        ROW_NUMBER() OVER (
          PARTITION BY account_id
          ORDER BY updated_at DESC, bronze_load_ts DESC
        ) AS rn
      FROM `{project_id}.{bronze_dataset}.bronze_accounts`
    ) AS ba
    CROSS JOIN run_clock AS rc
    WHERE ba.rn = 1
  ),
  staged AS (
    SELECT
      lb.account_id AS merge_key,
      lb.account_id,
      lb.customer_id,
      lb.account_type,
      lb.currency,
      lb.status,
      lb.opened_date,
      lb.run_ts
    FROM latest_bronze AS lb

    UNION ALL

    SELECT
      CAST(NULL AS INT64) AS merge_key,
      lb.account_id,
      lb.customer_id,
      lb.account_type,
      lb.currency,
      lb.status,
      lb.opened_date,
      lb.run_ts
    FROM latest_bronze AS lb
    JOIN `{project_id}.{silver_dataset}.dim_account` AS cur
      ON cur.account_id = lb.account_id
      AND cur.is_current = TRUE
    WHERE
      cur.customer_id IS DISTINCT FROM lb.customer_id
      OR cur.account_type IS DISTINCT FROM lb.account_type
      OR cur.currency IS DISTINCT FROM lb.currency
      OR cur.status IS DISTINCT FROM lb.status
      OR cur.opened_date IS DISTINCT FROM lb.opened_date
  )
  SELECT * FROM staged
) AS src
ON tgt.account_id = src.merge_key
  AND tgt.is_current = TRUE
WHEN MATCHED AND (
  tgt.customer_id IS DISTINCT FROM src.customer_id
  OR tgt.account_type IS DISTINCT FROM src.account_type
  OR tgt.currency IS DISTINCT FROM src.currency
  OR tgt.status IS DISTINCT FROM src.status
  OR tgt.opened_date IS DISTINCT FROM src.opened_date
) THEN
  UPDATE SET
    effective_end_ts = src.run_ts,
    is_current = FALSE
WHEN NOT MATCHED THEN
  INSERT (
    account_sk,
    account_id,
    customer_id,
    account_type,
    currency,
    status,
    opened_date,
    effective_start_ts,
    effective_end_ts,
    is_current
  )
  VALUES (
    GENERATE_UUID(),
    src.account_id,
    src.customer_id,
    src.account_type,
    src.currency,
    src.status,
    src.opened_date,
    src.run_ts,
    TIMESTAMP '9999-12-31 00:00:00 UTC',
    TRUE
  );
