MERGE `{project_id}.{silver_dataset}.dim_customer` AS tgt
USING (
  WITH run_clock AS (
    SELECT CURRENT_TIMESTAMP() AS run_ts
  ),
  latest_bronze AS (
    SELECT
      bc.customer_id,
      bc.first_name,
      bc.last_name,
      bc.date_of_birth,
      bc.email,
      bc.phone,
      bc.kyc_status,
      rc.run_ts
    FROM (
      SELECT
        *,
        ROW_NUMBER() OVER (
          PARTITION BY customer_id
          ORDER BY updated_at DESC, bronze_load_ts DESC
        ) AS rn
      FROM `{project_id}.{bronze_dataset}.bronze_customers`
    ) AS bc
    CROSS JOIN run_clock AS rc
    WHERE bc.rn = 1
  ),
  staged AS (
    SELECT
      lb.customer_id AS merge_key,
      lb.customer_id,
      lb.first_name,
      lb.last_name,
      lb.date_of_birth,
      lb.email,
      lb.phone,
      lb.kyc_status,
      lb.run_ts
    FROM latest_bronze AS lb

    UNION ALL

    SELECT
      CAST(NULL AS INT64) AS merge_key,
      lb.customer_id,
      lb.first_name,
      lb.last_name,
      lb.date_of_birth,
      lb.email,
      lb.phone,
      lb.kyc_status,
      lb.run_ts
    FROM latest_bronze AS lb
    JOIN `{project_id}.{silver_dataset}.dim_customer` AS cur
      ON cur.customer_id = lb.customer_id
      AND cur.is_current = TRUE
    WHERE
      cur.first_name IS DISTINCT FROM lb.first_name
      OR cur.last_name IS DISTINCT FROM lb.last_name
      OR cur.date_of_birth IS DISTINCT FROM lb.date_of_birth
      OR cur.email IS DISTINCT FROM lb.email
      OR cur.phone IS DISTINCT FROM lb.phone
      OR cur.kyc_status IS DISTINCT FROM lb.kyc_status
  )
  SELECT * FROM staged
) AS src
ON tgt.customer_id = src.merge_key
  AND tgt.is_current = TRUE
WHEN MATCHED AND (
  tgt.first_name IS DISTINCT FROM src.first_name
  OR tgt.last_name IS DISTINCT FROM src.last_name
  OR tgt.date_of_birth IS DISTINCT FROM src.date_of_birth
  OR tgt.email IS DISTINCT FROM src.email
  OR tgt.phone IS DISTINCT FROM src.phone
  OR tgt.kyc_status IS DISTINCT FROM src.kyc_status
) THEN
  UPDATE SET
    effective_end_ts = src.run_ts,
    is_current = FALSE
WHEN NOT MATCHED THEN
  INSERT (
    customer_sk,
    customer_id,
    first_name,
    last_name,
    date_of_birth,
    email,
    phone,
    kyc_status,
    effective_start_ts,
    effective_end_ts,
    is_current
  )
  VALUES (
    GENERATE_UUID(),
    src.customer_id,
    src.first_name,
    src.last_name,
    src.date_of_birth,
    src.email,
    src.phone,
    src.kyc_status,
    src.run_ts,
    TIMESTAMP '9999-12-31 00:00:00 UTC',
    TRUE
  );
