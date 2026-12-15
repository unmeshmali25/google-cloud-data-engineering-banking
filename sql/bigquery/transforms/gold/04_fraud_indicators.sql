-- Intentional: keep all statuses (SUCCESS, FAILED, REVERSED) so repeated high-value
-- declined attempts are still flagged as a fraud signal. Produces a cumulative
-- all-time high-value summary per account stamped with today's snapshot_date.
MERGE `{project_id}.{gold_dataset}.fraud_indicators` AS tgt
USING (
  SELECT
    account_id,
    COUNT(*) AS suspicious_txn_count,
    SUM(amount) AS suspicious_amount,
    'HIGH_VALUE_TXNS' AS flag_reason,
    CURRENT_DATE() AS snapshot_date
  FROM `{project_id}.{silver_dataset}.fact_transactions`
  WHERE amount >= NUMERIC '10000'
  GROUP BY account_id
) AS src
ON tgt.account_id = src.account_id
  AND tgt.flag_reason = src.flag_reason
  AND tgt.snapshot_date = src.snapshot_date
WHEN MATCHED THEN
  UPDATE SET
    suspicious_txn_count = src.suspicious_txn_count,
    suspicious_amount = src.suspicious_amount
WHEN NOT MATCHED THEN
  INSERT (
    account_id,
    suspicious_txn_count,
    suspicious_amount,
    flag_reason,
    snapshot_date
  )
  VALUES (
    src.account_id,
    src.suspicious_txn_count,
    src.suspicious_amount,
    src.flag_reason,
    src.snapshot_date
  );
