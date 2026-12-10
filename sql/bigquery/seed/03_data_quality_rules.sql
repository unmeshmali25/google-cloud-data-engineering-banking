MERGE `{project_id}.{metadata_dataset}.data_quality_rules` AS tgt
USING (
  SELECT
    'customers' AS source_table,
    'customer_id' AS column_name,
    'NOT_NULL' AS rule_type,
    CAST(NULL AS STRING) AS rule_value,
    'ERROR' AS severity,
    TRUE AS is_active
  UNION ALL
  SELECT
    'customers' AS source_table,
    'customer_id' AS column_name,
    'UNIQUE' AS rule_type,
    CAST(NULL AS STRING) AS rule_value,
    'ERROR' AS severity,
    TRUE AS is_active
  UNION ALL
  SELECT
    'accounts' AS source_table,
    'account_id' AS column_name,
    'NOT_NULL' AS rule_type,
    CAST(NULL AS STRING) AS rule_value,
    'ERROR' AS severity,
    TRUE AS is_active
  UNION ALL
  SELECT
    'accounts' AS source_table,
    'account_id' AS column_name,
    'UNIQUE' AS rule_type,
    CAST(NULL AS STRING) AS rule_value,
    'ERROR' AS severity,
    TRUE AS is_active
  UNION ALL
  SELECT
    'transactions' AS source_table,
    'transaction_id' AS column_name,
    'NOT_NULL' AS rule_type,
    CAST(NULL AS STRING) AS rule_value,
    'ERROR' AS severity,
    TRUE AS is_active
  UNION ALL
  SELECT
    'transactions' AS source_table,
    'transaction_id' AS column_name,
    'UNIQUE' AS rule_type,
    CAST(NULL AS STRING) AS rule_value,
    'ERROR' AS severity,
    TRUE AS is_active
  UNION ALL
  SELECT
    'transactions' AS source_table,
    'amount' AS column_name,
    'RANGE' AS rule_type,
    'amount > 0' AS rule_value,
    'ERROR' AS severity,
    TRUE AS is_active
) AS src
ON tgt.source_table = src.source_table
  AND tgt.column_name = src.column_name
  AND tgt.rule_type = src.rule_type
WHEN MATCHED THEN
  UPDATE SET
    rule_value = src.rule_value,
    severity = src.severity
WHEN NOT MATCHED THEN
  INSERT (
    source_table,
    column_name,
    rule_type,
    rule_value,
    severity,
    is_active,
    created_at
  )
  VALUES (
    src.source_table,
    src.column_name,
    src.rule_type,
    src.rule_value,
    src.severity,
    src.is_active,
    CURRENT_TIMESTAMP()
  );
