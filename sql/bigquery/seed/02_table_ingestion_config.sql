MERGE `{project_id}.{metadata_dataset}.table_ingestion_config` AS tgt
USING (
  SELECT
    'cloudsql' AS source_system,
    'core_banking' AS source_db,
    'customers' AS source_table,
    '{bronze_dataset}' AS target_dataset,
    'bronze_customers' AS target_table,
    'INCREMENTAL' AS load_type,
    'customer_id' AS primary_key,
    'updated_at' AS watermark_column,
    'gs://{raw_bucket}/cloudsql/customers/' AS source_path,
    'parquet' AS file_format,
    TRUE AS is_active,
    'DAILY' AS expected_frequency
  UNION ALL
  SELECT
    'cloudsql' AS source_system,
    'core_banking' AS source_db,
    'accounts' AS source_table,
    '{bronze_dataset}' AS target_dataset,
    'bronze_accounts' AS target_table,
    'INCREMENTAL' AS load_type,
    'account_id' AS primary_key,
    'updated_at' AS watermark_column,
    'gs://{raw_bucket}/cloudsql/accounts/' AS source_path,
    'parquet' AS file_format,
    TRUE AS is_active,
    'DAILY' AS expected_frequency
  UNION ALL
  SELECT
    'cloudsql' AS source_system,
    'core_banking' AS source_db,
    'transactions' AS source_table,
    '{bronze_dataset}' AS target_dataset,
    'bronze_transactions' AS target_table,
    'INCREMENTAL' AS load_type,
    'transaction_id' AS primary_key,
    'updated_at' AS watermark_column,
    'gs://{raw_bucket}/cloudsql/transactions/' AS source_path,
    'parquet' AS file_format,
    TRUE AS is_active,
    'HOURLY' AS expected_frequency
) AS src
ON tgt.source_system = src.source_system
  AND tgt.source_table = src.source_table
  AND tgt.target_dataset = src.target_dataset
  AND tgt.target_table = src.target_table
WHEN MATCHED THEN
  UPDATE SET
    source_db = src.source_db,
    load_type = src.load_type,
    primary_key = src.primary_key,
    watermark_column = src.watermark_column,
    source_path = src.source_path,
    file_format = src.file_format,
    expected_frequency = src.expected_frequency,
    updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
  INSERT (
    source_system,
    source_db,
    source_table,
    target_dataset,
    target_table,
    load_type,
    primary_key,
    watermark_column,
    source_path,
    file_format,
    is_active,
    expected_frequency,
    created_at,
    updated_at
  )
  VALUES (
    src.source_system,
    src.source_db,
    src.source_table,
    src.target_dataset,
    src.target_table,
    src.load_type,
    src.primary_key,
    src.watermark_column,
    src.source_path,
    src.file_format,
    src.is_active,
    src.expected_frequency,
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP()
  );
