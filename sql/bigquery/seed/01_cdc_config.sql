MERGE `{project_id}.{metadata_dataset}.cdc_config` AS tgt
USING (
  SELECT
    'cloudsql' AS source,
    'customers' AS table_name,
    'customer_id' AS primary_key,
    'updated_at' AS watermark_column,
    TRUE AS is_active,
    TIMESTAMP '1970-01-01 00:00:00 UTC' AS last_success_ts
  UNION ALL
  SELECT
    'cloudsql' AS source,
    'accounts' AS table_name,
    'account_id' AS primary_key,
    'updated_at' AS watermark_column,
    TRUE AS is_active,
    TIMESTAMP '1970-01-01 00:00:00 UTC' AS last_success_ts
  UNION ALL
  SELECT
    'cloudsql' AS source,
    'transactions' AS table_name,
    'transaction_id' AS primary_key,
    'updated_at' AS watermark_column,
    TRUE AS is_active,
    TIMESTAMP '1970-01-01 00:00:00 UTC' AS last_success_ts
) AS src
ON tgt.source = src.source
  AND tgt.table_name = src.table_name
WHEN NOT MATCHED THEN
  INSERT (source, table_name, primary_key, watermark_column, is_active, last_success_ts)
  VALUES (src.source, src.table_name, src.primary_key, src.watermark_column, src.is_active, src.last_success_ts);
