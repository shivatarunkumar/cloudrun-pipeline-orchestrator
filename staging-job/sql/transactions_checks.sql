SELECT rule, failures FROM (
  SELECT
    COUNTIF(IFNULL(TRIM(transaction_id), '') = '') AS missing_transaction_id,
    COUNT(*) - COUNT(DISTINCT TRIM(transaction_id)) AS duplicate_transaction_id,
    COUNTIF(IFNULL(TRIM(customer_id), '') = '') AS missing_customer_id,
    COUNTIF(SAFE_CAST(TRIM(transaction_ts) AS TIMESTAMP) IS NULL) AS invalid_transaction_ts,
    COUNTIF(IFNULL(UPPER(TRIM(transaction_type)), '') NOT IN ('CREDIT', 'DEBIT')) AS invalid_transaction_type,
    COUNTIF(IFNULL(SAFE_CAST(TRIM(amount) AS NUMERIC), 0) <= 0) AS invalid_amount,
    COUNTIF(NOT REGEXP_CONTAINS(IFNULL(UPPER(TRIM(currency)), ''), r'^[A-Z]{3}$')) AS invalid_currency
  FROM `{{source_table}}`
  WHERE run_id = @run_id
)
UNPIVOT (failures FOR rule IN (
  missing_transaction_id, duplicate_transaction_id, missing_customer_id, invalid_transaction_ts,
  invalid_transaction_type, invalid_amount, invalid_currency
))
