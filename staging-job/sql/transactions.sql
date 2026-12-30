INSERT INTO `{{target_table}}`
  (transaction_id, customer_id, transaction_ts, transaction_type, amount, currency, merchant,
   run_id, source_file, processed_at)
SELECT
  TRIM(transaction_id),
  TRIM(customer_id),
  CAST(TRIM(transaction_ts) AS TIMESTAMP),
  UPPER(TRIM(transaction_type)),
  CAST(TRIM(amount) AS NUMERIC),
  UPPER(TRIM(currency)),
  NULLIF(TRIM(merchant), ''),
  run_id,
  source_file,
  CURRENT_TIMESTAMP()
FROM `{{source_table}}`
WHERE run_id = @run_id
