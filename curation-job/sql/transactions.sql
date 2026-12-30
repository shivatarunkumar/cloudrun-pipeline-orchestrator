INSERT INTO `{{target_table}}`
  (customer_id, transaction_date, currency, transaction_count, total_credit, total_debit,
   net_amount, run_id, source_file, processed_at)
SELECT
  customer_id,
  DATE(transaction_ts),
  currency,
  COUNT(*),
  SUM(IF(transaction_type = 'CREDIT', amount, 0)),
  SUM(IF(transaction_type = 'DEBIT', amount, 0)),
  SUM(IF(transaction_type = 'CREDIT', amount, -amount)),
  ANY_VALUE(run_id),
  ANY_VALUE(source_file),
  CURRENT_TIMESTAMP()
FROM `{{source_table}}`
WHERE run_id = @run_id
GROUP BY customer_id, DATE(transaction_ts), currency
