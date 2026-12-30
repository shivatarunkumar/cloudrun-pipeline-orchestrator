-- A daily total only makes sense in one currency.
SELECT 'mixed_currency_in_one_day' AS rule, COUNT(*) AS failures
FROM (
  SELECT customer_id, DATE(transaction_ts) AS transaction_date
  FROM `{{source_table}}`
  WHERE run_id = @run_id
  GROUP BY customer_id, transaction_date
  HAVING COUNT(DISTINCT currency) > 1
)
