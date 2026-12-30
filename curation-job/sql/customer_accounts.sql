INSERT INTO `{{target_table}}`
  (customer_id, full_name, email_domain, account_type, is_active, opened_date, opened_year,
   country, run_id, source_file, processed_at)
SELECT
  customer_id,
  CONCAT(first_name, ' ', last_name),
  SPLIT(email, '@')[SAFE_OFFSET(1)],
  account_type,
  account_status = 'ACTIVE',
  opened_date,
  EXTRACT(YEAR FROM opened_date),
  country,
  run_id,
  source_file,
  CURRENT_TIMESTAMP()
FROM `{{source_table}}`
WHERE run_id = @run_id
