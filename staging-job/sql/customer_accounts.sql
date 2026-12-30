INSERT INTO `{{target_table}}`
  (customer_id, first_name, last_name, email, date_of_birth, account_type, account_status,
   opened_date, country, run_id, source_file, processed_at)
SELECT
  TRIM(customer_id),
  TRIM(first_name),
  TRIM(last_name),
  LOWER(TRIM(email)),
  CAST(TRIM(date_of_birth) AS DATE),
  UPPER(TRIM(account_type)),
  UPPER(TRIM(account_status)),
  CAST(TRIM(opened_date) AS DATE),
  NULLIF(UPPER(TRIM(country)), ''),
  run_id,
  source_file,
  CURRENT_TIMESTAMP()
FROM `{{source_table}}`
WHERE run_id = @run_id
