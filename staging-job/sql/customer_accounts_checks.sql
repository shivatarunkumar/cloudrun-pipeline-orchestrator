SELECT rule, failures FROM (
  SELECT
    COUNTIF(IFNULL(TRIM(customer_id), '') = '') AS missing_customer_id,
    COUNT(*) - COUNT(DISTINCT TRIM(customer_id)) AS duplicate_customer_id,
    COUNTIF(IFNULL(TRIM(first_name), '') = '' OR IFNULL(TRIM(last_name), '') = '') AS missing_name,
    COUNTIF(NOT REGEXP_CONTAINS(IFNULL(TRIM(email), ''), r'^[^@\s]+@[^@\s]+\.[^@\s]+$')) AS invalid_email,
    COUNTIF(SAFE_CAST(TRIM(date_of_birth) AS DATE) IS NULL) AS invalid_date_of_birth,
    COUNTIF(SAFE_CAST(TRIM(opened_date) AS DATE) IS NULL) AS invalid_opened_date,
    COUNTIF(IFNULL(UPPER(TRIM(account_type)), '') NOT IN ('CURRENT', 'SAVINGS')) AS invalid_account_type,
    COUNTIF(IFNULL(UPPER(TRIM(account_status)), '') NOT IN ('ACTIVE', 'DORMANT', 'CLOSED')) AS invalid_account_status
  FROM `{{source_table}}`
  WHERE run_id = @run_id
)
UNPIVOT (failures FOR rule IN (
  missing_customer_id, duplicate_customer_id, missing_name, invalid_email,
  invalid_date_of_birth, invalid_opened_date, invalid_account_type, invalid_account_status
))
