SELECT 'opened_before_birth' AS rule, COUNTIF(opened_date < date_of_birth) AS failures
FROM `{{source_table}}`
WHERE run_id = @run_id
