# Mock data

All people and values are invented. Folders under `success/`, `failure/` and `faults/` are the
object prefixes used in the landing bucket.

| File | Command | Expected result |
|---|---|---|
| `success/customer/customers_valid.csv` | `make mock-success` | `COMPLETED`: 5 rows in each table |
| `success/transactions/transactions_valid.csv` | `make mock-success` | `COMPLETED`: 6 raw, 6 staging, 5 curated rows |
| `failure/customer/customers_missing_column.csv` | `make mock-failure` | raw `FAILED`: unexpected header |
| `failure/customer/customers_no_rows.csv` | `make mock-failure` | raw `FAILED`: no data rows |
| `failure/customer/customers_bad_values.csv` | `make mock-failure` | staging `FAILED`: bad email, date, account type and a duplicate ID |
| `failure/transactions/transactions_bad_amount.csv` | `make mock-failure` | staging `FAILED`: invalid amount |
| `failure/transactions/transactions_mixed_currency.csv` | `make mock-failure` | curation `FAILED`: mixed currency in one day |
| `failure/unmatched/notes.txt` | `make mock-failure` | No run: logged and acknowledged |
| `faults/customer/fault-raw-flaky.csv` | `make mock-faults` | raw fails once, is retried, then `COMPLETED` |
| `faults/transactions/fault-staging-retryable.csv` | `make mock-faults` | staging fails 3 times, then `FAILED` |
| `faults/customer/fault-raw-crash.csv` | `make mock-faults` | raw dies silently 3 times; `/reconcile` finds each one, then `FAILED` (about 10-25 minutes) |

Bad data is never retried, because the result would be the same.

The files in `faults/` contain valid data. The jobs fail on purpose because of the file name
(`fault-<stage>-<flaky|retryable|crash>`), and only when `FAULT_INJECTION=true`.

`make mock-malformed` publishes an invalid `job-status` message. After 10 delivery attempts it
moves to the `job-status-dead-letter` topic.

Uploading a file again creates a new generation, so it starts a new run.
