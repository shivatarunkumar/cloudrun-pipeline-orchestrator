# cloudrun-pipeline-orchestrator
Event-driven orchestrator on Cloud Run that chains raw, staging and curation jobs from GCS to BigQuery using Pub/Sub, with full run tracking.

See [context.md](context.md) for the design and [mock-data/README.md](mock-data/README.md) for the test scenarios.

## Quick start

You need `gcloud`, `terraform` 1.4 or later, and a GCP project with billing enabled.

```bash
gcloud auth login
gcloud auth application-default login

make gcp-setup PROJECT_ID=my-project    # creates billable resources; asks first
make gcp-check PROJECT_ID=my-project    # read-only: is every resource there and ready?
make mock-success PROJECT_ID=my-project
make status PROJECT_ID=my-project
make gcp-destroy PROJECT_ID=my-project  # deletes everything, including data; asks first
```

`PROJECT_ID` defaults to your current gcloud project. Run `make` to list every target.

- Terraform state is stored in `infra/`, so run `gcp-destroy` from the same checkout as `gcp-setup`.
- `gcp-setup` creates datasets called `pipeline_raw`, `pipeline_staging`, `pipeline_curation` and `pipeline_ops`. It fails if they already exist in the project.
- Set `FAULT_INJECTION=false` for production. See the mock data README.

## How messages flow

| Topic | Endpoint | Does |
|---|---|---|
| `pipeline-events` | `/event-processor` | Triggers jobs: the first one for a new file, the next one when a stage completes |
| `job-status` | `/job-status` | Updates the job's row in BigQuery, found by `event_id`. Never triggers anything |

## Tracking table

`pipeline_ops.job_runs` has one row per job, so a file that completes has three: raw, staging and
curation. The orchestrator inserts the row when it triggers the job and updates that row when the
job reports `RUNNING`, `SUCCEEDED` or `FAILED`. A retry updates the same row and raises `attempt`.

## Debugging a run

```bash
make status                      # find the run_id and what failed
make logs RUN_ID=<run_id>        # every step of that run, across the service and all jobs
make logs SEVERITY=ERROR SINCE=1d
```

In Logs Explorer, filter on `jsonPayload.run_id="<run_id>"`. Each line has a readable `message`
and a stable `event` name:

| Question | `jsonPayload.event` |
|---|---|
| What message arrived? | `message_received`, `message_rejected`, `file_unmatched` |
| Which job was started, or why not? | `job_triggered`, `job_trigger_failed`, `start_skipped` |
| What happened after a stage ended? | `next_stage`, `stage_retry`, `message_repeated`, `message_ignored` |
| Was the tracking row saved? | `tracking_saved`, `tracking_failed`, `status_updated`, `status_ignored`, `row_not_ready` |
| What did the job do? | `job_started`, `file_checked`, `file_loaded`, `data_checks`, `rows_committed`, `job_succeeded`, `job_failed` |
| Did the job report back? | `message_published`, `publish_failed` |
| How did the run end? | `run_completed`, `run_failed` |
| Did `/reconcile` step in? | `lost_job_found`, `handoff_recovered`, `claim_expired`, `reconcile_failed` |

Lines also carry `message_id` (Pub/Sub), `execution_id` (Cloud Run) and `bigquery_job_id` where
they apply. A container that runs out of memory cannot log, so look it up by `execution_id`.

## Adding a pipeline

1. Add it to `orchestrator-service/config/pipelines.yaml`.
2. Add its table schemas under `infra/bigquery/schemas/<dataset>/`.
3. Add `<pipeline_id>.sql` and `<pipeline_id>_checks.sql` to `staging-job/sql/` and `curation-job/sql/`.
4. Run `make gcp-setup`.

## Tests

```bash
make install
make test
```
