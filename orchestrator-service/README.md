# orchestrator-service

A Cloud Run service that triggers pipeline jobs and tracks their status. This folder is
self-contained: it can be copied, built and tested on its own.

| Endpoint | Called by | Does |
|---|---|---|
| `POST /event-processor` | Pub/Sub topic `pipeline-events` | Triggers jobs: the first for a new file, the next when a stage completes |
| `POST /job-status` | Pub/Sub topic `job-status` | Updates the job's row in BigQuery, found by `event_id` |
| `POST /reconcile` | Cloud Scheduler, every 5 minutes | Recovers jobs that ended without reporting back |
| `GET /runs/{run_id}` | You | Shows the current state of a run |
| `GET /health` | You | Health check |

## Configuration

`config/pipelines.yaml` lists the pipelines, their stages, and the Cloud Run job for each stage.

| Environment variable | Example |
|---|---|
| `PROJECT_ID` | `my-project` |
| `REGION` | `europe-west2` (also the BigQuery location) |
| `LANDING_BUCKET` | `my-project-pipeline-landing` |
| `STATE_BUCKET` | `my-project-pipeline-state` |
| `JOB_RUNS_TABLE` | `pipeline_ops.job_runs` |

The buckets, topics, table and Cloud Run jobs must already exist. This folder does not create them.

## What the jobs must do

The service passes `EVENT_ID`, `RUN_ID`, `PIPELINE_ID`, `STAGE`, `ATTEMPT`, `SOURCE_FILE` and
`SOURCE_GENERATION` to each job as environment variables. Each job must publish:

1. `JobStatus` to `job-status` when it starts and when it ends.
2. `StageCompleted` to `pipeline-events` when it ends.

Both formats are in `app/messages.py`.

## Test and build

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest
docker build -t orchestrator-service .
```
