# Project context: cloudrun-pipeline-orchestrator

> Working name. Rename freely.

Event-driven orchestrator on Cloud Run that chains raw, staging and curation jobs from GCS to BigQuery using Pub/Sub, with full run tracking.

## How to use this file

- **Requirements** come from the project owner. Do not change them without asking.
- **Design decisions** are proposed. Follow them unless you find a problem, then raise it.
- **Assumptions** are unconfirmed defaults. Keep them easy to change.
- Work one phase at a time (see "Build phases"). At the end of each phase, stop, show what works and wait for a go-ahead.
- Do not deploy to GCP or create cloud resources without explicit approval.

## Requirements

1. One **Cloud Run service** acts as the orchestrator.
2. Three separate **Cloud Run jobs**:

   | Job | Reads | Writes |
   |---|---|---|
   | raw | File in GCS | BigQuery raw table |
   | staging | Raw table | Staging table |
   | curation | Staging table | Curation table |

3. A file arriving in GCS sends a Pub/Sub notification, which calls the orchestrator, which starts the raw job.
4. Each job publishes a completion message to Pub/Sub. That message calls the orchestrator, which starts the next job.
5. Run context is passed along the whole chain.
6. A BigQuery table records which job was triggered, when, and whether it completed.
7. Everything is event-driven. The orchestrator never blocks waiting for a job.
8. Pub/Sub is push-based: it calls the Cloud Run service when a message arrives. The orchestrator never polls.
9. Firestore must not be used.

## Flow

```
File lands in GCS
  -> topic pipeline-events -> /event-processor -> inserts a row, starts raw job
raw job runs
  -> topic job-status      -> /job-status      -> updates raw's row (RUNNING, then SUCCEEDED)
raw job ends
  -> topic pipeline-events -> /event-processor -> inserts a row, starts staging job
... staging and curation work the same way ...
curation job ends
  -> topic pipeline-events -> /event-processor -> marks run complete
```

## Design decisions

### Pub/Sub
- Two topics, each with its own endpoint. Keep triggering and status updates separate:
  - `pipeline-events` -> `/event-processor`: the only place jobs are triggered. It accepts GCS file notifications (recognised by their `eventType` attribute) and `STAGE_COMPLETED` messages from jobs.
  - `job-status` -> `/job-status`: only updates the tracking row with that `event_id`. It never triggers a job.
- The two messages a job sends when it ends can arrive in either order.
- Push subscriptions to the orchestrator with OIDC authentication. The service does not allow unauthenticated calls.
- Each subscription has a dead-letter topic and retry backoff.
- GCS notifications are limited to `OBJECT_FINALIZE`.

### Run identity
- `run_id` = first 20 hex characters of the SHA-256 of `{bucket}/{object_name}#{generation}`. All three values come from the GCS notification.
- The orchestrator computes it once, when the file notification is handled. It is never recalculated later.
- Do not use a random UUID: each redelivery would look like a new run.
- The same notification delivered twice gives the same `run_id`. A re-uploaded file gives a new one, even if its content is identical.
- `run_id` is passed to every job, message, log line and table row.

### State and duplicate handling
- Pub/Sub delivers at least once, so every handler must be safe to repeat.
- A **GCS state bucket** holds live state and is used for locking. **BigQuery** holds tracking records only and is never used as a lock.
- The state bucket is separate from the landing bucket, so state files never trigger the pipeline.
- State layout:
  - `runs/{run_id}/run.json`: run-level state
  - `runs/{run_id}/{stage}.json`: `status`, `attempt`, `execution_id` and `lease_expires_at`
  - `active/{run_id}/{stage}/{attempt}`: marker for an unfinished stage, so `/reconcile` does not scan every run. Create it before claiming the stage and delete it once the stage has finished and been handled.
- Create state files with `ifGenerationMatch=0`, so only one caller succeeds. Update them with `ifGenerationMatch` set to the generation that was read, so handlers cannot overwrite each other. On a 412 response, read again and re-evaluate.
- To start a stage:
  1. Claim it with a conditional write to its state file. Skip if it is already claimed or running.
  2. Call the Cloud Run Jobs API.
  3. Save the execution ID and mark it `TRIGGERED`.
- If the API call fails, release the claim and return 5xx so Pub/Sub retries.
- A claim whose lease has expired without an execution ID can be taken again. In rare cases this starts a job twice, so **jobs must be idempotent**.
- Ignore messages whose `attempt` is older than the current attempt.
- Never move a stage from a finished status back to `RUNNING`.

### Jobs
- Each job rewrites only its own `run_id` data, so repeating it gives the same result.
- Raw: load the file into a temporary table, then delete and insert rows for that `run_id` in one transaction, adding metadata columns (`run_id`, `source_file`, `ingested_at`).
- Every job publishes `RUNNING` to `job-status` at the start. At the end it publishes `SUCCEEDED` or `FAILED` to `job-status`, then `STAGE_COMPLETED` to `pipeline-events`.
- Publish `SUCCEEDED` only after the data is committed.
- Jobs read their target table and file format from the pipeline config, using `PIPELINE_ID` and `STAGE`.
- Staging and curation run data checks before writing. Bad data is `FAILED` with `retryable: false`.
- Retryable failures are retried immediately.
- Set Cloud Run job task retries to 0. The orchestrator owns retries, so attempts are tracked in one place.

### Lost jobs
- A job that crashes or runs out of memory may never publish a message.
- Cloud Scheduler calls `/reconcile` every 5 minutes. It lists the `active/` markers, compares those stages with the real Cloud Run execution status and handles any that have finished, using the same code path as a normal status message. It waits 2 minutes after an execution ends, so the job's own message is normally handled first.
- `/reconcile` also restarts stages whose claim expired without an execution ID, and repeats the handoff for finished stages that still have a marker.
- A redelivered `STAGE_COMPLETED` message still starts the next stage if that had not happened yet.

### Pipeline configuration
The stage order lives in config, not code. Adding a pipeline should not need a code change.

```yaml
pipelines:
  - pipeline_id: customer_accounts
    match:
      bucket: my-landing-bucket
      pattern: "customer/*.csv"
    file_format: CSV
    max_attempts: 3
    stages:
      - name: raw
        job: raw-job
        target_table: pipeline_raw.customer_accounts
      - name: staging
        job: staging-job
        target_table: pipeline_staging.customer_accounts
      - name: curation
        job: curation-job
        target_table: pipeline_curation.customer_accounts
```

A file matching no pipeline is logged and acknowledged, not retried. A file matching more than one is a configuration error.

## Contracts

### Job status message (topic `job-status`)

```json
{
  "event_id": "3f0c9a52-7d1e-4b8a-9c55-0e6f4f1b2a77",
  "run_id": "afacef56d43cfb426d06",
  "stage": "raw",
  "attempt": 1,
  "status": "SUCCEEDED",
  "execution_id": "raw-job-x7k2p",
  "error_message": null,
  "started_at": "2026-12-30T13:00:00Z",
  "completed_at": "2026-12-30T13:02:10Z"
}
```

`event_id` is the UUID of the tracking row to update. The orchestrator creates it when it first triggers the job and passes it to the job. If the row is not there yet, the endpoint returns 503 and Pub/Sub sends the message again.

### Stage completed message (topic `pipeline-events`)

```json
{
  "type": "STAGE_COMPLETED",
  "run_id": "afacef56d43cfb426d06",
  "pipeline_id": "customer_accounts",
  "stage": "raw",
  "attempt": 1,
  "outcome": "SUCCEEDED",
  "retryable": false,
  "error_message": null,
  "execution_id": "raw-job-x7k2p"
}
```

It says which stage ended, not which to start. The orchestrator finds the next stage in the pipeline config, or retries a failed stage if `retryable` is true.

### Environment variables passed to each job
`EVENT_ID`, `RUN_ID`, `PIPELINE_ID`, `STAGE`, `ATTEMPT`, `SOURCE_FILE`, `SOURCE_GENERATION`

### Orchestrator endpoints

| Method | Path | Purpose |
|---|---|---|
| POST | `/event-processor` | Push endpoint for `pipeline-events`: triggers jobs |
| POST | `/job-status` | Push endpoint for `job-status`: updates the tracking row |
| POST | `/reconcile` | Called by Cloud Scheduler |
| POST | `/runs/{run_id}/rerun?from_stage=` | Rerun from a chosen stage |
| GET | `/runs/{run_id}` | Current run status |
| GET | `/health` | Health check |

Push endpoints return 2xx for handled, duplicate or unmatched messages. They return 5xx for temporary errors. Malformed messages return 4xx and end up in the dead-letter topic.

## BigQuery tracking

One row per job: each file has one row for raw, one for staging and one for curation. Only the orchestrator writes to it. All datasets have a `pipeline_` prefix, so they cannot clash with existing datasets in the project.

```sql
CREATE TABLE pipeline_ops.job_runs (
  event_id             STRING NOT NULL,
  run_id               STRING NOT NULL,
  pipeline_id          STRING NOT NULL,
  stage                STRING NOT NULL,
  job_name             STRING NOT NULL,
  source               STRING NOT NULL,
  target               STRING NOT NULL,
  status               STRING NOT NULL,
  attempt              INT64 NOT NULL,
  max_attempts         INT64 NOT NULL,
  execution_id         STRING,
  error_message        STRING,
  previous_error       STRING,
  triggered_at         TIMESTAMP NOT NULL,
  attempt_triggered_at TIMESTAMP NOT NULL,
  started_at           TIMESTAMP,
  completed_at         TIMESTAMP,
  duration_seconds     INT64,
  source_generation    STRING NOT NULL,
  updated_at           TIMESTAMP NOT NULL
)
PARTITION BY DATE(triggered_at)
CLUSTER BY pipeline_id, run_id;
```

- This table is only about triggering and status. Data processing details, such as row counts, do not belong here. They are planned for a separate table.
- Statuses: `TRIGGERED`, `RUNNING`, `SUCCEEDED`, `FAILED`.
- `source` is what the job read: the file for raw, the raw table for staging, the staging table for curation. `target` is the table it writes. To find the original file of a run, look at `source` on its raw row.
- The row is inserted when the job is triggered. Each status message updates that same row.
- `event_id` identifies the row. Insert with `MERGE`, so a repeated message cannot add a second row.
- The row never moves backwards: a late `RUNNING` does not overwrite `SUCCEEDED`.
- A retry updates the same row and raises `attempt`. `triggered_at` keeps the first trigger time, `attempt_triggered_at` has the current one, and `previous_error` keeps why the last attempt failed. Other details of earlier attempts are in the logs.
- Never use streaming inserts: streamed rows cannot be updated or deleted for a while.

## Service accounts

Use one per component, with the least access that works. Check exact role names against current GCP documentation.

| Account | Needs |
|---|---|
| orchestrator | Run the three jobs with overrides, read executions, read, write and delete objects in the state bucket, write to the `pipeline_ops` dataset |
| raw job | Read the landing bucket, write the raw dataset, run BigQuery jobs, publish to both topics |
| staging job | Read raw, write staging, run BigQuery jobs, publish to both topics |
| curation job | Read staging, write curation, run BigQuery jobs, publish to both topics |
| Pub/Sub push and Scheduler | Invoke the orchestrator |

Google-managed service agents also need access: the GCS agent publishes to `pipeline-events`, and the Pub/Sub agent forwards to the dead-letter topics.

## Assumptions to confirm

| # | Question | Default until confirmed |
|---|---|---|
| 1 | One file type or many, and how many files a day? | Many pipelines, low to moderate volume |
| 2 | Does each file run alone, or wait for a full set? | Each file runs alone |
| 3 | Can two files for the same table run at once? | Yes, no ordering guarantee |
| 4 | How should failures retry? | 3 attempts for retryable errors, then alert |
| 5 | dbt, BigQuery SQL or Python for transformations? | SQL files run by Python, kept behind an interface so dbt can replace it |
| 6 | Infrastructure tool? | Terraform |
| 7 | Region and environments? | `europe-west2`; dev and prod |

**Ask about 2 and 3 before starting Phase 2.** They affect the design most.

## Tech stack

- Python, FastAPI for the orchestrator, Pydantic for message and config validation
- Google Cloud client libraries: Run, Pub/Sub, BigQuery, Storage
- pytest for tests, ruff for linting
- Docker images in Artifact Registry
- Structured JSON logs through `log.py`: a readable `message`, a stable `event` name, and `run_id`, `pipeline_id`, `stage` and `attempt` wherever they apply

## Repo structure

```
.
├── orchestrator-service/   # FastAPI service. Self-contained: uses nothing outside this folder
│   ├── app/
│   ├── config/pipelines.yaml   # pipelines and stage order, also copied into the job images
│   └── tests/
├── raw-job/
├── staging-job/            # main.py plus sql/<pipeline_id>.sql and _checks.sql
├── curation-job/           # same layout as staging-job
├── shared/                 # used by the three jobs only: config, messages, job wrapper, logging
├── infra/                  # all infrastructure
│   ├── *.tf                # Terraform
│   ├── bigquery/schemas/   # one JSON schema per table: <dataset>/<table>.json
│   ├── bigquery/views/
│   ├── cloudbuild.yaml
│   └── scripts/            # behind make gcp-check, gcp-setup and gcp-destroy
├── mock-data/              # success, failure and faults files
├── tests/
└── Makefile
```

## Build phases

1. **Foundation:** repo structure, shared models, config loader, tracking table and view, tests
2. **First slice:** orchestrator and raw job working end to end
3. **Full chain:** staging and curation jobs
4. **Failure handling:** retries, dead-letter topics, `/reconcile`, alerts
5. **Reruns:** restart a run from any stage
6. **Deployment:** Terraform and CI/CD for dev and prod

### Cases the tests must cover
- The same file notification arrives twice: only one raw job starts
- The same success message arrives twice: the next job starts once
- `RUNNING` arrives after `SUCCEEDED`: the status does not go backwards
- The Jobs API call fails: the claim is released and the message is retried
- A job dies without publishing: `/reconcile` picks it up
- Retries run out: the run is marked `FAILED` and no later stage starts
- A job runs twice for the same `run_id`: no duplicate rows

## Out of scope for now

- User interface
- Streaming ingestion
- Dependencies between different pipelines

## First task

Read this file, list any concerns or contradictions, ask about assumptions 2 and 3, then propose a plan for Phase 1. Do not write code until the plan is approved.