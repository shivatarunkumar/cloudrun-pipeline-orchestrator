"""Cloud Run Jobs and BigQuery adapters."""

from dataclasses import dataclass
from datetime import datetime

from google.api_core import exceptions as gexc


@dataclass(frozen=True)
class Execution:
    state: str  # RUNNING | SUCCEEDED | FAILED
    finished_at: datetime | None = None


class CloudRunJobs:
    def __init__(self, project: str, region: str):
        from google.cloud import run_v2

        self._run = run_v2
        self._jobs = run_v2.JobsClient()
        self._executions = run_v2.ExecutionsClient()
        self._parent = f"projects/{project}/locations/{region}/jobs"

    def start(self, job: str, env: dict[str, str]) -> str:
        """Start the job without waiting for it, and return the short execution ID."""
        r = self._run
        overrides = r.RunJobRequest.Overrides(container_overrides=[
            r.RunJobRequest.Overrides.ContainerOverride(
                env=[r.EnvVar(name=k, value=v) for k, v in env.items()])
        ])
        operation = self._jobs.run_job(
            request=r.RunJobRequest(name=f"{self._parent}/{job}", overrides=overrides))
        return operation.metadata.name.rsplit("/", 1)[-1]

    def get(self, job: str, execution_id: str) -> Execution:
        try:
            e = self._executions.get_execution(
                name=f"{self._parent}/{job}/executions/{execution_id}")
        except gexc.NotFound:
            return Execution("FAILED")
        if not e.completion_time:
            return Execution("RUNNING")
        ok = e.succeeded_count >= e.task_count and not e.failed_count and not e.cancelled_count
        return Execution("SUCCEEDED" if ok else "FAILED", e.completion_time)


class RowNotReady(Exception):
    """The status arrived before the row it updates. Pub/Sub will deliver it again."""


class BigQueryJobRuns:
    """The tracking table: one row per job, found by event_id."""

    TYPES = {"attempt": "INT64", "max_attempts": "INT64",
             "triggered_at": "TIMESTAMP", "attempt_triggered_at": "TIMESTAMP",
             "started_at": "TIMESTAMP", "completed_at": "TIMESTAMP"}

    def __init__(self, table: str, location: str):
        from google.cloud import bigquery

        self._bigquery = bigquery
        self._client = bigquery.Client(location=location)
        self._table = table

    def _query(self, sql: str, values: dict):
        params = [self._bigquery.ScalarQueryParameter(c, self.TYPES.get(c, "STRING"), v)
                  for c, v in values.items()]
        job = self._client.query(
            sql, job_config=self._bigquery.QueryJobConfig(query_parameters=params))
        return job, job.result(timeout=40)

    def triggered(self, row: dict) -> bool:
        """Insert the job's row as TRIGGERED. A retry resets the same row to the new attempt.

        Returns False if the row already has this attempt, so repeating it is harmless.
        """
        row = {c: datetime.fromisoformat(v) if self.TYPES.get(c) == "TIMESTAMP" else v
               for c, v in row.items()}
        job, _ = self._query(f"""
            MERGE `{self._table}` T
            USING (SELECT {", ".join(f"@{c} AS {c}" for c in row)}) S
            ON T.event_id = S.event_id
            WHEN MATCHED AND S.attempt > T.attempt THEN
              UPDATE SET status = 'TRIGGERED', attempt = S.attempt, execution_id = S.execution_id,
                error_message = NULL, started_at = NULL, completed_at = NULL,
                duration_seconds = NULL, max_attempts = S.max_attempts,
                attempt_triggered_at = S.attempt_triggered_at, previous_error = S.previous_error,
                updated_at = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN
              INSERT ({", ".join(row)}, status, updated_at)
              VALUES ({", ".join(f"S.{c}" for c in row)}, 'TRIGGERED', CURRENT_TIMESTAMP())""",
            row)
        return bool(job.num_dml_affected_rows)

    def update_status(self, msg) -> bool:
        """Update the row with this event_id. Returns False for a late or repeated message."""
        values = msg.model_dump(include={
            "event_id", "attempt", "status", "execution_id", "error_message",
            "started_at", "completed_at"})
        # Status only moves forward: TRIGGERED -> RUNNING -> SUCCEEDED | FAILED.
        earlier = "('TRIGGERED')" if msg.status == "RUNNING" else "('TRIGGERED', 'RUNNING')"
        job, _ = self._query(f"""
            UPDATE `{self._table}`
            SET status = @status, execution_id = IFNULL(@execution_id, execution_id),
              error_message = @error_message,
              started_at = IFNULL(@started_at, started_at), completed_at = @completed_at,
              duration_seconds =
                TIMESTAMP_DIFF(@completed_at, IFNULL(@started_at, started_at), SECOND),
              updated_at = CURRENT_TIMESTAMP()
            WHERE event_id = @event_id AND attempt = @attempt AND status IN {earlier}""", values)
        if job.num_dml_affected_rows:
            return True
        _, rows = self._query(
            f"SELECT 1 FROM `{self._table}` WHERE event_id = @event_id AND attempt >= @attempt",
            {"event_id": msg.event_id, "attempt": msg.attempt})
        if not rows.total_rows:
            raise RowNotReady(f"no row yet for event {msg.event_id} attempt {msg.attempt}")
        return False
