"""Common wrapper for the three jobs: read context, do the work, publish the outcome."""

import os
import re
import time
from collections.abc import Callable
from dataclasses import dataclass

from google.api_core import exceptions as gexc

from shared.config import Pipeline, load_config
from shared.log import log, log_context
from shared.messages import JobStatus, StageCompleted, utcnow

Publish = Callable[[str, JobStatus | StageCompleted], str | None]


class JobError(Exception):
    """A failure whose cause we understand. Not retried unless retryable=True."""

    def __init__(self, message: str, retryable: bool = False):
        super().__init__(message)
        self.retryable = retryable


@dataclass(frozen=True)
class JobContext:
    event_id: str
    run_id: str
    pipeline_id: str
    stage: str
    attempt: int
    source_file: str
    source_generation: str
    execution_id: str | None
    pipeline: Pipeline

    @classmethod
    def from_env(cls) -> "JobContext":
        env = os.environ
        return cls(
            event_id=env["EVENT_ID"],
            run_id=env["RUN_ID"],
            pipeline_id=env["PIPELINE_ID"],
            stage=env["STAGE"],
            attempt=int(env["ATTEMPT"]),
            source_file=env["SOURCE_FILE"],
            source_generation=env["SOURCE_GENERATION"],
            execution_id=env.get("CLOUD_RUN_EXECUTION"),
            pipeline=load_config().get(env["PIPELINE_ID"]),
        )

    def table(self, name: str) -> str:
        return f"{os.environ['PROJECT_ID']}.{name}"

    @property
    def target_table(self) -> str:
        return self.table(self.pipeline.stage(self.stage).target_table)

    @property
    def source_table(self) -> str:
        return self.table(self.pipeline.previous_stage(self.stage).target_table)


def is_retryable(exc: Exception) -> bool:
    if isinstance(exc, JobError):
        return exc.retryable
    if isinstance(exc, (gexc.ServerError, gexc.TooManyRequests, gexc.RetryError,
                        ConnectionError, TimeoutError)):
        return True
    # BigQuery reports rate limits as 403, and clashing transactions as 400.
    text = str(exc).lower()
    return isinstance(exc, gexc.GoogleAPICallError) and any(
        s in text for s in ("ratelimitexceeded", "concurrent update", "transaction is aborted")
    )


def inject_fault(ctx: JobContext) -> None:
    """Test hook: a file named fault-<stage>-<kind>... makes that stage fail on purpose.

    Off unless FAULT_INJECTION=true (Terraform variable enable_fault_injection).
    """
    if os.environ.get("FAULT_INJECTION") != "true":
        return
    found = re.search(r"/fault-([a-z]+)-(flaky|retryable|crash)[^/]*$", ctx.source_file)
    if not found or found[1] != ctx.stage:
        return
    if found[2] == "crash":
        log("WARNING", "fault_injected", "Injected crash: exiting without a status message")
        os._exit(137)
    if found[2] == "retryable" or ctx.attempt == 1:
        raise JobError(f"injected {found[2]} fault", retryable=True)


def pubsub_publisher() -> Publish:
    from google.cloud import pubsub_v1

    client = pubsub_v1.PublisherClient()

    def publish(topic: str, message: JobStatus | StageCompleted) -> str:
        path = client.topic_path(os.environ["PROJECT_ID"], topic)
        return client.publish(path, message.model_dump_json().encode()).result(timeout=60)

    return publish


def run_job(work: Callable[[JobContext], int], publish: Publish | None = None) -> int:
    """Run one stage and return the process exit code. `work` returns rows written."""
    ctx = JobContext.from_env()
    with log_context(run_id=ctx.run_id, event_id=ctx.event_id, pipeline_id=ctx.pipeline_id,
                     stage=ctx.stage, attempt=ctx.attempt, execution_id=ctx.execution_id,
                     source_file=ctx.source_file):
        return _run(ctx, work, publish or pubsub_publisher())


def _run(ctx: JobContext, work: Callable[[JobContext], int], publish: Publish) -> int:
    name = f"{ctx.stage} attempt {ctx.attempt}"
    started_at, clock = utcnow(), time.monotonic()

    def elapsed() -> int:
        return round((time.monotonic() - clock) * 1000)

    def send(topic: str, what: str, message: JobStatus | StageCompleted) -> None:
        try:
            message_id = publish(topic, message)
        except Exception as exc:
            log("ERROR", "publish_failed", f"Could not publish {what} to {topic}: {exc}",
                topic=topic, exc=exc)
            raise
        log("INFO", "message_published", f"Published {what} to {topic}",
            topic=topic, message_id=message_id)

    def update_status(status: str, **extra) -> None:
        send(os.environ.get("JOB_STATUS_TOPIC", "job-status"), f"{status} for {name}", JobStatus(
            event_id=ctx.event_id, run_id=ctx.run_id, stage=ctx.stage, attempt=ctx.attempt,
            status=status, execution_id=ctx.execution_id, started_at=started_at, **extra))

    def finish(outcome: str, error: str | None = None, retryable: bool = False) -> None:
        # Status first: once the orchestrator hears the stage is over, its status is on the way.
        update_status(outcome, error_message=error, completed_at=utcnow())
        send(os.environ.get("EVENTS_TOPIC", "pipeline-events"),
             f"STAGE_COMPLETED ({outcome}) for {name}", StageCompleted(
                 run_id=ctx.run_id, pipeline_id=ctx.pipeline_id, stage=ctx.stage,
                 attempt=ctx.attempt, outcome=outcome, retryable=retryable, error_message=error,
                 execution_id=ctx.execution_id))

    source = ctx.pipeline.source_of(ctx.stage, ctx.source_file)
    target = ctx.pipeline.stage(ctx.stage).target_table
    log("INFO", "job_started", f"Started {name}: {source} -> {target}",
        source=source, target_table=target)
    update_status("RUNNING")
    try:
        inject_fault(ctx)
        rows = work(ctx)
    except Exception as exc:
        retryable = is_retryable(exc)
        # A JobError explains itself. Anything else needs its stack trace.
        log("ERROR", "job_failed", f"Failed {name}: {exc}", retryable=retryable,
            error_message=str(exc), duration_ms=elapsed(),
            exc=None if isinstance(exc, JobError) else exc)
        finish("FAILED", error=str(exc)[:2000], retryable=retryable)
        return 1
    log("INFO", "job_succeeded", f"Finished {name}: {rows} rows in {ctx.target_table}",
        rows_written=rows, target_table=ctx.target_table, duration_ms=elapsed())
    # Outside the try: the data is committed, so a publish error here is not a failed load.
    # The process crashes instead, and /reconcile picks the stage up.
    finish("SUCCEEDED")
    return 0
