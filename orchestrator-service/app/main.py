"""HTTP layer. 2xx acknowledges a Pub/Sub message, 4xx/5xx makes Pub/Sub redeliver it.

Pub/Sub retries every non-2xx response. Malformed messages keep failing until
max_delivery_attempts, then go to the dead-letter topic.
"""

import base64
import os
import time
from contextlib import contextmanager
from functools import lru_cache

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, ValidationError

from app.config import load_config
from app.gcp import RowNotReady
from app.log import bind, log, log_context
from app.messages import JobStatus, StageCompleted, make_run_id
from app.orchestrator import InvalidMessage, Orchestrator

app = FastAPI(title="pipeline-orchestrator")


class PubSubMessage(BaseModel):
    data: str = ""
    attributes: dict[str, str] = {}
    message_id: str | None = Field(None, alias="messageId")
    publish_time: str | None = Field(None, alias="publishTime")


class Envelope(BaseModel):
    message: PubSubMessage
    subscription: str | None = None
    delivery_attempt: int | None = Field(None, alias="deliveryAttempt")


def trace_context(x_cloud_trace_context: str | None = Header(None)) -> dict:
    """Links our lines to Cloud Run's own request log entry."""
    if not x_cloud_trace_context:
        return {}
    trace = x_cloud_trace_context.split("/")[0]
    return {"logging.googleapis.com/trace":
            f"projects/{os.environ.get('PROJECT_ID')}/traces/{trace}"}


@contextmanager
def handling(what: str, trace: dict, envelope: Envelope | None = None):
    """Log how a request ended, and turn unexpected errors into a 500 so Pub/Sub retries.

    The handler puts its result in the yielded dict.
    """
    fields = dict(trace)
    if envelope:
        fields.update(
            message_id=envelope.message.message_id,
            delivery_attempt=envelope.delivery_attempt,
            subscription=(envelope.subscription or "").rsplit("/", 1)[-1] or None)
    started, outcome = time.monotonic(), {}

    def elapsed() -> int:
        return round((time.monotonic() - started) * 1000)

    with log_context(**fields):
        try:
            yield outcome
        except InvalidMessage as exc:
            log("ERROR", "message_rejected",
                f"Rejected {what}, will end in the dead-letter topic: {exc}",
                error_message=str(exc), duration_ms=elapsed(),
                data=envelope.message.data[:1000] if envelope else None,
                attributes=envelope.message.attributes if envelope else None)
            raise
        except RowNotReady as exc:
            log("WARNING", "row_not_ready", f"Postponed {what}, Pub/Sub will resend it: {exc}",
                duration_ms=elapsed())
            raise HTTPException(503, "tracking row not there yet") from exc
        except Exception as exc:
            log("ERROR", "request_failed", f"Failed {what}, returning 500 so it is retried: {exc}",
                error_message=str(exc), duration_ms=elapsed(), exc=exc)
            raise HTTPException(500, "temporary error") from exc
        log("INFO", "request_handled", f"Finished {what}: {outcome.get('result')}",
            duration_ms=elapsed(), **outcome)


@lru_cache
def get_orchestrator() -> Orchestrator:
    from google.cloud import storage

    from app.gcp import BigQueryJobRuns, CloudRunJobs
    from app.state import GcsStateStore

    project = os.environ["PROJECT_ID"]
    return Orchestrator(
        config=load_config(),
        store=GcsStateStore(storage.Client().bucket(os.environ["STATE_BUCKET"])),
        jobs=CloudRunJobs(project, os.environ["REGION"]),
        job_runs=BigQueryJobRuns(f"{project}.{os.environ['JOB_RUNS_TABLE']}",
                                 os.environ["REGION"]),
    )


@app.exception_handler(InvalidMessage)
def invalid_message(_, exc: InvalidMessage):
    return JSONResponse({"detail": str(exc)}, status_code=400)


def decode(envelope: Envelope, model: type[BaseModel]):
    try:
        return model.model_validate_json(base64.b64decode(envelope.message.data))
    except (ValidationError, ValueError) as exc:
        raise InvalidMessage(f"not a {model.__name__} message: {exc}") from exc


@app.post("/event-processor")
def event_processor(envelope: Envelope, trace: dict = Depends(trace_context),
                    orch: Orchestrator = Depends(get_orchestrator)):
    """Triggers jobs. A file notification starts the first one; STAGE_COMPLETED decides the next."""
    with handling("pipeline event", trace, envelope) as outcome:
        attrs = envelope.message.attributes
        if "eventType" in attrs:  # set by GCS on every notification
            outcome["result"] = file_arrived(attrs, envelope, orch)
        else:
            msg = decode(envelope, StageCompleted)
            bind(run_id=msg.run_id, pipeline_id=msg.pipeline_id, stage=msg.stage,
                 attempt=msg.attempt, execution_id=msg.execution_id)
            log("INFO", "message_received",
                f"Received {msg.type} ({msg.outcome}) for {msg.stage} attempt {msg.attempt}",
                outcome=msg.outcome, retryable=msg.retryable, error_message=msg.error_message,
                publish_time=envelope.message.publish_time)
            outcome["result"] = orch.stage_completed(msg)
    return outcome


def file_arrived(attrs: dict[str, str], envelope: Envelope, orch: Orchestrator) -> str:
    try:
        event, bucket = attrs["eventType"], attrs["bucketId"]
        name, generation = attrs["objectId"], attrs["objectGeneration"]
    except KeyError as exc:
        raise InvalidMessage(f"missing attribute {exc}") from exc
    bind(run_id=make_run_id(bucket, name, generation), source_file=f"gs://{bucket}/{name}")
    log("INFO", "message_received", f"Received {event} for gs://{bucket}/{name}",
        generation=generation, publish_time=envelope.message.publish_time)
    if event != "OBJECT_FINALIZE":
        return "ignored"
    return orch.file_arrived(bucket, name, generation)


@app.post("/job-status")
def job_status(envelope: Envelope, trace: dict = Depends(trace_context),
               orch: Orchestrator = Depends(get_orchestrator)):
    """Updates one row in BigQuery, found by event_id. Never triggers a job."""
    with handling("job-status message", trace, envelope) as outcome:
        msg = decode(envelope, JobStatus)
        bind(run_id=msg.run_id, event_id=msg.event_id, stage=msg.stage, attempt=msg.attempt,
             execution_id=msg.execution_id)
        log("INFO", "message_received",
            f"Received {msg.status} for {msg.stage} attempt {msg.attempt}",
            status=msg.status, error_message=msg.error_message,
            publish_time=envelope.message.publish_time)
        outcome["result"] = orch.update_status(msg)
    return outcome


@app.post("/reconcile")
def reconcile(trace: dict = Depends(trace_context),
              orch: Orchestrator = Depends(get_orchestrator)):
    with handling("reconcile", trace) as outcome:
        counts = orch.reconcile()
        outcome.update(counts, result=f"{counts['checked']} unfinished stages checked, "
                                      f"{counts['errors']} errors")
    return outcome


@app.get("/runs/{run_id}")
def get_run(run_id: str, orch: Orchestrator = Depends(get_orchestrator)):
    run = orch.get_run(run_id)
    if run is None:
        raise HTTPException(404, "run not found")
    return run


@app.get("/health")
def health():
    return {"status": "ok"}
