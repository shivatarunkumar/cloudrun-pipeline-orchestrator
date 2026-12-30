"""The two messages jobs send, and the run identifier.

The jobs have their own copy of the messages. Change both sides together.
"""

import hashlib
from datetime import UTC, datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, Field

FINISHED = {"SUCCEEDED", "FAILED"}


def utcnow() -> datetime:
    return datetime.now(UTC)


def make_run_id(bucket: str, object_name: str, generation: str) -> str:
    key = f"{bucket}/{object_name}#{generation}"
    return hashlib.sha256(key.encode()).hexdigest()[:20]


class JobStatus(BaseModel):
    """Topic job-status: updates one row of the tracking table. Never starts anything."""

    event_id: str  # the row to update; created by the orchestrator when it triggers the job
    run_id: str
    stage: str
    attempt: int = Field(ge=1)
    status: Literal["RUNNING", "SUCCEEDED", "FAILED"]
    execution_id: str | None = None
    error_message: str | None = None
    started_at: AwareDatetime | None = None
    completed_at: AwareDatetime | None = None


class StageCompleted(BaseModel):
    """Topic pipeline-events: tells the orchestrator a stage ended, so it can trigger what is next.

    The same topic carries GCS file notifications, which have no `type`.
    """

    type: Literal["STAGE_COMPLETED"] = "STAGE_COMPLETED"
    run_id: str
    pipeline_id: str
    stage: str
    attempt: int = Field(ge=1)
    outcome: Literal["SUCCEEDED", "FAILED"]
    retryable: bool = False
    error_message: str | None = None
    execution_id: str | None = None
