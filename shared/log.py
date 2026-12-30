"""Structured logs: one JSON object per line, in the format Cloud Logging understands.

Every line has a readable `message` and a stable `event` name to filter on. Fields bound with
log_context() (run_id, stage, attempt, message_id, ...) are added to every line logged inside
it, so one filter shows a whole run across the orchestrator and all jobs:

    jsonPayload.run_id="<run_id>"
"""

import json
import os
import traceback
from contextlib import contextmanager
from contextvars import ContextVar

_context: ContextVar[dict] = ContextVar("log_context", default={})  # noqa: B039 (never mutated)


@contextmanager
def log_context(**fields):
    """Add fields to every log line written inside the block. Inner blocks override outer ones."""
    token = _context.set({**_context.get(), **fields})
    try:
        yield
    finally:
        _context.reset(token)


def bind(**fields) -> None:
    """Add fields to the rest of the current log_context() block."""
    _context.set({**_context.get(), **fields})


def log(severity: str, event: str, message: str, *, exc: BaseException | None = None,
        **fields) -> None:
    entry = {
        "severity": severity,
        "message": message,
        "event": event,
        "component": os.environ.get("K_SERVICE") or os.environ.get("CLOUD_RUN_JOB") or "local",
        **_context.get(),
        **fields,
    }
    if exc is not None:
        entry["error_type"] = type(exc).__name__
        entry["stack_trace"] = "".join(traceback.format_exception(exc))
    print(json.dumps({k: v for k, v in entry.items() if v is not None}, default=str), flush=True)
