"""Decides what to start next. Every method is safe to repeat for the same input.

State files:
  runs/{run_id}/run.json                 run context and overall status
  runs/{run_id}/{stage}.json             CLAIMED -> TRIGGERED -> SUCCEEDED | FAILED
  active/{run_id}/{stage}/{attempt}      marker for unfinished work, scanned by reconcile()
"""

import time
import uuid
from datetime import datetime, timedelta

from app.config import ConfigError, PipelineConfig, Stage
from app.log import log, log_context
from app.messages import FINISHED, JobStatus, StageCompleted, make_run_id, utcnow
from app.state import Conflict, update

LEASE = timedelta(minutes=5)
# Wait this long after an execution ends, so its own message is normally handled first.
RECONCILE_GRACE = timedelta(minutes=2)
ORPHAN_MARKER_AGE = timedelta(hours=1)


class InvalidMessage(Exception):
    """The message can never be handled. It belongs in the dead-letter topic."""


def run_path(run_id: str) -> str:
    return f"runs/{run_id}/run.json"


def stage_path(run_id: str, stage: str) -> str:
    return f"runs/{run_id}/{stage}.json"


def marker_path(run_id: str, stage: str, attempt: int) -> str:
    return f"active/{run_id}/{stage}/{attempt}"


class Orchestrator:
    def __init__(self, config: PipelineConfig, store, jobs, job_runs, now=utcnow):
        self.config = config
        self.store = store
        self.jobs = jobs
        self.job_runs = job_runs
        self.now = now

    # ---- entry points ----

    def file_arrived(self, bucket: str, name: str, generation: str) -> str:
        pipeline = self.config.match(bucket, name)
        if pipeline is None:
            log("WARNING", "file_unmatched",
                f"No pipeline matches gs://{bucket}/{name}: nothing started")
            return "unmatched"

        run_id = make_run_id(bucket, name, generation)
        new = {
            "run_id": run_id,
            "pipeline_id": pipeline.pipeline_id,
            "source_file": f"gs://{bucket}/{name}",
            "source_generation": generation,
            "status": "RECEIVED",
            "received_at": self.now().isoformat(),
        }
        with log_context(run_id=run_id, pipeline_id=pipeline.pipeline_id,
                         source_file=new["source_file"]):
            run = update(self.store, run_path(run_id), lambda old: None if old else new)
            if run is new:
                log("INFO", "run_created",
                    f"Created run {run_id} for {name}, pipeline {pipeline.pipeline_id}")
            else:
                log("INFO", "run_exists",
                    f"Run {run_id} already exists ({run['status']}): repeated notification")
            self._start(run, pipeline.stages[0], attempt=1)
        return "handled"

    def stage_completed(self, msg: StageCompleted) -> str:
        """A job ended: trigger the next stage, retry this one, or close the run."""
        run, _ = self.store.read(run_path(msg.run_id))
        if run is None:
            raise InvalidMessage(f"unknown run {msg.run_id}")
        if run["pipeline_id"] != msg.pipeline_id:
            raise InvalidMessage(f"run {msg.run_id} belongs to {run['pipeline_id']}")
        try:
            self.config.get(msg.pipeline_id).stage(msg.stage)
        except ConfigError as exc:
            raise InvalidMessage(str(exc)) from exc

        before = {}

        def apply(state: dict | None) -> dict | None:
            before.clear()
            before.update(state or {})
            if state is None or msg.attempt > state["attempt"]:
                raise InvalidMessage(f"{msg.stage} attempt {msg.attempt} was never started")
            if msg.attempt < state["attempt"] or state["status"] in FINISHED:
                return None  # stale or duplicate
            return {**state, "status": msg.outcome, "retryable": msg.retryable,
                    "error_message": msg.error_message,
                    "execution_id": state["execution_id"] or msg.execution_id}

        state = update(self.store, stage_path(msg.run_id, msg.stage), apply)
        label = f"{msg.stage} attempt {msg.attempt}"
        if msg.attempt < state["attempt"]:
            log("INFO", "message_ignored",
                f"Ignored {msg.outcome} for {label}: attempt {state['attempt']} is current")
            return "stale"
        if before["status"] in FINISHED:
            log("INFO", "message_repeated", f"{label} was already {before['status']}")
        # Also runs for duplicates: if we crashed after saving the outcome but before starting
        # the next stage, the redelivered message finishes the handoff.
        self._advance(run, msg.stage, state)
        return "handled"

    def update_status(self, msg: JobStatus) -> str:
        """Update the job's tracking row and nothing else."""
        label = f"{msg.stage} attempt {msg.attempt}"
        if self.job_runs.update_status(msg):
            log("ERROR" if msg.status == "FAILED" else "INFO", "status_updated",
                f"Updated {label} to {msg.status} in BigQuery"
                + (f": {msg.error_message}" if msg.error_message else ""),
                status=msg.status, error_message=msg.error_message)
            return "updated"
        log("INFO", "status_ignored",
            f"Ignored {msg.status} for {label}: BigQuery already has a later status")
        return "ignored"

    def reconcile(self) -> dict[str, int]:
        """Find work whose messages were lost. One bad run must not block the others."""
        counts = {"checked": 0, "errors": 0}
        for path in self.store.list("active/"):
            counts["checked"] += 1
            try:
                self._reconcile_marker(path)
            except Exception as exc:
                counts["errors"] += 1
                log("ERROR", "reconcile_failed", f"Could not reconcile {path}: {exc}",
                    marker=path, exc=exc)
        return counts

    def get_run(self, run_id: str) -> dict | None:
        run, _ = self.store.read(run_path(run_id))
        if run is None:
            return None
        stages = {s.name: self.store.read(stage_path(run_id, s.name))[0]
                  for s in self.config.get(run["pipeline_id"]).stages}
        return {**run, "stages": stages}

    # ---- internals ----

    def _start(self, run: dict, stage: Stage, attempt: int) -> None:
        # Rebind: a message about one stage can start the next one.
        with log_context(stage=stage.name, attempt=attempt, job=stage.job, execution_id=None):
            self._claim_and_start(run, stage, attempt)

    def _claim_and_start(self, run: dict, stage: Stage, attempt: int) -> None:
        run_id = run["run_id"]
        path = stage_path(run_id, stage.name)
        label = f"{stage.name} attempt {attempt}"

        def skip(reason: str) -> None:
            log("INFO", "start_skipped", f"Did not start {label}: {reason}")

        state, generation = self.store.read(path)
        if state is not None:
            if state["attempt"] > attempt:
                skip(f"attempt {state['attempt']} is current")
                return
            if state["attempt"] == attempt:
                if state["status"] != "CLAIMED":
                    skip(f"already {state['status']} as {state['execution_id']}")
                    self._save_triggered(run, stage, state)
                    return
                if datetime.fromisoformat(state["lease_expires_at"]) > self.now():
                    # If the holder died, reconcile() takes over once the lease expires.
                    skip(f"claimed by another request until {state['lease_expires_at']}")
                    return
                log("WARNING", "claim_expired", f"Taking over the expired claim on {label}")

        now, old = self.now().isoformat(), state or {}
        retry = bool(old) and old["attempt"] < attempt
        claim = {"status": "CLAIMED", "attempt": attempt, "execution_id": None,
                 "lease_expires_at": (self.now() + LEASE).isoformat(),
                 # A retry keeps the job's row and its first trigger time.
                 "event_id": old.get("event_id") or str(uuid.uuid4()),
                 "triggered_at": old.get("triggered_at") or now,
                 "attempt_triggered_at": now,
                 "previous_error": old.get("error_message" if retry else "previous_error")}
        self.store.put(marker_path(run_id, stage.name, attempt),
                       {"created_at": self.now().isoformat()})
        try:
            self.store.write(path, claim, generation)
        except Conflict:
            skip("another request claimed it first")
            return

        started = time.monotonic()
        try:
            execution_id = self.jobs.start(stage.job, {
                "EVENT_ID": claim["event_id"],
                "RUN_ID": run_id,
                "PIPELINE_ID": run["pipeline_id"],
                "STAGE": stage.name,
                "ATTEMPT": str(attempt),
                "SOURCE_FILE": run["source_file"],
                "SOURCE_GENERATION": run["source_generation"],
            })
        except Exception as exc:
            log("ERROR", "job_trigger_failed",
                f"Could not start {stage.job} for {label}; released the claim: {exc}")
            self._release(path, claim)
            raise
        log("INFO", "job_triggered", f"Triggered {stage.job} for {label}: {execution_id}",
            execution_id=execution_id, target_table=stage.target_table,
            duration_ms=round((time.monotonic() - started) * 1000))

        def triggered(state: dict | None) -> dict | None:
            if state is None or state["attempt"] != attempt:
                return None
            # The job may already have finished: keep that status.
            if state["status"] == "CLAIMED":
                state["status"] = "TRIGGERED"
            state["execution_id"] = state["execution_id"] or execution_id
            return state

        state = update(self.store, path, triggered)
        if state and state["attempt"] == attempt:
            self._save_triggered(run, stage, state)

    def _release(self, path: str, claim: dict) -> None:
        def expire(state: dict | None) -> dict | None:
            if state != claim:
                return None
            return {**state, "lease_expires_at": self.now().isoformat()}

        update(self.store, path, expire)

    def _advance(self, run: dict, stage_name: str, state: dict) -> None:
        """Act on a finished stage: start the next one, retry, or close the run."""
        pipeline = self.config.get(run["pipeline_id"])
        attempt = state["attempt"]
        if state["status"] == "SUCCEEDED":
            following = pipeline.next_stage(stage_name)
            if following:
                log("INFO", "next_stage", f"{stage_name} succeeded: next stage is {following.name}")
                self._start(run, following, attempt=1)
            else:
                self._finish(run, "COMPLETED")
        elif state.get("retryable") and attempt < pipeline.max_attempts:
            log("WARNING", "stage_retry",
                f"Retrying {stage_name}: attempt {attempt} of {pipeline.max_attempts} failed")
            self._start(run, pipeline.stage(stage_name), attempt=attempt + 1)
        else:
            self._finish(run, "FAILED",
                         f"{stage_name} attempt {attempt}: {state.get('error_message')}")
        self.store.delete(marker_path(run["run_id"], stage_name, attempt))

    def _finish(self, run: dict, status: str, error: str | None = None) -> None:
        closed_now = False

        def close(current: dict) -> dict | None:
            nonlocal closed_now
            closed_now = current["status"] not in ("COMPLETED", "FAILED")
            if current["status"] in ("COMPLETED", "FAILED"):
                return None
            return {**current, "status": status, "error_message": error,
                    "finished_at": self.now().isoformat()}

        run = update(self.store, run_path(run["run_id"]), close)
        if closed_now:
            seconds = (self.now() - datetime.fromisoformat(run["received_at"])).total_seconds()
            log("ERROR" if status == "FAILED" else "INFO", f"run_{status.lower()}",
                f"Run {status} after {seconds:.0f}s" + (f": {error}" if error else ""),
                error_message=error, duration_ms=round(seconds * 1000))

    def _reconcile_marker(self, path: str) -> None:
        _, run_id, stage_name, attempt_text = path.split("/")
        with log_context(run_id=run_id, stage=stage_name, attempt=int(attempt_text)):
            self._reconcile_stage(path, run_id, stage_name, int(attempt_text))

    def _reconcile_stage(self, path: str, run_id: str, stage_name: str, attempt: int) -> None:
        run, _ = self.store.read(run_path(run_id))
        state, _ = self.store.read(stage_path(run_id, stage_name))

        if run is None or state is None or state["attempt"] < attempt:
            # Marker written but never claimed. The triggering message is still being retried.
            marker, _ = self.store.read(path)
            if marker and self._older_than(marker["created_at"], ORPHAN_MARKER_AGE):
                self.store.delete(path)
            return
        if state["attempt"] > attempt:
            self.store.delete(path)
            return
        if state["status"] in FINISHED:
            log("WARNING", "handoff_recovered",
                f"{stage_name} is {state['status']} but its follow-up was not completed")
            self._advance(run, stage_name, state)
            return

        stage = self.config.get(run["pipeline_id"]).stage(stage_name)
        if state["status"] == "CLAIMED":
            self._start(run, stage, attempt)  # does nothing while the lease is live
            return

        execution = self.jobs.get(stage.job, state["execution_id"])
        if execution.state == "RUNNING":
            return
        if execution.finished_at and self.now() - execution.finished_at < RECONCILE_GRACE:
            return
        failed = execution.state == "FAILED"
        log("WARNING", "lost_job_found",
            f"Execution {state['execution_id']} ended as {execution.state}, but no "
            "completion message was handled", execution_id=state["execution_id"])
        error = "execution ended without a completion message" if failed else None
        self._save_triggered(run, stage, state)  # in case the row was never inserted
        # Send what the job should have sent: its status, then its completion.
        self.update_status(JobStatus(
            event_id=state["event_id"], run_id=run_id, stage=stage_name, attempt=attempt,
            status=execution.state, execution_id=state["execution_id"], error_message=error,
            completed_at=execution.finished_at or self.now()))
        self.stage_completed(StageCompleted(
            run_id=run_id, pipeline_id=run["pipeline_id"], stage=stage_name, attempt=attempt,
            outcome=execution.state, retryable=failed, error_message=error,
            execution_id=state["execution_id"]))

    def _older_than(self, timestamp: str, age: timedelta) -> bool:
        return self.now() - datetime.fromisoformat(timestamp) > age

    def _save_triggered(self, run: dict, stage: Stage, state: dict) -> None:
        """Insert the job's tracking row. Harmless to repeat."""
        label, event_id = f"{stage.name} attempt {state['attempt']}", state["event_id"]
        try:
            changed = self.job_runs.triggered({
                "event_id": event_id,
                "run_id": run["run_id"],
                "pipeline_id": run["pipeline_id"],
                "stage": stage.name,
                "job_name": stage.job,
                "attempt": state["attempt"],
                "target": stage.target_table,
                "execution_id": state["execution_id"],
                "triggered_at": state["triggered_at"],
                "max_attempts": self.config.get(run["pipeline_id"]).max_attempts,
                "attempt_triggered_at": state.get("attempt_triggered_at") or state["triggered_at"],
                "previous_error": state.get("previous_error"),
                "source_generation": run["source_generation"],
                "source": self.config.get(run["pipeline_id"]).source_of(
                    stage.name, run["source_file"]),
            })
        except Exception as exc:
            log("ERROR", "tracking_failed",
                f"Could not save TRIGGERED for {label} to BigQuery: {exc}", event_id=event_id)
            raise
        if changed:
            log("INFO", "tracking_saved", f"Saved TRIGGERED for {label} to BigQuery",
                event_id=event_id)
