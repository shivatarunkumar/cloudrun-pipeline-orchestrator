"""Orchestrator behaviour against in-memory fakes. Test names follow context.md."""

import base64
import json
from datetime import timedelta
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app.config import ConfigError, load_config
from app.gcp import Execution, RowNotReady
from app.main import app, get_orchestrator
from app.messages import JobStatus, StageCompleted, make_run_id, utcnow
from app.orchestrator import InvalidMessage, Orchestrator
from app.state import Conflict

FILE = ("landing", "customer/a.csv", "1")
RUN = make_run_id(*FILE)


class MemoryStore:
    def __init__(self):
        self.files, self.generation = {}, 0

    def read(self, path):
        data, gen = self.files.get(path, (None, 0))
        return (dict(data) if data else None), gen

    def write(self, path, data, generation):
        if self.files.get(path, (None, 0))[1] != generation:
            raise Conflict(path)
        self.put(path, data)

    def put(self, path, data):
        self.generation += 1
        self.files[path] = (dict(data), self.generation)

    def delete(self, path):
        self.files.pop(path, None)

    def list(self, prefix):
        return [p for p in self.files if p.startswith(prefix)]


class FakeJobs:
    def __init__(self):
        self.started, self.fail, self.executions = [], False, {}

    def start(self, job, env):
        if self.fail:
            raise RuntimeError("Jobs API down")
        self.started.append((env["STAGE"], int(env["ATTEMPT"])))
        return f"{job}-{len(self.started)}"

    def get(self, job, execution_id):
        return self.executions.get(execution_id, Execution("RUNNING"))


class FakeJobRuns:
    """Same rules as BigQueryJobRuns, keyed by event_id."""

    def __init__(self):
        self.rows, self.fail = {}, False

    def triggered(self, row):
        if self.fail:
            raise RuntimeError("BigQuery down")
        old = self.rows.get(row["event_id"])
        if old and row["attempt"] <= old["attempt"]:
            return False
        first = old["triggered_at"] if old else row["triggered_at"]
        self.rows[row["event_id"]] = {
            **row, "status": "TRIGGERED", "triggered_at": first,
            "error_message": None, "started_at": None, "completed_at": None}
        return True

    def update_status(self, msg):
        if self.fail:
            raise RuntimeError("BigQuery down")
        row = self.rows.get(msg.event_id)
        if row is None or msg.attempt > row["attempt"]:
            raise RowNotReady(msg.event_id)
        earlier = ("TRIGGERED",) if msg.status == "RUNNING" else ("TRIGGERED", "RUNNING")
        if msg.attempt < row["attempt"] or row["status"] not in earlier:
            return False
        row.update(msg.model_dump(include={"status", "error_message",
                                           "started_at", "completed_at"}))
        return True

    def row(self, stage):
        return next(r for r in self.rows.values() if r["stage"] == stage)

    def summary(self):
        return [(r["stage"], r["status"], r["attempt"]) for r in self.rows.values()]


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("LANDING_BUCKET", "landing")
    clock = SimpleNamespace(now=utcnow())
    e = SimpleNamespace(clock=clock, store=MemoryStore(), jobs=FakeJobs(), job_runs=FakeJobRuns())
    e.orch = Orchestrator(load_config(), e.store, e.jobs, e.job_runs, now=lambda: clock.now)
    return e


def send_status(env, stage, status, attempt=1, error_message=None):
    return env.orch.update_status(JobStatus(
        event_id=env.job_runs.row(stage)["event_id"], run_id=RUN, stage=stage, attempt=attempt,
        status=status, error_message=error_message,
        started_at=utcnow(), completed_at=None if status == "RUNNING" else utcnow()))


def send_completed(env, stage, outcome, attempt=1, retryable=False, error_message=None):
    return env.orch.stage_completed(StageCompleted(
        run_id=RUN, pipeline_id="customer_accounts", stage=stage, attempt=attempt,
        outcome=outcome, retryable=retryable, error_message=error_message))


def report(env, stage, status, attempt=1, retryable=False, error_message=None):
    """What a real job sends: its status, then STAGE_COMPLETED if it ended."""
    send_status(env, stage, status, attempt, error_message)
    if status != "RUNNING":
        return send_completed(env, stage, status, attempt, retryable, error_message)


def stage(env, name):
    return env.orch.get_run(RUN)["stages"][name]


def test_full_chain_completes(env):
    env.orch.file_arrived(*FILE)
    for name in ("raw", "staging", "curation"):
        report(env, name, "RUNNING")
        report(env, name, "SUCCEEDED")
    assert env.jobs.started == [("raw", 1), ("staging", 1), ("curation", 1)]
    assert env.orch.get_run(RUN)["status"] == "COMPLETED"
    assert env.store.list("active/") == []
    assert env.job_runs.summary() == [
        ("raw", "SUCCEEDED", 1), ("staging", "SUCCEEDED", 1), ("curation", "SUCCEEDED", 1)]
    assert [(r["source"], r["target"]) for r in env.job_runs.rows.values()] == [
        ("gs://landing/customer/a.csv", "pipeline_raw.customer_accounts"),
        ("pipeline_raw.customer_accounts", "pipeline_staging.customer_accounts"),
        ("pipeline_staging.customer_accounts", "pipeline_curation.customer_accounts")]
    for row in env.job_runs.rows.values():
        assert row["triggered_at"] and row["started_at"] and row["completed_at"]


def test_same_file_notification_twice_starts_one_job(env):
    env.orch.file_arrived(*FILE)
    env.orch.file_arrived(*FILE)
    assert env.jobs.started == [("raw", 1)]


def test_reuploaded_file_is_a_new_run(env):
    env.orch.file_arrived(*FILE)
    env.orch.file_arrived(*FILE[:2], "2")
    assert env.jobs.started == [("raw", 1), ("raw", 1)]


def test_same_success_twice_starts_next_job_once(env):
    env.orch.file_arrived(*FILE)
    report(env, "raw", "SUCCEEDED")
    report(env, "raw", "SUCCEEDED")
    assert env.jobs.started == [("raw", 1), ("staging", 1)]


def test_status_messages_never_trigger_a_job(env):
    env.orch.file_arrived(*FILE)
    for status in ("RUNNING", "SUCCEEDED"):
        send_status(env, "raw", status)
    assert env.jobs.started == [("raw", 1)]
    assert env.job_runs.summary() == [("raw", "SUCCEEDED", 1)]


def test_completion_messages_never_update_the_status(env):
    env.orch.file_arrived(*FILE)
    send_completed(env, "raw", "SUCCEEDED")
    assert env.jobs.started == [("raw", 1), ("staging", 1)]
    assert env.job_runs.summary() == [("raw", "TRIGGERED", 1), ("staging", "TRIGGERED", 1)]
    send_status(env, "raw", "SUCCEEDED")  # arrives late
    assert env.job_runs.row("raw")["status"] == "SUCCEEDED"


def test_bigquery_outage_does_not_stop_the_pipeline(env):
    env.orch.file_arrived(*FILE)
    env.job_runs.fail = True
    with pytest.raises(RuntimeError):
        send_status(env, "raw", "SUCCEEDED")
    with pytest.raises(RuntimeError):
        send_completed(env, "raw", "SUCCEEDED")
    assert env.jobs.started == [("raw", 1), ("staging", 1)]
    env.job_runs.fail = False  # Pub/Sub delivers both again
    report(env, "raw", "SUCCEEDED")
    assert env.jobs.started == [("raw", 1), ("staging", 1)]
    assert env.job_runs.summary() == [("raw", "SUCCEEDED", 1), ("staging", "TRIGGERED", 1)]


def test_status_before_its_row_is_postponed(env):
    env.orch.file_arrived(*FILE)
    event_id = env.job_runs.row("raw")["event_id"]
    rows, env.job_runs.rows = env.job_runs.rows, {}
    msg = JobStatus(event_id=event_id, run_id=RUN, stage="raw", attempt=1, status="RUNNING")
    with pytest.raises(RowNotReady):
        env.orch.update_status(msg)
    env.job_runs.rows = rows
    assert env.orch.update_status(msg) == "updated"


def test_status_does_not_go_backwards(env):
    env.orch.file_arrived(*FILE)
    report(env, "raw", "SUCCEEDED")
    assert send_status(env, "raw", "RUNNING") == "ignored"
    assert env.job_runs.row("raw")["status"] == "SUCCEEDED"


def test_jobs_api_failure_releases_claim(env):
    env.jobs.fail = True
    with pytest.raises(RuntimeError):
        env.orch.file_arrived(*FILE)
    env.jobs.fail = False
    env.orch.file_arrived(*FILE)
    assert env.jobs.started == [("raw", 1)]


def test_handoff_failure_is_finished_by_redelivery(env):
    env.orch.file_arrived(*FILE)
    env.jobs.fail = True
    with pytest.raises(RuntimeError):
        report(env, "raw", "SUCCEEDED")
    env.jobs.fail = False
    report(env, "raw", "SUCCEEDED")
    assert env.jobs.started == [("raw", 1), ("staging", 1)]


def test_tracking_failure_does_not_start_job_twice(env):
    env.orch.file_arrived(*FILE)
    env.job_runs.fail = True
    with pytest.raises(RuntimeError):
        env.orch.file_arrived(*FILE)
    env.job_runs.fail = False
    env.job_runs.rows.clear()
    env.orch.file_arrived(*FILE)
    assert env.jobs.started == [("raw", 1)]
    assert env.job_runs.summary() == [("raw", "TRIGGERED", 1)]


def test_crash_between_claim_and_start_is_reconciled(env):
    class Crash(BaseException):
        pass

    def die(*_):
        raise Crash

    original, env.jobs.start = env.jobs.start, die
    with pytest.raises(Crash):
        env.orch.file_arrived(*FILE)
    env.jobs.start = original
    env.orch.file_arrived(*FILE)  # lease still live: skipped
    assert env.jobs.started == []
    env.clock.now += timedelta(minutes=6)
    assert env.orch.reconcile() == {"checked": 1, "errors": 0}
    assert env.jobs.started == [("raw", 1)]


def test_silent_death_is_reconciled_then_exhausted(env):
    env.orch.file_arrived(*FILE)
    for attempt in (1, 2, 3):
        assert env.jobs.started[-1] == ("raw", attempt)
        env.jobs.executions[f"raw-job-{attempt}"] = Execution("FAILED", env.clock.now)
        env.orch.reconcile()  # within the grace period: nothing happens
        assert len(env.jobs.started) == attempt
        env.clock.now += timedelta(minutes=5)
        env.orch.reconcile()
    assert len(env.jobs.started) == 3
    assert env.orch.get_run(RUN)["status"] == "FAILED"
    assert env.store.list("active/") == []


def test_lost_success_message_is_reconciled(env):
    env.orch.file_arrived(*FILE)
    env.jobs.executions["raw-job-1"] = Execution("SUCCEEDED", env.clock.now)
    env.clock.now += timedelta(minutes=5)
    env.orch.reconcile()
    assert env.jobs.started == [("raw", 1), ("staging", 1)]


def test_retry_then_success(env):
    env.orch.file_arrived(*FILE)
    report(env, "raw", "FAILED", retryable=True)
    assert report(env, "raw", "FAILED", retryable=True) == "stale"
    report(env, "raw", "SUCCEEDED", attempt=2)
    assert env.jobs.started == [("raw", 1), ("raw", 2), ("staging", 1)]


def test_bad_data_fails_without_retry(env):
    env.orch.file_arrived(*FILE)
    report(env, "raw", "SUCCEEDED")
    report(env, "staging", "FAILED", retryable=False, error_message="invalid_email (1)")
    run = env.orch.get_run(RUN)
    assert env.jobs.started == [("raw", 1), ("staging", 1)]
    assert run["status"] == "FAILED" and "invalid_email" in run["error_message"]


def test_unmatched_file_and_unknown_run(env):
    assert env.orch.file_arrived("landing", "unmatched/notes.txt", "1") == "unmatched"
    assert env.jobs.started == []
    with pytest.raises(InvalidMessage):
        send_completed(env, "raw", "SUCCEEDED")


def test_ambiguous_config_is_an_error(env):
    config = env.orch.config
    config.pipelines[1].match.pattern = "*.csv"
    with pytest.raises(ConfigError):
        config.match("landing", "customer/a.csv")


def test_http_status_codes(env):
    app.dependency_overrides[get_orchestrator] = lambda: env.orch
    client = TestClient(app, raise_server_exceptions=False)
    arrival = {"message": {"attributes": {
        "eventType": "OBJECT_FINALIZE", "bucketId": "landing",
        "objectId": "customer/a.csv", "objectGeneration": "1"}}}
    bad = {"message": {"data": base64.b64encode(b"not json").decode()}}
    try:
        env.jobs.fail = True
        assert client.post("/event-processor", json=arrival).status_code == 500
        env.jobs.fail = False
        assert client.post("/event-processor", json=arrival).status_code == 200
        assert client.post("/job-status", json=bad).status_code == 400
        assert client.post("/event-processor", json={"message": {}}).status_code == 400
        assert client.get(f"/runs/{RUN}").json()["stages"]["raw"]["status"] == "TRIGGERED"
        assert client.get("/runs/nope").status_code == 404
    finally:
        app.dependency_overrides.clear()


def log_lines(capsys):
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def test_logs_trace_a_run(env, capsys):
    app.dependency_overrides[get_orchestrator] = lambda: env.orch
    client = TestClient(app, raise_server_exceptions=False)
    arrival = {"deliveryAttempt": 1, "subscription": "projects/p/subscriptions/events-push",
               "message": {"messageId": "m1", "attributes": {
                   "eventType": "OBJECT_FINALIZE", "bucketId": "landing",
                   "objectId": "customer/a.csv", "objectGeneration": "1"}}}
    try:
        client.post("/event-processor", json=arrival,
                    headers={"X-Cloud-Trace-Context": "abc/1;o=1"})
        lines = log_lines(capsys)
        assert [x["event"] for x in lines] == [
            "message_received", "run_created", "job_triggered", "tracking_saved",
            "request_handled"]
        assert all(x["run_id"] == RUN and x["message_id"] == "m1" for x in lines)
        assert all(x["logging.googleapis.com/trace"].endswith("/abc") for x in lines)
        assert lines[2]["execution_id"] == "raw-job-1"

        env.job_runs.fail = True
        client.post("/event-processor", json=arrival)
        lines = log_lines(capsys)
        assert [x["event"] for x in lines[-2:]] == ["tracking_failed", "request_failed"]
        assert lines[-1]["severity"] == "ERROR" and lines[-1]["run_id"] == RUN
        assert "BigQuery down" in lines[-1]["stack_trace"]
    finally:
        app.dependency_overrides.clear()


def test_retry_updates_the_same_row(env):
    env.orch.file_arrived(*FILE)
    first = dict(env.job_runs.row("raw"))
    env.clock.now += timedelta(minutes=1)
    report(env, "raw", "FAILED", retryable=True, error_message="503")
    retried = env.job_runs.row("raw")
    assert (retried["status"], retried["attempt"], retried["error_message"]) == (
        "TRIGGERED", 2, None)
    assert retried["event_id"] == first["event_id"]
    assert retried["triggered_at"] == first["triggered_at"]
    assert retried["attempt_triggered_at"] > first["attempt_triggered_at"]
    assert retried["previous_error"] == "503" and first["previous_error"] is None
    report(env, "raw", "SUCCEEDED", attempt=2)
    done = env.job_runs.row("raw")
    assert (done["status"], done["error_message"], done["previous_error"]) == (
        "SUCCEEDED", None, "503")
    assert [r["stage"] for r in env.job_runs.rows.values()] == ["raw", "staging"]


def test_lost_job_updates_its_row(env):
    env.orch.file_arrived(*FILE)
    env.job_runs.rows.clear()  # even if the row was never inserted
    env.jobs.executions["raw-job-1"] = Execution("SUCCEEDED", env.clock.now)
    env.clock.now += timedelta(minutes=5)
    assert env.orch.reconcile()["errors"] == 0
    assert env.job_runs.summary() == [("raw", "SUCCEEDED", 1), ("staging", "TRIGGERED", 1)]


def test_logs_name_the_stage_being_started(env, capsys):
    env.orch.file_arrived(*FILE)
    capsys.readouterr()
    report(env, "raw", "SUCCEEDED")
    lines = log_lines(capsys)
    triggered = next(x for x in lines if x["event"] == "job_triggered")
    assert (triggered["stage"], triggered["job"]) == ("staging", "staging-job")
    report(env, "raw", "SUCCEEDED")
    events = [x["event"] for x in log_lines(capsys)]
    assert "status_ignored" in events and "message_repeated" in events


def test_job_messages_work_over_http(env):
    app.dependency_overrides[get_orchestrator] = lambda: env.orch
    client = TestClient(app, raise_server_exceptions=False)

    def push(path, message):
        data = base64.b64encode(message.model_dump_json().encode()).decode()
        return client.post(path, json={"message": {"data": data}}).status_code

    try:
        env.orch.file_arrived(*FILE)
        status = JobStatus(event_id=env.job_runs.row("raw")["event_id"], run_id=RUN, stage="raw",
                           attempt=1, status="SUCCEEDED")
        done = StageCompleted(run_id=RUN, pipeline_id="customer_accounts", stage="raw", attempt=1,
                              outcome="SUCCEEDED")
        assert push("/event-processor", status) == 400  # wrong format for the endpoint
        assert push("/job-status", done) == 400
        assert push("/job-status", status) == 200
        assert env.jobs.started == [("raw", 1)]
        assert push("/event-processor", done) == 200
        assert env.jobs.started == [("raw", 1), ("staging", 1)]
        missing = status.model_copy(update={"event_id": "unknown"})
        assert push("/job-status", missing) == 503
    finally:
        app.dependency_overrides.clear()
