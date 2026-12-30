"""Job wrapper, raw file checks, and that config, SQL, schemas and mock files agree."""

import csv
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from app import messages as orchestrator_messages
from google.api_core import exceptions as gexc

from shared import messages
from shared.config import load_config
from shared.job import JobError, is_retryable, run_job
from shared.transform import transform

ROOT = Path(__file__).parent.parent
SCHEMAS = ROOT / "infra/bigquery/schemas"
spec = importlib.util.spec_from_file_location("raw_main", ROOT / "raw-job/main.py")
raw = importlib.util.module_from_spec(spec)
spec.loader.exec_module(raw)


@pytest.fixture
def job_env(monkeypatch):
    monkeypatch.chdir(ROOT / "orchestrator-service")  # where config/pipelines.yaml is

    def set_env(**extra):
        for k, v in {
            "LANDING_BUCKET": "landing", "PROJECT_ID": "p", "EVENT_ID": "e1", "RUN_ID": "r1",
            "PIPELINE_ID": "customer_accounts", "STAGE": "raw", "ATTEMPT": "1",
            "SOURCE_FILE": "gs://landing/customer/a.csv", "SOURCE_GENERATION": "7", **extra,
        }.items():
            monkeypatch.setenv(k, v)
    set_env()
    return set_env


def run(work):
    sent = []
    return run_job(work, lambda topic, message: sent.append((topic, message))), sent


def test_success_and_failure_messages(job_env):
    code, sent = run(lambda ctx: 5)
    assert code == 0
    assert [topic for topic, _ in sent] == ["job-status", "job-status", "pipeline-events"]
    running, status, completed = (message for _, message in sent)
    assert running.status == "RUNNING" and running.started_at and not running.completed_at
    assert (status.event_id, status.status) == ("e1", "SUCCEEDED")
    assert completed.type == "STAGE_COMPLETED" and completed.outcome == "SUCCEEDED"

    def bad(ctx):
        raise JobError("bad header")

    code, sent = run(bad)
    assert code == 1 and sent[1][1].error_message == "bad header"
    assert sent[2][1].outcome == "FAILED" and sent[2][1].retryable is False


def test_fault_injection(job_env):
    name = "gs://landing/customer/fault-raw-flaky.csv"
    job_env(SOURCE_FILE=name)
    assert run(lambda ctx: 1)[0] == 0  # off by default
    job_env(SOURCE_FILE=name, FAULT_INJECTION="true")
    code, sent = run(lambda ctx: 1)
    assert code == 1 and sent[2][1].retryable is True
    job_env(SOURCE_FILE=name, FAULT_INJECTION="true", ATTEMPT="2")
    assert run(lambda ctx: 1)[0] == 0


def test_retryable_errors():
    assert is_retryable(gexc.ServiceUnavailable("x"))
    assert is_retryable(gexc.BadRequest("Transaction is aborted due to concurrent update"))
    assert not is_retryable(gexc.BadRequest("syntax error"))
    assert not is_retryable(ValueError("x"))


def blob(content: bytes, generation=7):
    return SimpleNamespace(size=len(content), generation=generation,
                           download_as_bytes=lambda start, end: content[start:end + 1])


def test_header_check():
    raw.check_header(blob(b"\xef\xbb\xbfa,b\n1,2\n"), ["a", "b"])
    for content in (b"", b"\n", b"b,a\n1,2\n", b"a\n1\n"):
        with pytest.raises(JobError):
            raw.check_header(blob(content), ["a", "b"])


def test_replaced_file_is_rejected():
    ctx = SimpleNamespace(source_file="gs://landing/customer/a.csv", source_generation="7")
    gcs = lambda b: SimpleNamespace(  # noqa: E731
        bucket=lambda _: SimpleNamespace(get_blob=lambda name: b))
    assert raw.current_blob(gcs(blob(b"x")), ctx)
    for b in (None, blob(b"x", generation=8)):
        with pytest.raises(JobError):
            raw.current_blob(gcs(b), ctx)


def test_transform_stops_on_failed_check():
    class Client:
        queries = []

        def query_and_wait(self, sql, job_config):
            self.queries.append(sql)
            return [SimpleNamespace(rule="ok", failures=0),
                    SimpleNamespace(rule="invalid_email", failures=2)]

    ctx = SimpleNamespace(pipeline_id="customer_accounts", run_id="r1", source_file="f",
                          source_table="p.raw.t", target_table="p.staging.t")
    client = Client()
    with pytest.raises(JobError, match=r"invalid_email \(2\)"):
        transform(client, ctx, ROOT / "staging-job/sql")
    assert len(client.queries) == 1 and "{{" not in client.queries[0]


@pytest.mark.parametrize("name", ["JobStatus", "StageCompleted"])
def test_jobs_and_orchestrator_agree_on_messages(name):
    ours, theirs = getattr(messages, name), getattr(orchestrator_messages, name)
    assert ours.model_json_schema()["properties"] == theirs.model_json_schema()["properties"]
    assert ours.model_json_schema()["required"] == theirs.model_json_schema()["required"]


def test_config_has_schemas_and_sql(job_env):
    for pipeline in load_config().pipelines:
        for stage in pipeline.stages:
            assert (SCHEMAS / f"{stage.target_table.replace('.', '/')}.json").exists()
            if stage.name != "raw":
                for suffix in ("", "_checks"):
                    assert (ROOT / stage.job / f"sql/{pipeline.pipeline_id}{suffix}.sql").exists()


MOCK_FILES = sorted((ROOT / "mock-data").glob("*/*/*.csv"))


@pytest.mark.parametrize("path", MOCK_FILES, ids=lambda p: p.name)
def test_mock_headers(path):
    table = {"customer": "customer_accounts", "transactions": "transactions"}[path.parent.name]
    schema = json.loads((SCHEMAS / f"pipeline_raw/{table}.json").read_text())
    expected = [f["name"] for f in schema if f["name"] not in raw.METADATA]
    with path.open() as f:
        rows = list(csv.reader(f))
    assert (rows[0] == expected) == (path.name != "customers_missing_column.csv")
    assert all(len(r) == len(rows[0]) for r in rows)
