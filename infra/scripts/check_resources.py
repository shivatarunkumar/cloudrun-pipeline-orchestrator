"""Read-only: checks in GCP that everything gcp-setup creates exists and is ready to use.

Looks at the live project, not Terraform state. Exits 1 if anything is missing or wrong.
"""

import json
import os
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

PROJECT, REGION = os.environ["PROJECT_ID"], os.environ["REGION"]
SCHEMAS = Path(__file__).parent.parent / "bigquery/schemas"
LANDING, STATE, BUILD = (f"{PROJECT}-pipeline-{n}" for n in ("landing", "state", "build"))
TOPICS = {"pipeline-events": "/event-processor", "job-status": "/job-status"}
STAGES = ("raw", "staging", "curation")
APIS = ("artifactregistry", "bigquery", "cloudbuild", "cloudscheduler", "iam", "pubsub", "run",
        "storage")


class Problem(Exception):
    pass


def call(*cmd: str):
    try:
        done = subprocess.run(cmd, capture_output=True, text=True, timeout=60,
                              stdin=subprocess.DEVNULL)
    except subprocess.TimeoutExpired:
        raise Problem("timed out after 60s") from None
    if done.returncode:
        # bq writes its errors to stdout.
        lines = (done.stderr.strip() or done.stdout.strip() or "command failed").splitlines()
        line = next((x for x in lines if "ERROR" in x or "error" in x), lines[-1])
        raise Problem(line.split(" This command is authenticated")[0][:200])
    return json.loads(done.stdout or "null")


def gcloud(*args: str):
    return call("gcloud", *args, f"--project={PROJECT}", "--format=json", "--quiet")


_lists: dict[tuple, list] = {}
_locks = {kind: threading.Lock() for kind in ("iam", "storage", "pubsub", "run")}


def find(name: str, *args: str) -> dict:
    """Look a resource up in a `gcloud ... list` result, fetched once and shared by all checks."""
    with _locks[args[0]]:
        if args not in _lists:
            _lists[args] = gcloud(*args) or []
    for item in _lists[args]:
        full = item.get("email") or item.get("name") or item["metadata"]["name"]
        if full.rsplit("/", 1)[-1] == name:
            return item
    raise Problem("does not exist")


def bq_show(name: str):
    return call("bq", f"--project_id={PROJECT}", "--format=json", "show", f"{PROJECT}:{name}")


def sa(name: str) -> str:
    return f"serviceAccount:{name}@{PROJECT}.iam.gserviceaccount.com"


def need(ok, problem: str) -> None:
    if not ok:
        raise Problem(problem)


def ready(resource: dict) -> None:
    conditions = resource.get("status", {}).get("conditions", [])
    state = next((c for c in conditions if c["type"] == "Ready"), {})
    need(state.get("status") == "True", f"not ready: {state.get('message', 'no status')}")


# ---- one function per kind of check; each raises Problem ----

def apis():
    enabled = {s["config"]["name"] for s in gcloud("services", "list", "--enabled")}
    missing = [a for a in APIS if f"{a}.googleapis.com" not in enabled]
    need(not missing, "not enabled: " + ", ".join(missing))


def service_account(name):
    account = find(sa(name).split(":")[1], "iam", "service-accounts", "list")
    need(not account.get("disabled"), "disabled")


def bucket(name):
    find(name, "storage", "buckets", "list")


def notification():
    found = json.dumps(gcloud("storage", "buckets", "notifications", "list", f"gs://{LANDING}"))
    need("/topics/pipeline-events" in found and "OBJECT_FINALIZE" in found,
         "no OBJECT_FINALIZE notification to pipeline-events")


def topic(name):
    find(name, "pubsub", "topics", "list")


def subscription(name, path=None):
    sub = find(name, "pubsub", "subscriptions", "list")
    need(sub.get("state") == "ACTIVE", f"state is {sub.get('state')}")
    need(sub.get("topic") != "_deleted-topic_", "its topic was deleted")
    if path:
        push = sub.get("pushConfig", {})
        need(push.get("pushEndpoint", "").endswith(path), f"does not push to {path}")
        need(push.get("oidcToken"), "push has no OIDC authentication")
        need(sub.get("deadLetterPolicy"), "no dead-letter policy")


def table(name):
    expected = json.loads((SCHEMAS / f"{name}.json").read_text())
    live = bq_show(name.replace("/", "."))["schema"]["fields"]

    def shape(fields):
        return {(f["name"], f["type"], f.get("mode", "NULLABLE")) for f in fields}

    different = sorted({f[0] for f in shape(expected) ^ shape(live)})
    need(not different, "schema differs from the JSON file: " + ", ".join(different))


def repository():
    gcloud("artifacts", "repositories", "describe", "pipeline-orchestrator",
           f"--location={REGION}")


def run_service():
    ready(gcloud("run", "services", "describe", "orchestrator", f"--region={REGION}"))


def run_job(name):
    ready(find(name, "run", "jobs", "list", f"--region={REGION}"))


def scheduler():
    job = gcloud("scheduler", "jobs", "describe", "pipeline-reconcile", f"--location={REGION}")
    need(job.get("state") == "ENABLED", f"state is {job.get('state')}")


def grants(command, *wanted):
    """Every (role, member prefix) in `wanted` is in the resource's IAM policy."""
    bindings = (gcloud(*command) or {}).get("bindings", [])
    for role, member in wanted:
        held = any(b["role"] == f"roles/{role}" and any(m.startswith(member) for m in b["members"])
                   for b in bindings)
        need(held, f"{member.split(':')[-1]} lacks roles/{role}")


def dataset_grants(dataset, *wanted):
    # BigQuery lists dataEditor and dataViewer as WRITER and READER.
    names = {"roles/bigquery.dataEditor": "WRITER", "roles/bigquery.dataViewer": "READER"}
    held = {(names.get(a.get("role"), a.get("role")), a.get("userByEmail"))
            for a in bq_show(dataset).get("access", [])}
    for role, name in wanted:
        email = sa(name).split(":")[1]
        need((role, email) in held, f"{email} is not {role}")


def checks():
    yield "APIs", "required APIs enabled", apis
    for n in ("orchestrator", "raw-job", "staging-job", "curation-job", "invoker", "build"):
        yield "Service accounts", f"pipeline-{n}", service_account, f"pipeline-{n}"
    for n in (LANDING, STATE, BUILD):
        yield "Storage", n, bucket, n
    yield "Storage", "file notification", notification
    for n, path in TOPICS.items():
        yield "Pub/Sub", f"topic {n}", topic, n
        yield "Pub/Sub", f"topic {n}-dead-letter", topic, f"{n}-dead-letter"
        yield "Pub/Sub", f"subscription {n}-push", subscription, f"{n}-push", path
        yield "Pub/Sub", f"subscription {n}-dead-letter", subscription, f"{n}-dead-letter"
    for path in sorted(SCHEMAS.glob("*/*.json")):
        n = f"{path.parent.name}/{path.stem}"
        yield "BigQuery", f"table {n.replace('/', '.')}", table, n
    yield "Cloud Run", "image repository", repository
    yield "Cloud Run", "service orchestrator", run_service
    for s in STAGES:
        yield "Cloud Run", f"job {s}-job", run_job, f"{s}-job"
    yield "Scheduler", "pipeline-reconcile", scheduler

    orchestrator, pubsub_agent = sa("pipeline-orchestrator"), "serviceAccount:service-"
    jobs = [sa(f"pipeline-{s}-job") for s in STAGES]
    group = "Permissions"
    yield (group, "Pub/Sub and Scheduler can call the orchestrator", grants,
           ("run", "services", "get-iam-policy", "orchestrator", f"--region={REGION}"),
           ("run.invoker", sa("pipeline-invoker")))
    for s in STAGES:
        yield (group, f"orchestrator can start and read {s}-job", grants,
               ("run", "jobs", "get-iam-policy", f"{s}-job", f"--region={REGION}"),
               ("run.jobsExecutorWithOverrides", orchestrator), ("run.viewer", orchestrator))
    yield (group, "orchestrator can use the state bucket", grants,
           ("storage", "buckets", "get-iam-policy", f"gs://{STATE}"),
           ("storage.objectUser", orchestrator))
    yield (group, "raw job can read the landing bucket", grants,
           ("storage", "buckets", "get-iam-policy", f"gs://{LANDING}"),
           ("storage.objectViewer", jobs[0]))
    yield (group, "Cloud Storage can publish to pipeline-events", grants,
           ("pubsub", "topics", "get-iam-policy", "pipeline-events"),
           ("pubsub.publisher", pubsub_agent))
    for n in TOPICS:
        yield (group, f"jobs can publish to {n}", grants,
               ("pubsub", "topics", "get-iam-policy", n), *(("pubsub.publisher", j) for j in jobs))
        yield (group, f"Pub/Sub can publish to {n}-dead-letter", grants,
               ("pubsub", "topics", "get-iam-policy", f"{n}-dead-letter"),
               ("pubsub.publisher", pubsub_agent))
        yield (group, f"Pub/Sub can forward from {n}-push", grants,
               ("pubsub", "subscriptions", "get-iam-policy", f"{n}-push"),
               ("pubsub.subscriber", pubsub_agent))
    yield (group, "orchestrator and jobs can run BigQuery queries", grants,
           ("projects", "get-iam-policy", PROJECT),
           *(("bigquery.jobUser", member) for member in (orchestrator, *jobs)))
    yield group, "raw dataset access", dataset_grants, "pipeline_raw", \
        ("WRITER", "pipeline-raw-job"), ("READER", "pipeline-staging-job")
    yield group, "staging dataset access", dataset_grants, "pipeline_staging", \
        ("WRITER", "pipeline-staging-job"), ("READER", "pipeline-curation-job")
    yield group, "curation dataset access", dataset_grants, "pipeline_curation", \
        ("WRITER", "pipeline-curation-job")
    yield group, "ops dataset access", dataset_grants, "pipeline_ops", \
        ("WRITER", "pipeline-orchestrator")


def attempt(check) -> str | None:
    _, _, function, *args = check
    try:
        function(*args)
    except Problem as exc:
        return str(exc)
    except (KeyError, TypeError, ValueError) as exc:
        return f"unexpected response: {type(exc).__name__}: {exc}"
    return None


def main() -> int:
    todo = list(checks())
    failures, group = 0, None
    with ThreadPoolExecutor(max_workers=8) as pool:
        for check, problem in zip(todo, pool.map(attempt, todo), strict=True):
            if check[0] != group:
                group = check[0]
                print(f"\n{group}")
            print(f"  {'FAIL' if problem else 'ok  '}  {check[1]}", flush=True)
            if problem:
                failures += 1
                print(f"        {problem}")
    print(f"\n{len(todo) - failures} of {len(todo)} resource checks passed.")
    if failures:
        print("Not ready. Run: make gcp-setup")
        return 1
    print("Everything is ready. Try: make mock-success")
    return 0


if __name__ == "__main__":
    sys.exit(main())
