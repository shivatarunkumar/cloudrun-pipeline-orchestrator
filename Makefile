# Usage: make <target> [PROJECT_ID=...] [REGION=...] [FAULT_INJECTION=false]
PROJECT_ID ?= $(shell gcloud config get-value project 2>/dev/null)
REGION ?= europe-west2
# Lets the mock-faults files break jobs on purpose. Use false for production.
FAULT_INJECTION ?= true
export PROJECT_ID REGION FAULT_INJECTION

LANDING = gs://$(PROJECT_ID)-pipeline-landing
UPLOAD = gcloud storage cp --project=$(PROJECT_ID) --recursive

.DEFAULT_GOAL := help
.PHONY: help gcp-check gcp-setup gcp-destroy mock-success mock-failure mock-faults mock-malformed status logs install test

help: ## Show this list
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-16s %s\n", $$1, $$2}'

gcp-check: ## Check login, project and that all resources are ready (read-only)
	@infra/scripts/check.sh

gcp-setup: ## Create or update everything in GCP (asks first)
	@infra/scripts/setup.sh

gcp-destroy: ## Delete everything gcp-setup created, including data (asks first)
	@infra/scripts/destroy.sh

mock-success: ## Upload files that should complete
	$(UPLOAD) mock-data/success/* $(LANDING)/

mock-failure: ## Upload files with bad data that should fail
	$(UPLOAD) mock-data/failure/* $(LANDING)/

mock-faults: ## Upload files that trigger retries and a silent crash
	$(UPLOAD) mock-data/faults/* $(LANDING)/

mock-malformed: ## Publish an invalid message, which ends up in the dead-letter topic
	gcloud pubsub topics publish job-status --project=$(PROJECT_ID) --message='not json'

status: ## Show each job of recent runs, one row per job
	@bq --project_id=$(PROJECT_ID) --location=$(REGION) query --use_legacy_sql=false --max_rows=100 \
	  "SELECT run_id, REGEXP_EXTRACT(MAX(IF(STARTS_WITH(source, 'gs://'), source, NULL)) OVER (PARTITION BY run_id), r'[^/]+$$') AS file, stage, source, target, status, attempt, max_attempts, duration_seconds, error_message, previous_error FROM pipeline_ops.job_runs WHERE triggered_at > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY) ORDER BY MIN(triggered_at) OVER (PARTITION BY run_id) DESC, run_id, triggered_at"

logs: ## Trace runs in the logs: make logs [RUN_ID=...] [SEVERITY=ERROR] [SINCE=1h]
	@gcloud logging read 'jsonPayload.event:* AND jsonPayload.component:* AND severity>=$(or $(SEVERITY),INFO)$(if $(RUN_ID), AND jsonPayload.run_id="$(RUN_ID)")' \
	  --project=$(PROJECT_ID) --freshness=$(or $(SINCE),$(if $(RUN_ID),7d,1h)) --order=asc --limit=500 \
	  --format="table(timestamp.date('%H:%M:%S'):label=TIME, severity, jsonPayload.component:label=COMPONENT, jsonPayload.event:label=EVENT, jsonPayload.message:label=MESSAGE)"

install: ## Create .venv with test dependencies
	python3 -m venv .venv && .venv/bin/pip install -q -r requirements-dev.txt

test: ## Run unit tests and lint
	.venv/bin/pytest -q && .venv/bin/ruff check .
