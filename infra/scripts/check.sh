#!/usr/bin/env bash
# Read-only. Checks the prerequisites, then that every resource exists and is ready.
# With --prerequisites, stops after the first part (used by gcp-setup).
source "$(dirname "$0")/common.sh"

failed=0
check() { # check <description> <how to fix> <command...>
  local name="$1" fix="$2"; shift 2
  if "$@" >/dev/null 2>&1; then echo "  ok    $name"
  else echo "  FAIL  $name"; echo "        fix: $fix"; failed=1; fi
}
billing_on() {
  [ "$(gcloud billing projects describe "$PROJECT_ID" --format='value(billingEnabled)')" = True ]
}
logged_in() { [ -n "$(gcloud auth list --filter=status:ACTIVE --format='value(account)')" ]; }

echo "Project: $PROJECT_ID   Region: $REGION"
check "gcloud installed" "https://cloud.google.com/sdk/docs/install" command -v gcloud
check "terraform installed" "https://developer.hashicorp.com/terraform/install" command -v terraform
check "bq installed" "gcloud components install bq" command -v bq
check "python3 installed" "https://www.python.org/downloads/" command -v python3
check "gcloud logged in" "gcloud auth login" logged_in
check "application default credentials (used by Terraform)" "gcloud auth application-default login" \
  gcloud auth application-default print-access-token
check "project is accessible" "check PROJECT_ID and your access" gcloud projects describe "$PROJECT_ID"
check "billing enabled" "link a billing account (or ask for permission to view billing)" billing_on

[ "$failed" = 0 ] || { echo "Fix the items above first."; exit 1; }
[ "${1:-}" = --prerequisites ] && exit 0

exec python3 "$INFRA/scripts/check_resources.py"
