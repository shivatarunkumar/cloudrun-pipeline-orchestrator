#!/usr/bin/env bash
# Deletes everything gcp-setup created, including the data. Enabled APIs are left on.
source "$(dirname "$0")/common.sh"

tf_init
if [ -z "$(tf state list)" ]; then
  echo "Nothing to destroy: no Terraform state here for project '$PROJECT_ID'."
  exit 0
fi
tf state list
echo
echo "This permanently deletes the resources above in '$PROJECT_ID', including all files in the"
echo "pipeline buckets and all tables in the pipeline_raw, _staging, _curation and _ops datasets."
read -r -p "Type the project ID to confirm: " answer
[ "$answer" = "$PROJECT_ID" ] || { echo "Cancelled."; exit 1; }
tf destroy -input=false -auto-approve
