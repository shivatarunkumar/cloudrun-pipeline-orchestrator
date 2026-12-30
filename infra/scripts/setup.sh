#!/usr/bin/env bash
# Creates or updates everything: APIs, images, then the rest. Safe to run again.
source "$(dirname "$0")/common.sh"

"$INFRA/scripts/check.sh" --prerequisites
echo
echo "This creates billable resources in project '$PROJECT_ID' ($REGION)."
echo "Fault injection: $TF_VAR_enable_fault_injection"
read -r -p "Continue? [y/N] " answer
[[ "$answer" =~ ^[Yy]$ ]] || { echo "Cancelled."; exit 1; }

export TF_VAR_image_tag="$(date -u +%Y%m%d-%H%M%S)"
IMAGE_BASE="$REGION-docker.pkg.dev/$PROJECT_ID/pipeline-orchestrator"

echo "==> 1/3 APIs, image repository and build account"
gcloud services enable cloudresourcemanager.googleapis.com serviceusage.googleapis.com \
  --project "$PROJECT_ID"
tf_init
tf apply -input=false -auto-approve \
  -target=google_project_service.apis \
  -target=google_storage_bucket_iam_member.build_source \
  -target=google_artifact_registry_repository_iam_member.build_push \
  -target=google_project_iam_member.build_logs

echo "==> 2/3 Build images ($TF_VAR_image_tag)"
build() {
  gcloud builds submit "$ROOT" --project "$PROJECT_ID" --region "$REGION" \
    --config "$INFRA/cloudbuild.yaml" \
    --gcs-source-staging-dir "gs://$PROJECT_ID-pipeline-build/source" \
    --service-account "projects/$PROJECT_ID/serviceAccounts/pipeline-build@$PROJECT_ID.iam.gserviceaccount.com" \
    --substitutions "_IMAGE_BASE=$IMAGE_BASE,_TAG=$TF_VAR_image_tag"
}
# New permissions can take a minute or two to apply.
build || { echo "Build failed; retrying once in 60s."; sleep 60; build; }

echo "==> 3/3 Everything else"
tf apply -input=false -auto-approve
echo "Done. Next: make gcp-check, then make mock-success"
