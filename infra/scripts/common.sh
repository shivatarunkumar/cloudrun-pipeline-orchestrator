# Sourced by the other scripts.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
INFRA="$ROOT/infra"
: "${PROJECT_ID:?Set PROJECT_ID, e.g. make gcp-check PROJECT_ID=my-project}"
: "${REGION:=europe-west2}"
export TF_VAR_project_id="$PROJECT_ID" TF_VAR_region="$REGION"
export TF_VAR_enable_fault_injection="${FAULT_INJECTION:-false}"

tf() { terraform -chdir="$INFRA" "$@"; }

# One workspace per project, so changing PROJECT_ID never touches another project's resources.
tf_init() {
  tf init -input=false >/dev/null
  tf workspace select -or-create "$PROJECT_ID" >/dev/null
}
