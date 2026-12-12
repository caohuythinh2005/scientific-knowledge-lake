#!/usr/bin/env bash
# Point iceberg.serving at one Gold cohort on the GKE cluster.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=scripts/providers/gcp/project-config.sh
source "$repo_dir/scripts/providers/gcp/project-config.sh"
tag=gcp-serve
project=${GCP_PROJECT:-}
zone=${GCP_ZONE:-us-central1-a}
cluster=${GKE_CLUSTER_NAME:-skl-gke}
args=()

while (($#)); do
  case "$1" in
    --project)
      (($# >= 2)) && [[ "$2" != -* && -n "$2" ]] || skl_die "$tag" "--project requires a value"
      project=$2
      shift ;;
    -h|--help)
      echo "Usage: scripts/providers/gcp/serve.sh <COHORT> [--dry-run] [--project ID]"
      echo
      "$repo_dir/scripts/kubernetes/serve.sh" --help | tail -n +3
      exit 0 ;;
    *) args+=("$1") ;;
  esac
  shift
done

skl_require_cmds "$tag" kubectl
project=$(skl_gcp_project "$project" "$repo_dir")
[[ "$project" =~ ^[a-z][a-z0-9-]+$ ]] || skl_die "$tag" "Set configs/gcp.local.env or pass --project."
export SKL_KUBECTL_CONTEXT="gke_${project}_${zone}_${cluster}"
if ! kubectl --context "$SKL_KUBECTL_CONTEXT" --request-timeout=15s get namespace skl-platform \
  >/dev/null 2>&1; then
  skl_require_cmds "$tag" gcloud
  gcloud container clusters get-credentials "$cluster" --zone "$zone" --project "$project"
fi
exec "$repo_dir/scripts/kubernetes/serve.sh" "${args[@]}"
