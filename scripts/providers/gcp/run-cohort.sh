#!/usr/bin/env bash
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=scripts/providers/gcp/project-config.sh
source "$repo_dir/scripts/providers/gcp/project-config.sh"
# shellcheck source=scripts/providers/gcp/spark-image.sh
source "$repo_dir/scripts/providers/gcp/spark-image.sh"
tag=gcp-cohort
project=${GCP_PROJECT:-}
zone=${GCP_ZONE:-us-central1-a}
cluster=${GKE_CLUSTER_NAME:-skl-gke}
resume=false
push=false
dry_run=false
runner_args=()

usage() {
  cat <<'EOF'
Usage: scripts/providers/gcp/run-cohort.sh <COHORT...|all> [OPTIONS]

Connect to the existing GKE cluster and reuse Bronze to run missing Silver
and Gold jobs. Reuse SKL_SPARK_IMAGE or the image saved by run-stretch.sh.
Each COHORT is a lock file <COHORT>.lock.json in SKL_COHORT_DIR (default:
configs/scale), for example 05gb 20gb 39gb. "all" runs every cohort, smallest first.

  --project ID       Use this project instead of GCP_PROJECT or local config, then gcloud's default
  --stage STAGE     Run silver, gold or both (default: both)
  --push             Build and publish an updated Spark runner image
  --resume           Start the existing worker pool if there are no nodes
  --dry-run          Check Bronze and Iceberg without submitting or resuming
  --timeout SECONDS  Maximum wait per Spark job (default: 14400)
  -h, --help         Show this help message
EOF
}

cohorts=()
while (($#)) && [[ "$1" != -* ]]; do
  cohorts+=("$1")
  shift
done
case "${1:-}" in
  -h|--help) usage; exit 0 ;;
esac
((${#cohorts[@]})) || { usage >&2; exit 2; }
while (($#)); do
  case "$1" in
    --project|--timeout|--stage)
      (($# >= 2)) && [[ "$2" != -* && -n "$2" ]] || skl_die "$tag" "$1 requires a value"
      if [[ "$1" == --project ]]; then
        project=$2
      elif [[ "$1" == --timeout ]]; then
        [[ "$2" =~ ^[1-9][0-9]{0,6}$ ]] || skl_die "$tag" "--timeout requires 1–9999999 seconds"
        runner_args+=("$1" "$2")
      else
        [[ "$2" =~ ^(silver|gold|both)$ ]] || skl_die "$tag" "--stage requires silver, gold or both"
        runner_args+=("$1" "$2")
      fi
      shift ;;
    --resume) resume=true ;;
    --push) push=true ;;
    --dry-run) dry_run=true; runner_args+=("$1") ;;
    -h|--help) usage; exit 0 ;;
    *) skl_die "$tag" "Unknown option: $1" ;;
  esac
  shift
done

skl_require_cmds "$tag" kubectl python3
# Resolve cohort names before touching the cluster so a typo cannot resume or push anything.
python3 "$repo_dir/src/skl/ingestion/cohorts.py" \
  --root "${SKL_COHORT_DIR:-"$repo_dir/configs/scale"}" "${cohorts[@]}" >/dev/null \
  || skl_die "$tag" "Unknown cohort. Add configs/scale/<name>.lock.json or pick a listed one."
project=$(skl_gcp_project "$project" "$repo_dir")
[[ "$project" =~ ^[a-z][a-z0-9-]+$ ]] || skl_die "$tag" "Set configs/gcp.local.env or pass --project."
export SKL_KUBECTL_CONTEXT="gke_${project}_${zone}_${cluster}"
kube=(kubectl --context "$SKL_KUBECTL_CONTEXT")
if ! "${kube[@]}" --request-timeout=15s get namespace skl-platform >/dev/null; then
  skl_require_cmds "$tag" gcloud
  gcloud container clusters get-credentials "$cluster" --zone "$zone" --project "$project"
  "${kube[@]}" --request-timeout=30s get namespace skl-platform >/dev/null \
    || skl_die "$tag" "Could not reach the Kubernetes API for $SKL_KUBECTL_CONTEXT."
fi

image_file="$repo_dir/output/gcp/stretch-spark-$project.image"
if [[ -z "${SKL_SPARK_IMAGE:-}" && -s "$image_file" ]]; then
  read -r SKL_SPARK_IMAGE <"$image_file"
elif [[ -z "${SKL_SPARK_IMAGE:-}" ]]; then
  skl_load_images_env || true
fi
export SKL_SPARK_IMAGE

if ! nodes=$("${kube[@]}" --request-timeout=20s get nodes -o name); then
  skl_warn "$tag" "Retrying the worker status check."
  nodes=$("${kube[@]}" --request-timeout=30s get nodes -o name) \
    || skl_die "$tag" "Could not read worker status. No Spark job was submitted."
fi
if [[ -z "$nodes" ]]; then
  [[ "$resume" == true && "$dry_run" == false ]] \
    || skl_die "$tag" "The cluster has no worker nodes. Use --resume for a live run."
  "$repo_dir/scripts/cloud.sh" --provider gcp resume \
    --project "$project" --zone "$zone" --name "$cluster"
fi

if [[ "$push" == true && "$dry_run" == false ]]; then
  skl_require_cmds "$tag" gcloud docker
  skl_publish_spark_image "$repo_dir" "$project" "$zone"
fi
"${kube[@]}" -n skl-platform rollout status deployment/trino-coordinator --timeout=60s
exec "$repo_dir/scripts/kubernetes/run-cohort.sh" "${cohorts[@]}" "${runner_args[@]}"
