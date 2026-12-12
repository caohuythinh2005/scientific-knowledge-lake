#!/usr/bin/env bash
# Run the OpenAlex stretch suites for one cohort on the existing GKE cluster.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=scripts/providers/gcp/project-config.sh
source "$repo_dir/scripts/providers/gcp/project-config.sh"
# shellcheck source=scripts/providers/gcp/spark-image.sh
source "$repo_dir/scripts/providers/gcp/spark-image.sh"

tag=gcp-stretch
push=false
resume=false
dry_run=false
project=${GCP_PROJECT:-}
zone=${GCP_ZONE:-us-central1-a}
cluster=${GKE_CLUSTER_NAME:-skl-gke}
runner_args=()

usage() {
  cat <<'EOF'
Usage: scripts/providers/gcp/run-stretch.sh <COHORT> [OPTIONS]

Run stretch experiments on an existing GKE cohort, without changing the kubectl
default context. Omit --push to reuse SKL_SPARK_IMAGE or the image last published
by these scripts.

  --project ID  GCP project (default: GCP_PROJECT or local config, then active gcloud project)
  --push        Build and publish only the Spark image under a new tag
  --resume      Resume the existing worker pool if it has no nodes

Every other option is passed to scripts/kubernetes/run-stretch.sh:
EOF
  "$repo_dir/scripts/kubernetes/run-stretch.sh" --help | sed -n '/^Suites/,$p'
}

while (($#)); do
  case "$1" in
    --project)
      (($# >= 2)) && [[ "$2" != -* && -n "$2" ]] || skl_die "$tag" "--project requires a value"
      project=$2
      shift ;;
    --push) push=true ;;
    --resume) resume=true ;;
    -h|--help) usage; exit 0 ;;
    --dry-run) dry_run=true; runner_args+=("$1") ;;
    *) runner_args+=("$1") ;;
  esac
  shift
done

skl_require_cmds "$tag" kubectl
project=$(skl_gcp_project "$project" "$repo_dir")
[[ "$project" =~ ^[a-z][a-z0-9-]+$ ]] || skl_die "$tag" "Set configs/gcp.local.env or pass --project."
export SKL_KUBECTL_CONTEXT="gke_${project}_${zone}_${cluster}"
kube=(kubectl --context "$SKL_KUBECTL_CONTEXT")
if ! "${kube[@]}" --request-timeout=15s get namespace skl-platform >/dev/null 2>&1; then
  skl_require_cmds "$tag" gcloud
  gcloud container clusters get-credentials "$cluster" --zone "$zone" --project "$project"
fi

nodes=$("${kube[@]}" --request-timeout=30s get nodes -o name) \
  || skl_die "$tag" "Could not read worker status. No Spark job was submitted."
if [[ -z "$nodes" ]]; then
  [[ "$resume" == true && "$dry_run" == false ]] \
    || skl_die "$tag" "The cluster has no worker nodes. Use --resume for a live run."
  "$repo_dir/scripts/cloud.sh" --provider gcp resume \
    --project "$project" --zone "$zone" --name "$cluster"
fi

image_file="$repo_dir/output/gcp/stretch-spark-$project.image"
if [[ "$push" == true && "$dry_run" == false ]]; then
  skl_require_cmds "$tag" docker gcloud
  skl_publish_spark_image "$repo_dir" "$project" "$zone"
fi
if [[ -z "${SKL_SPARK_IMAGE:-}" && -s "$image_file" ]]; then
  read -r SKL_SPARK_IMAGE <"$image_file"
elif [[ -z "${SKL_SPARK_IMAGE:-}" ]]; then
  skl_load_images_env || true
fi
export SKL_SPARK_IMAGE

exec "$repo_dir/scripts/kubernetes/run-stretch.sh" "${runner_args[@]}"
