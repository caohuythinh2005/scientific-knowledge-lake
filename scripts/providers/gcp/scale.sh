#!/usr/bin/env bash
# GKE pause (0 nodes) / resume (N nodes) scaler (implements providers/INTERFACE.md scale.sh).
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=scripts/providers/gcp/project-config.sh
source "$repo_dir/scripts/providers/gcp/project-config.sh"

TAG="gcp-scale"
GKE_CLUSTER_NAME=${GKE_CLUSTER_NAME:-skl-gke}
GCP_PROJECT=${GCP_PROJECT:-}
GCP_ZONE=${GCP_ZONE:-$(gcloud config get-value compute/zone 2>/dev/null || true)}
if [[ -z "$GCP_ZONE" || "$GCP_ZONE" == "(unset)" ]]; then
  GCP_REGION_DEFAULT=$(gcloud config get-value compute/region 2>/dev/null || true)
  if [[ -n "$GCP_REGION_DEFAULT" && "$GCP_REGION_DEFAULT" != "(unset)" ]]; then
    GCP_ZONE="${GCP_REGION_DEFAULT}-a"
  else
    GCP_ZONE="us-central1-a"
  fi
fi
NODE_POOL=${GKE_NODE_POOL:-}
TARGET_NODES=""
STATE_FILE="$repo_dir/output/gcp/last-node-count"
WAIT_ROLLOUT=true
DRY_RUN=false

usage() {
  cat <<'EOF'
Usage: scripts/cloud.sh --provider gcp <pause|resume> [OPTIONS]

Save compute cost between working sessions without deleting MinIO/Postgres data:
  pause   Scale GKE worker nodes to 0 (stops VM & IPv4 charges; keeps 261 GiB PVCs at ~$0.86/day)
  resume  Scale GKE worker nodes back to saved count (or --nodes N) and wait for pods Ready

Options:
  --name NAME       Cluster name (default: skl-gke)
  --project ID      GCP project ID (default: GCP_PROJECT or local config, then active gcloud project)
  --zone ZONE       GCP compute zone (default: GCP_ZONE or us-central1-a)
  --node-pool NAME  GKE node pool name (default: auto-detected or default-pool)
  --nodes N         Node count for resume (default: saved count from pause, or 4)
  --no-wait         On resume, skip waiting for skl-platform pod rollouts
  --dry-run         Print planned gcloud commands without executing
  -h, --help        Show this help message
EOF
}

(($# >= 1)) || {
  usage >&2
  exit 1
}

if [[ "$1" == "-h" || "$1" == "--help" ]]; then
  usage
  exit 0
fi

MODE=$1
shift

case "$MODE" in
  pause|resume) ;;
  *) skl_die "$TAG" "First argument must be 'pause' or 'resume' (got: '$MODE')" ;;
esac

while (($# > 0)); do
  case "$1" in
    --name)
      (($# >= 2)) || skl_die "$TAG" "--name requires a value"
      GKE_CLUSTER_NAME=$2
      shift
      ;;
    --project)
      (($# >= 2)) || skl_die "$TAG" "--project requires a value"
      GCP_PROJECT=$2
      shift
      ;;
    --zone)
      (($# >= 2)) || skl_die "$TAG" "--zone requires a value"
      GCP_ZONE=$2
      shift
      ;;
    --node-pool)
      (($# >= 2)) || skl_die "$TAG" "--node-pool requires a value"
      NODE_POOL=$2
      shift
      ;;
    --nodes)
      (($# >= 2)) || skl_die "$TAG" "--nodes requires a value"
      TARGET_NODES=$2
      shift
      ;;
    --no-wait) WAIT_ROLLOUT=false ;;
    --dry-run) DRY_RUN=true ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      skl_die "$TAG" "Unknown option: $1 (run with --help for usage)"
      ;;
  esac
  shift
done

skl_require_cmds "$TAG" gcloud kubectl
GCP_PROJECT=$(skl_gcp_project "$GCP_PROJECT" "$repo_dir")

if [[ -z "$GCP_PROJECT" || "$GCP_PROJECT" == "(unset)" ]]; then
  if [[ "$DRY_RUN" == true ]]; then
    GCP_PROJECT="<your-gcp-project-id>"
  else
    skl_die "$TAG" "Unable to resolve GCP project ID. Run 'gcloud config set project <PROJECT_ID>' or pass --project."
  fi
fi

if [[ -z "$NODE_POOL" ]]; then
  if [[ "$DRY_RUN" == true ]]; then
    NODE_POOL="default-pool"
  else
    NODE_POOL=$(gcloud container node-pools list \
      --cluster="$GKE_CLUSTER_NAME" \
      --zone="$GCP_ZONE" \
      --project="$GCP_PROJECT" \
      --format="value(name)" | head -n 1)
    [[ -n "$NODE_POOL" ]] || skl_die "$TAG" "Could not detect any node pool in cluster '${GKE_CLUSTER_NAME}'."
  fi
fi

if [[ "$MODE" == "pause" ]]; then
  if [[ "$DRY_RUN" == true ]]; then
    skl_log "$TAG" "[dry-run] Would save current node count to $STATE_FILE"
    skl_log "$TAG" "[dry-run] Would run: gcloud container clusters resize ${GKE_CLUSTER_NAME} --node-pool=${NODE_POOL} --num-nodes=0 --zone=${GCP_ZONE} --project=${GCP_PROJECT} --quiet"
    exit 0
  fi

  current_nodes=$(gcloud container clusters describe "$GKE_CLUSTER_NAME" \
    --zone="$GCP_ZONE" \
    --project="$GCP_PROJECT" \
    --format="value(currentNodeCount)" 2>/dev/null || echo "")
  if [[ "$current_nodes" =~ ^[0-9]+$ ]] && ((current_nodes > 0)); then
    mkdir -p "$(dirname "$STATE_FILE")"
    printf '%s\n' "$current_nodes" >"$STATE_FILE"
    skl_log "$TAG" "Saved current node count (${current_nodes}) to $STATE_FILE"
  fi

  skl_log "$TAG" "Scaling GKE cluster '${GKE_CLUSTER_NAME}' (pool: ${NODE_POOL}) in ${GCP_ZONE} to 0 nodes..."
  gcloud container clusters resize "$GKE_CLUSTER_NAME" \
    --node-pool="$NODE_POOL" \
    --num-nodes=0 \
    --zone="$GCP_ZONE" \
    --project="$GCP_PROJECT" \
    --quiet

  printf '\n================ GKE Cluster Paused ================\n'
  printf '  Cluster : %s (%s)\n' "$GKE_CLUSTER_NAME" "$GCP_ZONE"
  printf '  Nodes   : 0 (VM & IPv4 compute billing stopped)\n'
  printf '  Storage : MinIO & Postgres PVCs preserved (~$0.86/day for 261 GiB)\n'
  printf '  Resume  : make cloud-resume\n'
  printf '====================================================\n'
  exit 0
fi

if [[ -z "$TARGET_NODES" && -f "$STATE_FILE" ]]; then
  TARGET_NODES=$(tr -d '[:space:]' <"$STATE_FILE")
fi
if [[ -z "$TARGET_NODES" || ! "$TARGET_NODES" =~ ^[1-9][0-9]*$ ]]; then
  TARGET_NODES=4
fi

if [[ "$DRY_RUN" == true ]]; then
  skl_log "$TAG" "[dry-run] Would run: gcloud container clusters resize ${GKE_CLUSTER_NAME} --node-pool=${NODE_POOL} --num-nodes=${TARGET_NODES} --zone=${GCP_ZONE} --project=${GCP_PROJECT} --quiet"
  skl_log "$TAG" "[dry-run] Would refresh kubeconfig and wait for skl-platform workloads"
  exit 0
fi

skl_log "$TAG" "Scaling GKE cluster '${GKE_CLUSTER_NAME}' (pool: ${NODE_POOL}) in ${GCP_ZONE} to ${TARGET_NODES} nodes..."
gcloud container clusters resize "$GKE_CLUSTER_NAME" \
  --node-pool="$NODE_POOL" \
  --num-nodes="$TARGET_NODES" \
  --zone="$GCP_ZONE" \
  --project="$GCP_PROJECT" \
  --quiet

skl_log "$TAG" "Refreshing kubeconfig credentials..."
gcloud container clusters get-credentials "$GKE_CLUSTER_NAME" \
  --zone="$GCP_ZONE" \
  --project="$GCP_PROJECT" >/dev/null

if [[ "$WAIT_ROLLOUT" == true ]] && kubectl get namespace skl-platform >/dev/null 2>&1; then
  skl_wait_platform_ready "skl-platform" "$TAG"
fi

printf '\n================ GKE Cluster Resumed ================\n'
kubectl get nodes -o wide
printf '\nPods & PVCs (skl-platform):\n'
kubectl -n skl-platform get pods,pvc || true
printf '=====================================================\n'
