#!/usr/bin/env bash
# Onboard a teammate onto an existing shared GKE cluster in one command:
#   1. Authenticates gcloud (if not already logged in)
#   2. Configures project, region, and zone
#   3. Fetches kubeconfig for the shared GKE cluster
#   4. Resolves the latest pushed image tag from Artifact Registry and writes output/images.env
#   5. Displays active cluster status
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=scripts/providers/gcp/project-config.sh
source "$repo_dir/scripts/providers/gcp/project-config.sh"

TAG="gcp-join"
GCP_PROJECT=${GCP_PROJECT:-}
GCP_ZONE=${GCP_ZONE:-$(gcloud config get-value compute/zone 2>/dev/null || true)}
if [[ -z "$GCP_ZONE" || "$GCP_ZONE" == "(unset)" ]]; then
  GCP_ZONE="us-central1-a"
fi
GKE_CLUSTER_NAME=${GKE_CLUSTER_NAME:-skl-gke}
GAR_REPOSITORY=${GAR_REPOSITORY:-skl}
IMAGE_TAG=""
DRY_RUN=false

usage() {
  cat <<'EOF'
Usage: scripts/cloud.sh join --project <GCP_PROJECT_ID> [OPTIONS]

Connect your workstation to an existing shared GKE cluster (for teammates):
  1. Runs 'gcloud auth login' automatically if not already logged in
  2. Sets gcloud project, region, and zone
  3. Fetches kubeconfig for the GKE cluster (default: skl-gke)
  4. Discovers the latest image tag in Artifact Registry and writes output/images.env
  5. Prints cluster nodes and skl-platform pod/PVC status

Options:
  --project ID   Shared GCP project ID (required if not already configured in gcloud)
  --zone ZONE    Cluster compute zone (default: us-central1-a)
  --name NAME    GKE cluster name (default: skl-gke)
  --repo NAME    Artifact Registry repository name (default: skl)
  --tag TAG      Pin a specific image tag instead of auto-discovering the latest tag
  --dry-run      Print planned actions without changing local gcloud/kubeconfig state
  -h, --help     Show this help message
EOF
}

while (($# > 0)); do
  case "$1" in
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
    --name)
      (($# >= 2)) || skl_die "$TAG" "--name requires a value"
      GKE_CLUSTER_NAME=$2
      shift
      ;;
    --repo)
      (($# >= 2)) || skl_die "$TAG" "--repo requires a value"
      GAR_REPOSITORY=$2
      shift
      ;;
    --tag)
      (($# >= 2)) || skl_die "$TAG" "--tag requires a value"
      IMAGE_TAG=$2
      shift
      ;;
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

skl_require_cmds "$TAG" gcloud kubectl gke-gcloud-auth-plugin
GCP_PROJECT=$(skl_gcp_project "$GCP_PROJECT" "$repo_dir")

if [[ -z "$GCP_PROJECT" || "$GCP_PROJECT" == "(unset)" ]]; then
  if [[ "$DRY_RUN" == true ]]; then
    GCP_PROJECT="<your-gcp-project-id>"
  else
    skl_die "$TAG" "Pass --project <GCP_PROJECT_ID> (ask the cluster owner for the shared project ID)."
  fi
fi

GCP_REGION="${GCP_ZONE%-*}"
REGISTRY="${GCP_REGION}-docker.pkg.dev"
IMAGE_PREFIX="${REGISTRY}/${GCP_PROJECT}/${GAR_REPOSITORY}"

if [[ "$DRY_RUN" == true ]]; then
  skl_log "$TAG" "[dry-run] Would ensure gcloud login (interactive if unauthenticated)"
  skl_log "$TAG" "[dry-run] Would set gcloud project=${GCP_PROJECT}, region=${GCP_REGION}, zone=${GCP_ZONE}"
  skl_log "$TAG" "[dry-run] Would run: gcloud container clusters get-credentials ${GKE_CLUSTER_NAME} --zone ${GCP_ZONE} --project ${GCP_PROJECT}"
  skl_log "$TAG" "[dry-run] Would resolve latest tag from ${IMAGE_PREFIX}/spark and write output/images.env"
  exit 0
fi

active_account=$(gcloud auth list --filter=status:ACTIVE --format="value(account)" 2>/dev/null | head -n 1 || true)
if [[ -z "$active_account" ]]; then
  skl_log "$TAG" "No active gcloud account found; launching browser login..."
  gcloud auth login
else
  skl_log "$TAG" "Authenticated as: ${active_account}"
fi

skl_log "$TAG" "Configuring gcloud defaults (project=${GCP_PROJECT}, region=${GCP_REGION}, zone=${GCP_ZONE})..."
gcloud config set project "$GCP_PROJECT" --quiet
gcloud config set compute/region "$GCP_REGION" --quiet
gcloud config set compute/zone "$GCP_ZONE" --quiet

skl_log "$TAG" "Fetching kubeconfig credentials for cluster '${GKE_CLUSTER_NAME}'..."
gcloud container clusters get-credentials "$GKE_CLUSTER_NAME" \
  --zone="$GCP_ZONE" \
  --project="$GCP_PROJECT"

if [[ -z "$IMAGE_TAG" ]]; then
  skl_log "$TAG" "Discovering latest image tag from ${IMAGE_PREFIX}/spark..."
  IMAGE_TAG=$(gcloud artifacts docker images list "${IMAGE_PREFIX}/spark" \
    --include-tags \
    --filter="tags:*" \
    --sort-by="~UPDATE_TIME" \
    --limit=1 \
    --format="value(tags)" 2>/dev/null | cut -d',' -f1 | tr -d '[:space:]' || true)
fi

if [[ -n "$IMAGE_TAG" ]]; then
  extra_exports=$(cat <<EOF
export GCP_PROJECT="${GCP_PROJECT}"
export GCP_REGION="${GCP_REGION}"
export GAR_REPOSITORY="${GAR_REPOSITORY}"
EOF
)
  skl_write_images_env "gcp" "$IMAGE_PREFIX" "$IMAGE_TAG" "$extra_exports"
  skl_log "$TAG" "Synced output/images.env to tag '${IMAGE_TAG}'"
else
  skl_warn "$TAG" "No tagged spark image found in ${IMAGE_PREFIX}; run 'make cloud-push' or pass --tag once images are published."
fi

printf '\n================ Joined Shared GKE Cluster ================\n'
printf '  Project : %s\n' "$GCP_PROJECT"
printf '  Cluster : %s (%s)\n' "$GKE_CLUSTER_NAME" "$GCP_ZONE"
if [[ -n "$IMAGE_TAG" ]]; then
  printf '  Images  : %s/*:%s (saved to output/images.env)\n' "$IMAGE_PREFIX" "$IMAGE_TAG"
fi
printf '\nNodes:\n'
kubectl get nodes -o wide || true
printf '\nPods & PVCs (skl-platform):\n'
kubectl -n skl-platform get pods,pvc || true
printf '===========================================================\n'
cat <<'EOF'

Ready! Before running Spark/experiment jobs in this shell:
  source .venv/bin/activate
  source output/images.env

Note: If nodes show 0 (cluster is paused between sessions), bring them back up with:
  make cloud-resume
EOF
