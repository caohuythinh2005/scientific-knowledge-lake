#!/usr/bin/env bash
# GKE cluster & Persistent Disk teardown (implements providers/INTERFACE.md down.sh).
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=scripts/providers/gcp/project-config.sh
source "$repo_dir/scripts/providers/gcp/project-config.sh"

TAG="gcp-down"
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
GAR_REPOSITORY=${GAR_REPOSITORY:-skl}
DELETE_REGISTRY=false
DRY_RUN=false
ASSUME_YES=false

usage() {
  cat <<'EOF'
Usage: scripts/cloud.sh --provider gcp down [OPTIONS]

Tear down the Google Kubernetes Engine cluster cleanly:
  1. Deletes namespace skl-platform first so Kubernetes releases all PersistentVolumes
     (4x 64 GiB MinIO + 5 GiB Postgres) instead of orphaning Persistent Disks.
  2. Deletes the GKE cluster and its managed node pool via gcloud.
  3. Optionally deletes the Artifact Registry repository when --delete-registry is passed.

Options:
  --name NAME        Cluster name (default: skl-gke)
  --project ID       GCP project ID (default: GCP_PROJECT or local config, then active gcloud project)
  --zone ZONE        GCP compute zone (default: GCP_ZONE or us-central1-a)
  --repo NAME        Artifact Registry repository name (default: skl)
  --delete-registry  Also delete the Artifact Registry Docker repository (alias: --delete-gar)
  --dry-run          Print actions without deleting any GCP resources
  -y, --yes          Skip confirmation prompt
  -h, --help         Show this help message
EOF
}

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
    --repo)
      (($# >= 2)) || skl_die "$TAG" "--repo requires a value"
      GAR_REPOSITORY=$2
      shift
      ;;
    --delete-registry|--delete-gar) DELETE_REGISTRY=true ;;
    --dry-run) DRY_RUN=true ;;
    -y|--yes) ASSUME_YES=true ;;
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

GCP_REGION="${GCP_ZONE%-*}"

if [[ "$DRY_RUN" == true ]]; then
  skl_log "$TAG" "[dry-run] Would delete namespace 'skl-platform' (releasing Persistent Disks) in cluster '${GKE_CLUSTER_NAME}'"
  skl_log "$TAG" "[dry-run] Would run: gcloud container clusters delete ${GKE_CLUSTER_NAME} --zone ${GCP_ZONE} --project ${GCP_PROJECT} --quiet"
  if [[ "$DELETE_REGISTRY" == true ]]; then
    skl_log "$TAG" "[dry-run] Would delete Artifact Registry repository: ${GAR_REPOSITORY} (region: ${GCP_REGION})"
  fi
  exit 0
fi

if [[ "$ASSUME_YES" == false ]]; then
  printf 'This will permanently delete:\n'
  printf '  - Kubernetes namespace skl-platform and all MinIO/Postgres Persistent Disks\n'
  printf '  - GKE cluster "%s" in zone "%s" (project: "%s")\n' "$GKE_CLUSTER_NAME" "$GCP_ZONE" "$GCP_PROJECT"
  if [[ "$DELETE_REGISTRY" == true ]]; then
    printf '  - Artifact Registry repository "%s" in region "%s"\n' "$GAR_REPOSITORY" "$GCP_REGION"
  fi
  read -r -p "Continue? [y/N] " reply
  case "$reply" in
    y|Y|yes|YES) ;;
    *)
      skl_log "$TAG" "Aborted."
      exit 0
      ;;
  esac
fi

if gcloud container clusters describe "$GKE_CLUSTER_NAME" \
  --zone="$GCP_ZONE" --project="$GCP_PROJECT" >/dev/null 2>&1; then
  skl_log "$TAG" "Refreshing kubeconfig for '${GKE_CLUSTER_NAME}'..."
  gcloud container clusters get-credentials "$GKE_CLUSTER_NAME" \
    --zone="$GCP_ZONE" --project="$GCP_PROJECT" >/dev/null

  skl_log "$TAG" "Deleting namespace skl-platform so PD CSI releases all PersistentVolumes..."
  kubectl delete namespace skl-platform --ignore-not-found --wait=true --timeout=5m || true

  skl_log "$TAG" "Deleting GKE cluster '${GKE_CLUSTER_NAME}' in ${GCP_ZONE}..."
  gcloud container clusters delete "$GKE_CLUSTER_NAME" \
    --zone="$GCP_ZONE" --project="$GCP_PROJECT" --quiet
else
  skl_log "$TAG" "GKE cluster '${GKE_CLUSTER_NAME}' not found in ${GCP_ZONE}; skipping cluster deletion."
fi

if [[ "$DELETE_REGISTRY" == true ]]; then
  if gcloud artifacts repositories describe "$GAR_REPOSITORY" \
    --location="$GCP_REGION" --project="$GCP_PROJECT" >/dev/null 2>&1; then
    skl_log "$TAG" "Deleting Artifact Registry repository: ${GAR_REPOSITORY} (${GCP_REGION})"
    gcloud artifacts repositories delete "$GAR_REPOSITORY" \
      --location="$GCP_REGION" --project="$GCP_PROJECT" --quiet
  fi
fi

skl_log "$TAG" "Teardown complete. Verify no unattached Persistent Disks remain with:"
printf '  gcloud compute disks list --project %s --filter="-users:*"\n' "$GCP_PROJECT"
