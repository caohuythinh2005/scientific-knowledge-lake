#!/usr/bin/env bash
# GCP Artifact Registry image builder & publisher (implements providers/INTERFACE.md push.sh).
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=scripts/providers/gcp/project-config.sh
source "$repo_dir/scripts/providers/gcp/project-config.sh"

TAG="gcp-push"
GCP_PROJECT=${GCP_PROJECT:-}
GCP_REGION=${GCP_REGION:-$(gcloud config get-value compute/region 2>/dev/null || true)}
if [[ -z "$GCP_REGION" || "$GCP_REGION" == "(unset)" ]]; then
  GCP_REGION="us-central1"
fi
GAR_REPOSITORY=${GAR_REPOSITORY:-skl}
IMAGE_TAG=${IMAGE_TAG:-"v$(date -u +%Y%m%d-%H%M%S)"}
SKIP_BUILD=false
VERIFY_ONLY=false
DRY_RUN=false
MAX_RETRIES=${SKL_PUSH_MAX_RETRIES:-0}
RETRY_DELAY=${SKL_PUSH_RETRY_DELAY:-5}

usage() {
  cat <<'EOF'
Usage: scripts/cloud.sh --provider gcp push [OPTIONS]

Create a Google Artifact Registry Docker repository (default: skl), authenticate
Docker, build and push minio/spark/superset images (auto-retrying on network
errors until complete), and publish output/images.env.

Options:
  --project ID      GCP project ID (default: GCP_PROJECT or local config, then active gcloud project)
  --region REGION   Artifact Registry region (default: GCP_REGION or us-central1)
  --repo NAME       Artifact Registry repository name (default: skl)
  --tag TAG         Image tag to build and push (default: UTC timestamp vYYYYMMDD-HHMMSS)
  --skip-build      Push already-built local images without rebuilding
  --verify-only     Verify images from output/images.env exist in Artifact Registry (no build/push)
  --max-retries N   Max push attempts per image (default: 0 = retry until done)
  --retry-delay S   Seconds to wait between retries (default: 5)
  --dry-run         Print planned registry, repo, and commands without executing
  -h, --help        Show this help message
EOF
}

while (($# > 0)); do
  case "$1" in
    --project)
      (($# >= 2)) || skl_die "$TAG" "--project requires a value"
      GCP_PROJECT=$2
      shift
      ;;
    --region)
      (($# >= 2)) || skl_die "$TAG" "--region requires a value"
      GCP_REGION=$2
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
    --skip-build) SKIP_BUILD=true ;;
    --verify-only) VERIFY_ONLY=true ;;
    --max-retries)
      (($# >= 2)) || skl_die "$TAG" "--max-retries requires a value"
      MAX_RETRIES=$2
      shift
      ;;
    --retry-delay)
      (($# >= 2)) || skl_die "$TAG" "--retry-delay requires a value"
      RETRY_DELAY=$2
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

skl_require_cmds "$TAG" gcloud
GCP_PROJECT=$(skl_gcp_project "$GCP_PROJECT" "$repo_dir")

if [[ "$VERIFY_ONLY" == true ]]; then
  skl_load_images_env || skl_die "$TAG" "output/images.env not found. Run 'make cloud-push' first."
  [[ -n "${GCP_PROJECT:-}" && "$GCP_PROJECT" != "(unset)" ]] || skl_die "$TAG" "Unable to resolve GCP_PROJECT."
  for var in SKL_MINIO_IMAGE SKL_SPARK_IMAGE SKL_SUPERSET_IMAGE; do
    img="${!var:-}"
    [[ -n "$img" ]] || skl_die "$TAG" "${var} is not set in output/images.env"
    gcloud artifacts docker images describe "$img" \
      --project="$GCP_PROJECT" \
      --format="value(image_summary.digest)" >/dev/null \
      || skl_die "$TAG" "Remote image not found in Artifact Registry: ${img}"
    skl_log "$TAG" "OK: ${img}"
  done
  exit 0
fi

skl_require_cmds "$TAG" docker make

if [[ -z "$GCP_PROJECT" || "$GCP_PROJECT" == "(unset)" ]]; then
  if [[ "$DRY_RUN" == true ]]; then
    GCP_PROJECT="<your-gcp-project-id>"
  else
    skl_die "$TAG" "Unable to resolve GCP project ID. Run 'gcloud config set project <PROJECT_ID>' or pass --project."
  fi
fi

REGISTRY="${GCP_REGION}-docker.pkg.dev"
IMAGE_PREFIX="${REGISTRY}/${GCP_PROJECT}/${GAR_REPOSITORY}"
COMPONENTS=(minio spark superset)

if [[ "$DRY_RUN" == true ]]; then
  skl_log "$TAG" "[dry-run] Project     : $GCP_PROJECT"
  skl_log "$TAG" "[dry-run] Region      : $GCP_REGION"
  skl_log "$TAG" "[dry-run] Repository  : $GAR_REPOSITORY"
  skl_log "$TAG" "[dry-run] Registry    : $REGISTRY"
  skl_log "$TAG" "[dry-run] Image prefix: $IMAGE_PREFIX"
  skl_log "$TAG" "[dry-run] Image tag   : $IMAGE_TAG"
  for comp in "${COMPONENTS[@]}"; do
    skl_log "$TAG" "[dry-run] Image       : ${IMAGE_PREFIX}/${comp}:${IMAGE_TAG}"
  done
  exit 0
fi

skl_log "$TAG" "Ensuring Artifact Registry API is enabled in project '${GCP_PROJECT}'..."
gcloud services enable artifactregistry.googleapis.com --project="$GCP_PROJECT" --quiet

if gcloud artifacts repositories describe "$GAR_REPOSITORY" \
  --location="$GCP_REGION" \
  --project="$GCP_PROJECT" >/dev/null 2>&1; then
  skl_log "$TAG" "Artifact Registry repository exists: ${GAR_REPOSITORY} (${GCP_REGION})"
else
  skl_log "$TAG" "Creating Artifact Registry Docker repository: ${GAR_REPOSITORY} (${GCP_REGION})"
  gcloud artifacts repositories create "$GAR_REPOSITORY" \
    --project="$GCP_PROJECT" \
    --repository-format=docker \
    --location="$GCP_REGION" \
    --description="Scientific Knowledge Lake container images" \
    --quiet
fi

# Grant the default Compute Engine (GKE node) service account read access to this repository
# (newer GCP projects no longer grant broad Editor permissions by default).
project_number=$(gcloud projects describe "$GCP_PROJECT" --format="value(projectNumber)" 2>/dev/null || true)
if [[ -n "$project_number" ]]; then
  node_sa="${project_number}-compute@developer.gserviceaccount.com"
  skl_log "$TAG" "Ensuring GKE node service account (${node_sa}) has roles/artifactregistry.reader on '${GAR_REPOSITORY}'..."
  gcloud artifacts repositories add-iam-policy-binding "$GAR_REPOSITORY" \
    --location="$GCP_REGION" \
    --project="$GCP_PROJECT" \
    --member="serviceAccount:${node_sa}" \
    --role="roles/artifactregistry.reader" \
    --quiet >/dev/null || skl_warn "$TAG" "Could not bind roles/artifactregistry.reader automatically; ensure GKE nodes can pull from ${GAR_REPOSITORY}."
fi

skl_log "$TAG" "Authenticating Docker to ${REGISTRY}..."
gcloud_bin_dir=$(dirname "$(readlink -f "$(command -v gcloud)")")
export PATH="${gcloud_bin_dir}:${PATH}"
gcloud auth configure-docker "$REGISTRY" --quiet

if [[ "$SKIP_BUILD" == false ]]; then
  skl_log "$TAG" "Building images (${IMAGE_PREFIX}/*:${IMAGE_TAG})..."
  make images IMAGE_PREFIX="$IMAGE_PREFIX" IMAGE_TAG="$IMAGE_TAG"
fi

skl_log "$TAG" "Pushing images to Google Artifact Registry (auto-retry enabled; Ctrl+C to stop)..."
skl_push_images_with_retry "$TAG" "$IMAGE_PREFIX" "$IMAGE_TAG" "$MAX_RETRIES" "$RETRY_DELAY"

for comp in "${COMPONENTS[@]}"; do
  skl_log "$TAG" "Verifying ${IMAGE_PREFIX}/${comp}:${IMAGE_TAG} in Artifact Registry..."
  gcloud artifacts docker images describe "${IMAGE_PREFIX}/${comp}:${IMAGE_TAG}" \
    --project="$GCP_PROJECT" \
    --format="value(image_summary.digest,image_summary.sizeBytes)"
done

extra_exports=$(cat <<EOF
export GCP_PROJECT="${GCP_PROJECT}"
export GCP_REGION="${GCP_REGION}"
export GAR_REPOSITORY="${GAR_REPOSITORY}"
EOF
)
skl_write_images_env "gcp" "$IMAGE_PREFIX" "$IMAGE_TAG" "$extra_exports"

printf '\n================ Artifact Registry Push Complete ================\n'
printf '  Unified image env  : %s\n' "$repo_dir/output/images.env"
printf '  SKL_MINIO_IMAGE    : %s/minio:%s\n' "$IMAGE_PREFIX" "$IMAGE_TAG"
printf '  SKL_SPARK_IMAGE    : %s/spark:%s\n' "$IMAGE_PREFIX" "$IMAGE_TAG"
printf '  SKL_SUPERSET_IMAGE : %s/superset:%s\n' "$IMAGE_PREFIX" "$IMAGE_TAG"
printf '=================================================================\n'
printf '\nLoad in your shell anytime with:\n  source output/images.env\n'
