#!/usr/bin/env bash
# Amazon ECR image builder & publisher (implements providers/INTERFACE.md push.sh).
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

TAG="aws-push"
AWS_REGION=${AWS_REGION:-$(aws configure get region 2>/dev/null || echo "us-east-1")}
ECR_NAMESPACE=${ECR_NAMESPACE:-skl}
IMAGE_TAG=${IMAGE_TAG:-"v$(date -u +%Y%m%d-%H%M%S)"}
SKIP_BUILD=false
VERIFY_ONLY=false
DRY_RUN=false
MAX_RETRIES=${SKL_PUSH_MAX_RETRIES:-0}
RETRY_DELAY=${SKL_PUSH_RETRY_DELAY:-5}

usage() {
  cat <<'EOF'
Usage: scripts/cloud.sh --provider aws push [OPTIONS]

Create private Amazon ECR repositories (skl/minio, skl/spark, skl/superset),
authenticate Docker to ECR, build and push images (auto-retrying on network
errors until complete), and publish output/images.env.

Options:
  --tag TAG         Image tag to build and push (default: UTC timestamp vYYYYMMDD-HHMMSS)
  --region REGION   AWS region (default: AWS_REGION or configured CLI region)
  --skip-build      Push already-built local images without rebuilding
  --verify-only     Verify images from output/images.env exist in Amazon ECR (no build/push)
  --max-retries N   Max push attempts per image (default: 0 = retry until done)
  --retry-delay S   Seconds to wait between retries (default: 5)
  --dry-run         Print planned registry, repos, and commands without executing
  -h, --help        Show this help message
EOF
}

while (($# > 0)); do
  case "$1" in
    --tag)
      (($# >= 2)) || skl_die "$TAG" "--tag requires a value"
      IMAGE_TAG=$2
      shift
      ;;
    --region)
      (($# >= 2)) || skl_die "$TAG" "--region requires a value"
      AWS_REGION=$2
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

skl_require_cmds "$TAG" aws

if [[ "$VERIFY_ONLY" == true ]]; then
  skl_load_images_env || skl_die "$TAG" "output/images.env not found. Run 'make cloud-push CLOUD=aws' first."
  for comp in minio spark superset; do
    var="SKL_${comp^^}_IMAGE"
    img="${!var:-}"
    [[ -n "$img" ]] || skl_die "$TAG" "${var} is not set in output/images.env"
    tag="${img##*:}"
    aws ecr describe-images \
      --repository-name "${ECR_NAMESPACE}/${comp}" \
      --image-ids "imageTag=${tag}" \
      --region "${AWS_REGION}" >/dev/null \
      || skl_die "$TAG" "Remote image not found in ECR: ${img}"
    skl_log "$TAG" "OK: ${img}"
  done
  exit 0
fi

skl_require_cmds "$TAG" docker make

ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text 2>/dev/null || true)
if [[ -z "$ACCOUNT_ID" || "$ACCOUNT_ID" == "None" ]]; then
  if [[ "$DRY_RUN" == true ]]; then
    ACCOUNT_ID="123456789012"
  else
    skl_die "$TAG" "Unable to resolve AWS account ID. Run 'aws configure' first."
  fi
fi

REGISTRY="${ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com"
IMAGE_PREFIX="${REGISTRY}/${ECR_NAMESPACE}"
COMPONENTS=(minio spark superset)

if [[ "$DRY_RUN" == true ]]; then
  skl_log "$TAG" "[dry-run] Account     : $ACCOUNT_ID"
  skl_log "$TAG" "[dry-run] Region      : $AWS_REGION"
  skl_log "$TAG" "[dry-run] Registry    : $REGISTRY"
  skl_log "$TAG" "[dry-run] Image prefix: $IMAGE_PREFIX"
  skl_log "$TAG" "[dry-run] Image tag   : $IMAGE_TAG"
  for comp in "${COMPONENTS[@]}"; do
    skl_log "$TAG" "[dry-run] Repo & image: ${IMAGE_PREFIX}/${comp}:${IMAGE_TAG}"
  done
  exit 0
fi

ensure_repo() {
  local repo_name=$1
  if aws ecr describe-repositories --repository-names "$repo_name" --region "$AWS_REGION" >/dev/null 2>&1; then
    skl_log "$TAG" "ECR repository exists: $repo_name"
  else
    skl_log "$TAG" "Creating private ECR repository: $repo_name"
    aws ecr create-repository \
      --repository-name "$repo_name" \
      --image-tag-mutability IMMUTABLE \
      --encryption-configuration encryptionType=AES256 \
      --region "$AWS_REGION" >/dev/null
  fi

  local lifecycle_policy
  lifecycle_policy='{"rules":[{"rulePriority":1,"description":"Expire untagged images after 7 days","selection":{"tagStatus":"untagged","countType":"sinceImagePushed","countUnit":"days","countNumber":7},"action":{"type":"expire"}}]}'
  aws ecr put-lifecycle-policy \
    --repository-name "$repo_name" \
    --lifecycle-policy-text "$lifecycle_policy" \
    --region "$AWS_REGION" >/dev/null
}

for comp in "${COMPONENTS[@]}"; do
  ensure_repo "${ECR_NAMESPACE}/${comp}"
done

skl_log "$TAG" "Authenticating Docker to $REGISTRY..."
aws ecr get-login-password --region "$AWS_REGION" \
  | docker login --username AWS --password-stdin "$REGISTRY"

if [[ "$SKIP_BUILD" == false ]]; then
  skl_log "$TAG" "Building images (${IMAGE_PREFIX}/*:${IMAGE_TAG})..."
  make images IMAGE_PREFIX="$IMAGE_PREFIX" IMAGE_TAG="$IMAGE_TAG"
fi

skl_log "$TAG" "Pushing images to Amazon ECR (auto-retry enabled; Ctrl+C to stop)..."
skl_push_images_with_retry "$TAG" "$IMAGE_PREFIX" "$IMAGE_TAG" "$MAX_RETRIES" "$RETRY_DELAY"

for comp in "${COMPONENTS[@]}"; do
  skl_log "$TAG" "Verifying ${ECR_NAMESPACE}/${comp}:${IMAGE_TAG} in ECR..."
  aws ecr describe-images \
    --repository-name "${ECR_NAMESPACE}/${comp}" \
    --image-ids "imageTag=${IMAGE_TAG}" \
    --region "$AWS_REGION" \
    --query 'imageDetails[0].[imageDigest,imageSizeInBytes]' \
    --output text
done

skl_write_images_env "aws" "$IMAGE_PREFIX" "$IMAGE_TAG" "export AWS_REGION=\"${AWS_REGION}\""

printf '\n================ ECR Push Complete ================\n'
printf '  Unified image env : %s\n' "$repo_dir/output/images.env"
printf '  SKL_MINIO_IMAGE   : %s/minio:%s\n' "$IMAGE_PREFIX" "$IMAGE_TAG"
printf '  SKL_SPARK_IMAGE   : %s/spark:%s\n' "$IMAGE_PREFIX" "$IMAGE_TAG"
printf '  SKL_SUPERSET_IMAGE: %s/superset:%s\n' "$IMAGE_PREFIX" "$IMAGE_TAG"
printf '===================================================\n'
printf '\nLoad in your shell anytime with:\n  source output/images.env\n'
