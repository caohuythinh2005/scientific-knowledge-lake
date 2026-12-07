#!/usr/bin/env bash
# Amazon EKS cluster & EBS teardown (implements providers/INTERFACE.md down.sh).
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

TAG="aws-down"
EKS_CLUSTER_NAME=${EKS_CLUSTER_NAME:-skl-eks}
AWS_REGION=${AWS_REGION:-$(aws configure get region 2>/dev/null || echo "us-east-1")}
ECR_NAMESPACE=${ECR_NAMESPACE:-skl}
DELETE_REGISTRY=false
DRY_RUN=false
ASSUME_YES=false

usage() {
  cat <<'EOF'
Usage: scripts/cloud.sh --provider aws down [OPTIONS]

Tear down the Amazon EKS cluster cleanly:
  1. Deletes namespace skl-platform first so Kubernetes releases all EBS PersistentVolumes.
  2. Deletes the EKS cluster, managed node group, VPC, and IAM roles via eksctl.
  3. Optionally deletes the 3 ECR repositories when --delete-registry is passed.

Options:
  --name NAME        Cluster name (default: skl-eks)
  --region REGION    AWS region (default: AWS_REGION or configured CLI region)
  --delete-registry  Also delete ECR repositories skl/{minio,spark,superset} (alias: --delete-ecr)
  --dry-run          Print actions without deleting any AWS resources
  -y, --yes          Skip confirmation prompt
  -h, --help         Show this help message
EOF
}

while (($# > 0)); do
  case "$1" in
    --name)
      (($# >= 2)) || skl_die "$TAG" "--name requires a value"
      EKS_CLUSTER_NAME=$2
      shift
      ;;
    --region)
      (($# >= 2)) || skl_die "$TAG" "--region requires a value"
      AWS_REGION=$2
      shift
      ;;
    --delete-registry|--delete-ecr) DELETE_REGISTRY=true ;;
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

skl_require_cmds "$TAG" aws eksctl kubectl

if [[ "$DRY_RUN" == true ]]; then
  skl_log "$TAG" "[dry-run] Would delete namespace 'skl-platform' (releasing EBS volumes) in cluster '${EKS_CLUSTER_NAME}'"
  skl_log "$TAG" "[dry-run] Would run: eksctl delete cluster --name ${EKS_CLUSTER_NAME} --region ${AWS_REGION} --wait"
  if [[ "$DELETE_REGISTRY" == true ]]; then
    skl_log "$TAG" "[dry-run] Would delete ECR repositories: ${ECR_NAMESPACE}/minio, ${ECR_NAMESPACE}/spark, ${ECR_NAMESPACE}/superset"
  fi
  exit 0
fi

if [[ "$ASSUME_YES" == false ]]; then
  printf 'This will permanently delete:\n'
  printf '  - Kubernetes namespace skl-platform and all MinIO/Postgres EBS volumes\n'
  printf '  - Amazon EKS cluster "%s" in region "%s"\n' "$EKS_CLUSTER_NAME" "$AWS_REGION"
  if [[ "$DELETE_REGISTRY" == true ]]; then
    printf '  - Amazon ECR repositories: %s/{minio,spark,superset}\n' "$ECR_NAMESPACE"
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

if aws eks describe-cluster --name "$EKS_CLUSTER_NAME" --region "$AWS_REGION" >/dev/null 2>&1; then
  skl_log "$TAG" "Refreshing kubeconfig for '${EKS_CLUSTER_NAME}'..."
  aws eks update-kubeconfig --name "$EKS_CLUSTER_NAME" --region "$AWS_REGION" >/dev/null

  skl_log "$TAG" "Deleting namespace skl-platform so EBS CSI releases all PersistentVolumes..."
  kubectl delete namespace skl-platform --ignore-not-found --wait=true --timeout=5m || true

  skl_log "$TAG" "Deleting EKS cluster '${EKS_CLUSTER_NAME}' in ${AWS_REGION}..."
  eksctl delete cluster --name "$EKS_CLUSTER_NAME" --region "$AWS_REGION" --wait
else
  skl_log "$TAG" "EKS cluster '${EKS_CLUSTER_NAME}' not found in ${AWS_REGION}; skipping cluster deletion."
fi

if [[ "$DELETE_REGISTRY" == true ]]; then
  for comp in minio spark superset; do
    repo_name="${ECR_NAMESPACE}/${comp}"
    if aws ecr describe-repositories --repository-names "$repo_name" --region "$AWS_REGION" >/dev/null 2>&1; then
      skl_log "$TAG" "Deleting ECR repository: $repo_name"
      aws ecr delete-repository --repository-name "$repo_name" --region "$AWS_REGION" --force >/dev/null
    fi
  done
fi

skl_log "$TAG" "Teardown complete. Verify no leftover EBS volumes remain with:"
printf '  aws ec2 describe-volumes --region %s --filters Name=status,Values=available --query "Volumes[*].[VolumeId,Size,CreateTime]" --output table\n' "$AWS_REGION"
