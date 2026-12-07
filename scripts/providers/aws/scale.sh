#!/usr/bin/env bash
# EKS pause (0 nodes) / resume (N nodes) scaler (implements providers/INTERFACE.md scale.sh).
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

TAG="aws-scale"
EKS_CLUSTER_NAME=${EKS_CLUSTER_NAME:-skl-eks}
AWS_REGION=${AWS_REGION:-$(aws configure get region 2>/dev/null || echo "us-east-1")}
NODEGROUP_NAME=${EKS_NODEGROUP_NAME:-skl-workers}
TARGET_NODES=""
STATE_FILE="$repo_dir/output/aws/last-node-count"
WAIT_ROLLOUT=true
DRY_RUN=false

usage() {
  cat <<'EOF'
Usage: scripts/cloud.sh --provider aws <pause|resume> [OPTIONS]

Scale the Amazon EKS managed node group to 0 or back up while preserving PVCs:
  pause   Scale worker nodes to 0 (stops EC2 billing; EKS control plane $0.10/hr + EBS still bill)
  resume  Scale worker nodes back to saved count (or --nodes N) and wait for pods Ready

Options:
  --name NAME       Cluster name (default: skl-eks)
  --region REGION   AWS region (default: AWS_REGION or configured CLI region)
  --nodegroup NAME  Managed node group name (default: skl-workers)
  --nodes N         Node count for resume (default: saved count from pause, or 4)
  --no-wait         On resume, skip waiting for skl-platform pod rollouts
  --dry-run         Print planned eksctl commands without executing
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
      EKS_CLUSTER_NAME=$2
      shift
      ;;
    --region)
      (($# >= 2)) || skl_die "$TAG" "--region requires a value"
      AWS_REGION=$2
      shift
      ;;
    --nodegroup)
      (($# >= 2)) || skl_die "$TAG" "--nodegroup requires a value"
      NODEGROUP_NAME=$2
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

skl_require_cmds "$TAG" aws eksctl kubectl

if [[ "$MODE" == "pause" ]]; then
  if [[ "$DRY_RUN" == true ]]; then
    skl_log "$TAG" "[dry-run] Would save current node count to $STATE_FILE"
    skl_log "$TAG" "[dry-run] Would run: eksctl scale nodegroup --cluster=${EKS_CLUSTER_NAME} --region=${AWS_REGION} --name=${NODEGROUP_NAME} --nodes=0 --nodes-min=0 --wait"
    exit 0
  fi

  current_nodes=$(aws eks describe-nodegroup \
    --cluster-name "$EKS_CLUSTER_NAME" \
    --nodegroup-name "$NODEGROUP_NAME" \
    --region "$AWS_REGION" \
    --query 'nodegroup.scalingConfig.desiredSize' \
    --output text 2>/dev/null || echo "")
  if [[ "$current_nodes" =~ ^[0-9]+$ ]] && ((current_nodes > 0)); then
    mkdir -p "$(dirname "$STATE_FILE")"
    printf '%s\n' "$current_nodes" >"$STATE_FILE"
    skl_log "$TAG" "Saved current node count (${current_nodes}) to $STATE_FILE"
  fi

  skl_log "$TAG" "Scaling EKS nodegroup '${NODEGROUP_NAME}' in '${EKS_CLUSTER_NAME}' (${AWS_REGION}) to 0..."
  eksctl scale nodegroup \
    --cluster="$EKS_CLUSTER_NAME" \
    --region="$AWS_REGION" \
    --name="$NODEGROUP_NAME" \
    --nodes=0 \
    --nodes-min=0 \
    --wait
  skl_log "$TAG" "Nodegroup paused. Reminder: EKS control plane (\$0.10/hr) and EBS PVCs remain billed."
  exit 0
fi

if [[ -z "$TARGET_NODES" && -f "$STATE_FILE" ]]; then
  TARGET_NODES=$(tr -d '[:space:]' <"$STATE_FILE")
fi
if [[ -z "$TARGET_NODES" || ! "$TARGET_NODES" =~ ^[1-9][0-9]*$ ]]; then
  TARGET_NODES=4
fi

if [[ "$DRY_RUN" == true ]]; then
  skl_log "$TAG" "[dry-run] Would run: eksctl scale nodegroup --cluster=${EKS_CLUSTER_NAME} --region=${AWS_REGION} --name=${NODEGROUP_NAME} --nodes=${TARGET_NODES} --nodes-min=0 --nodes-max=$((TARGET_NODES > 6 ? TARGET_NODES : 6)) --wait"
  exit 0
fi

max_nodes=$((TARGET_NODES > 6 ? TARGET_NODES : 6))
skl_log "$TAG" "Scaling EKS nodegroup '${NODEGROUP_NAME}' in '${EKS_CLUSTER_NAME}' (${AWS_REGION}) to ${TARGET_NODES}..."
eksctl scale nodegroup \
  --cluster="$EKS_CLUSTER_NAME" \
  --region="$AWS_REGION" \
  --name="$NODEGROUP_NAME" \
  --nodes="$TARGET_NODES" \
  --nodes-min=0 \
  --nodes-max="$max_nodes" \
  --wait

aws eks update-kubeconfig --name "$EKS_CLUSTER_NAME" --region "$AWS_REGION" >/dev/null

if [[ "$WAIT_ROLLOUT" == true ]] && kubectl get namespace skl-platform >/dev/null 2>&1; then
  skl_wait_platform_ready "skl-platform" "$TAG"
fi

kubectl get nodes -o wide
