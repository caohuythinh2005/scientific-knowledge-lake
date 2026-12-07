#!/usr/bin/env bash
# Amazon EKS cluster provisioner (implements providers/INTERFACE.md up.sh).
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

TAG="aws-up"
EKS_CLUSTER_NAME=${EKS_CLUSTER_NAME:-skl-eks}
AWS_REGION=${AWS_REGION:-$(aws configure get region 2>/dev/null || echo "us-east-1")}
EKS_K8S_VERSION=${EKS_K8S_VERSION:-}
EKS_NODE_COUNT=${EKS_NODE_COUNT:-4}
EKS_MIN_NODES=${EKS_MIN_NODES:-3}
EKS_MAX_NODES=${EKS_MAX_NODES:-6}
EKS_INSTANCE_TYPE=${EKS_INSTANCE_TYPE:-m6i.xlarge}
EKS_VOLUME_SIZE=${EKS_VOLUME_SIZE:-80}
EKS_SPOT=${EKS_SPOT:-false}
DRY_RUN=false

usage() {
  cat <<'EOF'
Usage: scripts/cloud.sh --provider aws up [OPTIONS]

Create an Amazon EKS cluster via eksctl with:
  - Amazon Linux 2023 managed worker nodes (default: 4x m6i.xlarge = 16 vCPU / 64 GiB RAM)
  - IAM OIDC provider + aws-ebs-csi-driver add-on with IRSA
  - Encrypted gp3 default StorageClass for MinIO (4x 64 GiB) and PostgreSQL (5 GiB)

Options:
  --name NAME          Cluster name (default: skl-eks)
  --region REGION      AWS region (default: AWS_REGION or configured CLI region)
  --nodes N            Desired worker node count (default: 4; minimum recommended: 3)
  --instance-type TYPE On-Demand EC2 instance type (default: m6i.xlarge)
  --volume-size GIB    Root EBS volume size per node in GiB (default: 80)
  --spot               Use Spot capacity across diverse 4 vCPU / 16 GiB instances (~60% cheaper)
  --k8s-version VER    Pin EKS Kubernetes version, e.g. 1.32 (default: eksctl default)
  --dry-run            Generate and print output/aws/cluster-config.yaml without creating AWS resources
  -h, --help           Show this help message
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
    --nodes)
      (($# >= 2)) || skl_die "$TAG" "--nodes requires a value"
      EKS_NODE_COUNT=$2
      shift
      ;;
    --instance-type)
      (($# >= 2)) || skl_die "$TAG" "--instance-type requires a value"
      EKS_INSTANCE_TYPE=$2
      shift
      ;;
    --volume-size)
      (($# >= 2)) || skl_die "$TAG" "--volume-size requires a value"
      EKS_VOLUME_SIZE=$2
      shift
      ;;
    --spot) EKS_SPOT=true ;;
    --k8s-version)
      (($# >= 2)) || skl_die "$TAG" "--k8s-version requires a value"
      EKS_K8S_VERSION=$2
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

skl_require_cmds "$TAG" aws eksctl kubectl

if ((EKS_NODE_COUNT < EKS_MIN_NODES)); then
  EKS_MIN_NODES=$EKS_NODE_COUNT
fi
if ((EKS_NODE_COUNT > EKS_MAX_NODES)); then
  EKS_MAX_NODES=$EKS_NODE_COUNT
fi

mkdir -p "$repo_dir/output/aws"
config_path="$repo_dir/output/aws/cluster-config.yaml"

version_line=""
if [[ -n "$EKS_K8S_VERSION" ]]; then
  version_line="  version: \"${EKS_K8S_VERSION}\""
fi

if [[ "$EKS_SPOT" == true ]]; then
  instance_block=$(cat <<EOF
    spot: true
    instanceTypes:
      - m6i.xlarge
      - m5.xlarge
      - m6a.xlarge
      - t3.xlarge
EOF
)
else
  instance_block="    instanceType: ${EKS_INSTANCE_TYPE}"
fi

cat >"$config_path" <<EOF
apiVersion: eksctl.io/v1alpha5
kind: ClusterConfig

metadata:
  name: ${EKS_CLUSTER_NAME}
  region: ${AWS_REGION}
${version_line}
  tags:
    project: scientific-knowledge-lake

iam:
  withOIDC: true

addons:
  - name: vpc-cni
    version: latest
  - name: coredns
    version: latest
  - name: kube-proxy
    version: latest
  - name: aws-ebs-csi-driver
    version: latest
    wellKnownPolicies:
      ebsCSIController: true

managedNodeGroups:
  - name: skl-workers
    amiFamily: AmazonLinux2023
${instance_block}
    desiredCapacity: ${EKS_NODE_COUNT}
    minSize: ${EKS_MIN_NODES}
    maxSize: ${EKS_MAX_NODES}
    volumeSize: ${EKS_VOLUME_SIZE}
    volumeType: gp3
    volumeEncrypted: true
    labels:
      workload: skl
    iam:
      withAddonPolicies:
        ebs: true
        imageBuilder: true
EOF

sed -i '/^$/N;/^\n$/D' "$config_path"

skl_log "$TAG" "Wrote reproducible cluster config: $config_path"
if [[ "$DRY_RUN" == true ]]; then
  cat "$config_path"
  skl_log "$TAG" "[dry-run] No AWS resources were created."
  exit 0
fi

aws sts get-caller-identity >/dev/null || skl_die "$TAG" "AWS credentials are not configured. Run 'aws configure' first."

skl_log "$TAG" "Creating EKS cluster '${EKS_CLUSTER_NAME}' in ${AWS_REGION} (typically takes 15-20 minutes)..."
eksctl create cluster -f "$config_path"

skl_log "$TAG" "Updating kubeconfig for cluster '${EKS_CLUSTER_NAME}'..."
aws eks update-kubeconfig --name "$EKS_CLUSTER_NAME" --region "$AWS_REGION"

skl_log "$TAG" "Waiting for EBS CSI controller to become ready..."
kubectl -n kube-system rollout status deployment/ebs-csi-controller --timeout=5m

skl_log "$TAG" "Configuring encrypted gp3 as the default StorageClass..."
kubectl apply -f "$repo_dir/infra/aws/storageclass-gp3.yaml"
if kubectl get storageclass gp2 >/dev/null 2>&1; then
  kubectl patch storageclass gp2 \
    -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"false"}}}'
fi

printf '\n================ EKS Cluster Ready ================\n'
kubectl get nodes -o wide
printf '\nStorageClasses:\n'
kubectl get storageclass
printf '===================================================\n'
printf '\nNext step:\n  make cloud-deploy CLOUD=aws\n'
printf '\nRemember to delete the cluster when finished to stop hourly billing:\n  make cloud-down CLOUD=aws\n'
