#!/usr/bin/env bash
# Zonal GKE Standard cluster provisioner (implements providers/INTERFACE.md up.sh).
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=scripts/providers/gcp/project-config.sh
source "$repo_dir/scripts/providers/gcp/project-config.sh"

TAG="gcp-up"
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
GKE_K8S_VERSION=${GKE_K8S_VERSION:-}
GKE_NODE_COUNT=${GKE_NODE_COUNT:-4}
GKE_MACHINE_TYPE=${GKE_MACHINE_TYPE:-e2-standard-4}
GKE_DISK_SIZE=${GKE_DISK_SIZE:-80}
GKE_DISK_TYPE=${GKE_DISK_TYPE:-pd-balanced}
GAR_REPOSITORY=${GAR_REPOSITORY:-skl}
GKE_SPOT=${GKE_SPOT:-false}
TRIAL_PROFILE=false
DRY_RUN=false

usage() {
  cat <<'EOF'
Usage: scripts/cloud.sh --provider gcp up [OPTIONS]

Create a zonal GKE Standard cluster via gcloud with:
  - Container-Optimized OS (COS_CONTAINERD) worker nodes
    Default: 4x e2-standard-4 (16 vCPU / 64 GiB RAM)
    Trial preset (--trial): 3x n2-standard-4 (12 vCPU / 48 GiB RAM) + pd-standard disks
      (fits GCP Free Trial quotas: CPUS_ALL_REGIONS=12, N2_CPUS=32, SSD_TOTAL_GB=250, IN_USE_ADDRESSES=4)
  - Built-in Compute Engine Persistent Disk CSI driver
    (switches default StorageClass to 'standard' when --disk-type=pd-standard to stay within SSD_TOTAL_GB)
  - Zonal control plane (covered by Google Cloud's 1 free zonal GKE cluster tier)

Options:
  --name NAME          Cluster name (default: skl-gke)
  --project ID         GCP project ID (default: GCP_PROJECT or local config, then active gcloud project)
  --zone ZONE          GCP compute zone (default: GCP_ZONE or us-central1-a)
  --nodes N            Worker node count (default: 4; --trial sets 3)
  --machine-type TYPE  GCE machine type (default: e2-standard-4; --trial sets n2-standard-4)
  --trial              Use Free Trial quota-safe sizing (3x n2-standard-4, pd-standard disks & StorageClass)
  --disk-size GIB      Boot disk size per node in GiB (default: 80)
  --disk-type TYPE     Boot disk type: pd-balanced or pd-standard (default: pd-balanced; --trial sets pd-standard)
  --spot               Use Spot VMs (~40-45% cheaper; requires PREEMPTIBLE_CPUS > 0)
  --k8s-version VER    Pin GKE Kubernetes version (default: GKE regular channel default)
  --dry-run            Generate output/gcp/cluster-config.json and print gcloud command without executing
  -h, --help           Show this help message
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
    --nodes)
      (($# >= 2)) || skl_die "$TAG" "--nodes requires a value"
      GKE_NODE_COUNT=$2
      shift
      ;;
    --machine-type)
      (($# >= 2)) || skl_die "$TAG" "--machine-type requires a value"
      GKE_MACHINE_TYPE=$2
      shift
      ;;
    --trial)
      TRIAL_PROFILE=true
      GKE_NODE_COUNT=3
      GKE_MACHINE_TYPE="n2-standard-4"
      GKE_DISK_TYPE="pd-standard"
      ;;
    --disk-size)
      (($# >= 2)) || skl_die "$TAG" "--disk-size requires a value"
      GKE_DISK_SIZE=$2
      shift
      ;;
    --disk-type)
      (($# >= 2)) || skl_die "$TAG" "--disk-type requires a value"
      GKE_DISK_TYPE=$2
      shift
      ;;
    --spot) GKE_SPOT=true ;;
    --k8s-version)
      (($# >= 2)) || skl_die "$TAG" "--k8s-version requires a value"
      GKE_K8S_VERSION=$2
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
    skl_die "$TAG" "Unable to resolve GCP project ID. Run 'gcloud config set project <PROJECT_ID>' or pass --project."
  fi
fi

GCP_REGION="${GCP_ZONE%-*}"

mkdir -p "$repo_dir/output/gcp"
config_path="$repo_dir/output/gcp/cluster-config.json"
cat >"$config_path" <<EOF
{
  "provider": "gcp",
  "cluster_name": "${GKE_CLUSTER_NAME}",
  "project": "${GCP_PROJECT}",
  "region": "${GCP_REGION}",
  "zone": "${GCP_ZONE}",
  "node_count": ${GKE_NODE_COUNT},
  "machine_type": "${GKE_MACHINE_TYPE}",
  "disk_size_gib": ${GKE_DISK_SIZE},
  "disk_type": "${GKE_DISK_TYPE}",
  "spot": ${GKE_SPOT},
  "trial_profile": ${TRIAL_PROFILE},
  "k8s_version": "${GKE_K8S_VERSION:-regular-default}"
}
EOF

create_args=(
  gcloud container clusters create "$GKE_CLUSTER_NAME"
  --project="$GCP_PROJECT"
  --zone="$GCP_ZONE"
  --num-nodes="$GKE_NODE_COUNT"
  --machine-type="$GKE_MACHINE_TYPE"
  --disk-type="$GKE_DISK_TYPE"
  --disk-size="$GKE_DISK_SIZE"
  --image-type=COS_CONTAINERD
  --release-channel=regular
  --scopes=https://www.googleapis.com/auth/cloud-platform
  --labels=project=scientific-knowledge-lake
  --node-labels=workload=skl
  --addons=GcePersistentDiskCsiDriver
)

if [[ -n "$GKE_K8S_VERSION" ]]; then
  create_args+=(--cluster-version="$GKE_K8S_VERSION")
fi
if [[ "$GKE_SPOT" == true ]]; then
  create_args+=(--spot)
fi

skl_log "$TAG" "Wrote reproducible cluster config: $config_path"
if [[ "$DRY_RUN" == true ]]; then
  cat "$config_path"
  printf '\nPlanned command:\n  %s\n' "${create_args[*]}"
  skl_log "$TAG" "[dry-run] No GCP resources were created."
  exit 0
fi

skl_log "$TAG" "Enabling Compute Engine and Kubernetes Engine APIs in project '${GCP_PROJECT}'..."
gcloud services enable compute.googleapis.com container.googleapis.com \
  --project="$GCP_PROJECT" --quiet

skl_log "$TAG" "Creating GKE Standard cluster '${GKE_CLUSTER_NAME}' in ${GCP_ZONE} (typically takes 5-8 minutes)..."
skl_log "$TAG" "Tip: If you hit a Free Trial vCPU or SSD quota error, re-run with --trial (3x n2-standard-4 + pd-standard)."
"${create_args[@]}"

skl_log "$TAG" "Fetching kubeconfig credentials for '${GKE_CLUSTER_NAME}'..."
gcloud container clusters get-credentials "$GKE_CLUSTER_NAME" \
  --zone="$GCP_ZONE" \
  --project="$GCP_PROJECT"

# Ensure the cluster's node service account can pull images from Artifact Registry
# (handles both ordering cases: push-before-up and up-before-push).
node_sa=$(gcloud container clusters describe "$GKE_CLUSTER_NAME" \
  --zone="$GCP_ZONE" \
  --project="$GCP_PROJECT" \
  --format="value(nodeConfig.serviceAccount)" 2>/dev/null || true)
if [[ "$node_sa" == "default" || -z "$node_sa" ]]; then
  project_number=$(gcloud projects describe "$GCP_PROJECT" --format="value(projectNumber)" 2>/dev/null || true)
  [[ -n "$project_number" ]] && node_sa="${project_number}-compute@developer.gserviceaccount.com"
fi
if [[ -n "$node_sa" ]] && gcloud artifacts repositories describe "$GAR_REPOSITORY" \
  --location="$GCP_REGION" --project="$GCP_PROJECT" >/dev/null 2>&1; then
  skl_log "$TAG" "Ensuring GKE node service account (${node_sa}) has roles/artifactregistry.reader on '${GAR_REPOSITORY}'..."
  gcloud artifacts repositories add-iam-policy-binding "$GAR_REPOSITORY" \
    --location="$GCP_REGION" \
    --project="$GCP_PROJECT" \
    --member="serviceAccount:${node_sa}" \
    --role="roles/artifactregistry.reader" \
    --quiet >/dev/null || skl_warn "$TAG" "Could not bind roles/artifactregistry.reader automatically."
fi

if [[ "$GKE_DISK_TYPE" == "pd-standard" ]]; then
  skl_log "$TAG" "Configuring 'standard' (pd-standard) as default StorageClass to stay within SSD_TOTAL_GB quota..."
  if kubectl get storageclass standard-rwo >/dev/null 2>&1; then
    kubectl patch storageclass standard-rwo \
      -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"false"}}}'
  fi
  if kubectl get storageclass standard >/dev/null 2>&1; then
    kubectl patch storageclass standard \
      -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'
  fi
fi

printf '\n================ GKE Cluster Ready ================\n'
kubectl get nodes -o wide
printf '\nStorageClasses:\n'
kubectl get storageclass
printf '===================================================\n'
printf '\nNext step:\n  make cloud-deploy\n'
printf '\nPause between sessions (~$0.35/day with pd-standard keeps PVCs) or tear down when finished:\n'
printf '  make cloud-pause\n  make cloud-down\n'
