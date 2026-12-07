#!/usr/bin/env bash
# Cloud-agnostic Kubernetes platform deployment for Scientific Knowledge Lake.
# Works identically across any Kubernetes cluster (GKE, EKS, AKS, k3d).
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

TAG="k8s-deploy"
IMAGES_ENV=${IMAGES_ENV:-"$repo_dir/output/images.env"}
SECRETS_FILE="$repo_dir/infra/k8s/platform-secrets.local.yaml"
AUTO_SECRETS=false
WAIT_READY=false
DRY_RUN=false

usage() {
  cat <<'EOF'
Usage: scripts/kubernetes/deploy.sh [OPTIONS] [SECRETS_FILE]

Deploy the SKL Kubernetes platform (MinIO, Postgres, Iceberg REST, Trino, Superset)
to the currently active kubectl context using Kustomize image overrides.

Options:
  --images-env FILE  Load SKL_*_IMAGE variables from FILE (default: output/images.env)
  --secrets FILE     Path to Kubernetes secrets file (default: infra/k8s/platform-secrets.local.yaml)
  --auto-secrets     Generate random secrets at --secrets if the file does not exist
  --wait             Wait for all core workloads in skl-platform to become Ready
  --dry-run          Print resolved images and target context without applying manifests
  -h, --help         Show this help message
EOF
}

while (($# > 0)); do
  case "$1" in
    --images-env)
      (($# >= 2)) || skl_die "$TAG" "--images-env requires a value"
      IMAGES_ENV=$2
      shift
      ;;
    --secrets)
      (($# >= 2)) || skl_die "$TAG" "--secrets requires a value"
      SECRETS_FILE=$2
      shift
      ;;
    --auto-secrets) AUTO_SECRETS=true ;;
    --wait) WAIT_READY=true ;;
    --dry-run) DRY_RUN=true ;;
    -h|--help)
      usage
      exit 0
      ;;
    -*)
      skl_die "$TAG" "Unknown option: $1 (run with --help for usage)"
      ;;
    *)
      SECRETS_FILE=$1
      ;;
  esac
  shift
done

skl_require_cmds "$TAG" kubectl python3
skl_load_images_env "$IMAGES_ENV" || true

if [[ "$DRY_RUN" == true ]]; then
  skl_log "$TAG" "[dry-run] Context : $(kubectl config current-context 2>/dev/null || echo 'none')"
  skl_log "$TAG" "[dry-run] Secrets : $SECRETS_FILE (auto-generate: $AUTO_SECRETS)"
  skl_log "$TAG" "[dry-run] MinIO   : ${SKL_MINIO_IMAGE:-skl/minio:dev}"
  skl_log "$TAG" "[dry-run] Spark   : ${SKL_SPARK_IMAGE:-skl/spark:dev}"
  skl_log "$TAG" "[dry-run] Superset: ${SKL_SUPERSET_IMAGE:-skl/superset:dev}"
  exit 0
fi

if [[ "$AUTO_SECRETS" == true ]]; then
  skl_ensure_secrets "$SECRETS_FILE" "$TAG"
elif [[ ! -f "$SECRETS_FILE" ]]; then
  skl_die "$TAG" "Create $SECRETS_FILE from infra/k8s/platform-secrets.yaml.example (or pass --auto-secrets)."
fi

skl_log "$TAG" "Deploying to kubectl context: $(kubectl config current-context)"
skl_log "$TAG" "Images: MinIO=${SKL_MINIO_IMAGE:-skl/minio:dev}, Superset=${SKL_SUPERSET_IMAGE:-skl/superset:dev}"

kubectl apply -f "$repo_dir/infra/k8s/namespaces/namespace.yaml"
kubectl apply -f "$SECRETS_FILE"

overlay=$(mktemp -d)
trap 'rm -rf "$overlay"' EXIT
cp -R "$repo_dir/infra/k8s" "$overlay/base"
mkdir "$overlay/deploy"
python3 - "$overlay/deploy/kustomization.yaml" <<'PY'
import json
import os
import sys
from pathlib import Path

images = []
for component in ("minio", "superset"):
    image = os.environ.get(f"SKL_{component.upper()}_IMAGE", f"skl/{component}:dev")
    repository, _, tag = image.rpartition(":")
    if not repository or not tag or "/" in tag or "@" in repository:
        raise SystemExit(f"Set a tagged image for {component}.")
    images.append({"name": f"skl/{component}", "newName": repository, "newTag": tag})
Path(sys.argv[1]).write_text(json.dumps({
    "apiVersion": "kustomize.config.k8s.io/v1beta1",
    "kind": "Kustomization",
    "resources": ["../base"],
    "images": images,
}))
PY
kubectl apply -k "$overlay/deploy"

if [[ "$WAIT_READY" == true ]]; then
  skl_wait_platform_ready "skl-platform" "$TAG"
  printf '\n================ Platform Deployed ================\n'
  kubectl -n skl-platform get pods,pvc
  printf '===================================================\n'
  cat <<'EOF'

Next steps:
  1. Export image variables in your shell:
       source output/images.env
  2. Run the end-to-end distributed cluster verification (Bronze/Silver/Gold + Trino + Fault test):
       ./scripts/kubernetes/verify_cluster.sh --with-fault-test
  3. Pause cluster nodes between sessions (preserves MinIO & Postgres PVCs):
       make cloud-pause     # and later: make cloud-resume
  4. Access Superset locally via port-forward:
       kubectl -n skl-platform port-forward svc/superset 18088:8088
EOF
fi
