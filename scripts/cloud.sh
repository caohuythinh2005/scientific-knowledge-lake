#!/usr/bin/env bash
# Unified cloud lifecycle facade for Scientific Knowledge Lake.
# Dynamically dispatches provider-specific operations to scripts/providers/<provider>/
# and runs Kubernetes deployment/status through cloud-agnostic scripts/kubernetes/.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

TAG="cloud"
PROVIDER=${SKL_CLOUD_PROVIDER:-gcp}

list_providers() {
  local dir
  for dir in "$repo_dir"/scripts/providers/*/; do
    [[ -d "$dir" ]] || continue
    basename "$dir"
  done | paste -sd '|' -
}

usage() {
  local providers
  providers=$(list_providers)
  cat <<EOF
Usage: scripts/cloud.sh [--provider <${providers}>] <action> [args...]

Unified cloud interface for Scientific Knowledge Lake.
Available providers (auto-discovered from scripts/providers/): ${providers}

Actions:
  push    Build & push minio/spark/superset images; write output/images.env
  up      Provision the Kubernetes cluster via the active provider plugin
  check   Verify registry images, cluster nodes (>=3 Ready), and default StorageClass
  join    Onboard a teammate to an existing shared cluster (login, kubeconfig, output/images.env)
  deploy  Deploy SKL Kubernetes workloads (100% cloud-agnostic via scripts/kubernetes/deploy.sh)
  pause   Scale worker nodes to 0 while preserving MinIO & Postgres PersistentVolumes
  resume  Scale worker nodes back up and wait for all platform workloads to become Ready
  access  Manage teammate IAM access (grant | revoke | list) if supported by provider
  status  Show active kubectl context, nodes, pods, and PVCs
  down    Delete namespace skl-platform (releasing disks) and destroy the cluster

Options:
  --provider NAME  Select provider plugin (default: SKL_CLOUD_PROVIDER or gcp)
  -h, --help       Show this help message
EOF
}

while (($# > 0)); do
  case "$1" in
    --provider)
      (($# >= 2)) || skl_die "$TAG" "--provider requires a value"
      PROVIDER=$2
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      break
      ;;
  esac
done

(($# >= 1)) || {
  usage >&2
  exit 1
}

ACTION=$1
shift

PROVIDER_DIR="$repo_dir/scripts/providers/${PROVIDER}"
if [[ ! -d "$PROVIDER_DIR" ]]; then
  skl_die "$TAG" "Unknown provider '${PROVIDER}'. Available: $(list_providers)"
fi

show_status() {
  skl_require_cmds "$TAG" kubectl
  printf '================ Cloud Platform Status (%s) ================\n' "$PROVIDER"
  printf 'Context : %s\n' "$(kubectl config current-context 2>/dev/null || echo 'none')"
  if [[ -f "$repo_dir/output/images.env" ]]; then
    printf 'Images  : %s\n' "$repo_dir/output/images.env"
  fi
  printf '\nNodes:\n'
  kubectl get nodes -o wide || true
  printf '\nPods & PVCs (namespace: skl-platform):\n'
  kubectl -n skl-platform get pods,pvc || true
  printf '============================================================\n'
}

run_check() {
  skl_require_cmds "$TAG" kubectl
  local failed=0

  printf '================ Cloud Pre-Deploy Check (%s) ================\n' "$PROVIDER"

  if [[ -f "$repo_dir/output/images.env" ]]; then
    printf '[PASS] Unified image env exists: output/images.env\n'
    if "$PROVIDER_DIR/push.sh" --verify-only; then
      printf '[PASS] All 3 container images verified in remote registry\n'
    else
      printf '[FAIL] Remote registry image verification failed\n'
      failed=1
    fi
  else
    printf '[FAIL] Missing output/images.env (run: make cloud-push)\n'
    failed=1
  fi

  local ctx
  ctx=$(kubectl config current-context 2>/dev/null || true)
  if [[ -n "$ctx" ]] && kubectl cluster-info >/dev/null 2>&1; then
    printf '[PASS] Kubernetes API reachable (context: %s)\n' "$ctx"
  else
    printf '[FAIL] Kubernetes cluster unreachable (run: ./scripts/cloud.sh up --trial)\n'
    failed=1
  fi

  local ready_nodes
  ready_nodes=$(kubectl get nodes --no-headers 2>/dev/null | awk '$2=="Ready"{c++} END{print c+0}')
  if ((ready_nodes >= 3)); then
    printf '[PASS] Worker nodes Ready: %d (>= 3 required)\n' "$ready_nodes"
  else
    printf '[FAIL] Worker nodes Ready: %d (need >= 3)\n' "$ready_nodes"
    failed=1
  fi

  local default_sc
  default_sc=$(kubectl get storageclass --no-headers 2>/dev/null | awk '$1 ~ /\(default\)/ || $2 ~ /\(default\)/ {print $1}' | head -n 1)
  if [[ -n "$default_sc" ]]; then
    printf '[PASS] Default StorageClass configured: %s\n' "$default_sc"
  else
    printf '[FAIL] No default StorageClass found\n'
    failed=1
  fi

  if kubectl get namespace skl-platform >/dev/null 2>&1; then
    local running_pods
    running_pods=$(kubectl -n skl-platform get pods --no-headers 2>/dev/null | awk '$3=="Running"{c++} END{print c+0}')
    printf '[INFO] Namespace skl-platform exists (%d Running pods)\n' "$running_pods"
  else
    printf '[INFO] Namespace skl-platform not deployed yet (next: make cloud-deploy)\n'
  fi

  printf '=============================================================\n'
  return "$failed"
}

case "$ACTION" in
  status) show_status ;;
  check)  run_check ;;
  deploy) exec "$repo_dir/scripts/kubernetes/deploy.sh" --auto-secrets --wait "$@" ;;
  push)   exec "$PROVIDER_DIR/push.sh" "$@" ;;
  up)     exec "$PROVIDER_DIR/up.sh" "$@" ;;
  pause)  exec "$PROVIDER_DIR/scale.sh" pause "$@" ;;
  resume) exec "$PROVIDER_DIR/scale.sh" resume "$@" ;;
  access)
    [[ -x "$PROVIDER_DIR/access.sh" ]] || skl_die "$TAG" "Provider '${PROVIDER}' does not implement access.sh"
    exec "$PROVIDER_DIR/access.sh" "$@"
    ;;
  join)
    [[ -x "$PROVIDER_DIR/join.sh" ]] || skl_die "$TAG" "Provider '${PROVIDER}' does not implement join.sh"
    exec "$PROVIDER_DIR/join.sh" "$@"
    ;;
  down)   exec "$PROVIDER_DIR/down.sh" "$@" ;;
  *)
    skl_die "$TAG" "Unknown action '${ACTION}' (expected: push, up, check, join, deploy, pause, resume, access, status, down)"
    ;;
esac
