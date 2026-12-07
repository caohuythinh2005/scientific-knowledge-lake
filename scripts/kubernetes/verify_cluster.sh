#!/usr/bin/env bash
# End-to-end verification for Part 1 (Distributed Infra, Ingestion & Fault Tolerance)
# using a deterministic synthetic dataset before running full-scale OpenAlex cohorts.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

NAMESPACE=${SKL_KUBERNETES_NAMESPACE:-skl-platform}
RUN_PREFIX=${RUN_PREFIX:-"smoke-$(date -u +%H%M%S)"}
SYNTHETIC_WORKS=${SYNTHETIC_WORKS:-16000}
SYNTHETIC_SEED=${SYNTHETIC_SEED:-42}
SILVER_NAMESPACE=${SILVER_NAMESPACE:-silver}
GOLD_NAMESPACE=${GOLD_NAMESPACE:-gold}
WITH_FAULT_TEST=false
DRY_RUN=false

usage() {
  cat <<'EOF'
Usage: scripts/kubernetes/verify_cluster.sh [OPTIONS]

Validate distributed infrastructure, Bronze ingestion, Silver/Gold Spark jobs,
Trino serving, and (optionally) executor fault injection using synthetic data.

Options:
  --prefix NAME          Unique job prefix (default: smoke-HHMMSS)
  --works N              Synthetic works count to publish (default: 16000; 0 for tiny 5-work fixture)
  --seed N               Deterministic seed for synthetic generator (default: 42)
  --silver-namespace NS  Target Iceberg Silver namespace (default: silver)
  --gold-namespace NS    Target Iceberg Gold namespace (default: gold)
  --with-fault-test      Also run a 1-trial fault_tolerance baseline + executor_loss check
  --dry-run              Print commands without submitting Kubernetes Jobs
  -h, --help             Show this help message
EOF
}

log() {
  printf '[verify-k8s] %s\n' "$*"
}

die() {
  printf '[verify-k8s] ERROR: %s\n' "$*" >&2
  exit 1
}

while (($# > 0)); do
  case "$1" in
    --prefix)
      (($# >= 2)) || die "--prefix requires a value"
      RUN_PREFIX=$2
      shift
      ;;
    --works)
      (($# >= 2)) || die "--works requires a value"
      SYNTHETIC_WORKS=$2
      shift
      ;;
    --seed)
      (($# >= 2)) || die "--seed requires a value"
      SYNTHETIC_SEED=$2
      shift
      ;;
    --silver-namespace)
      (($# >= 2)) || die "--silver-namespace requires a value"
      SILVER_NAMESPACE=$2
      shift
      ;;
    --gold-namespace)
      (($# >= 2)) || die "--gold-namespace requires a value"
      GOLD_NAMESPACE=$2
      shift
      ;;
    --with-fault-test) WITH_FAULT_TEST=true ;;
    --dry-run) DRY_RUN=true ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      die "Unknown option: $1 (run with --help for usage)"
      ;;
  esac
  shift
done

PYTHON_BIN="$repo_dir/.venv/bin/python"
[[ -x "$PYTHON_BIN" ]] || PYTHON_BIN=$(command -v python3 || command -v python)

skl_load_images_env || true

bronze_job="${RUN_PREFIX}-bronze"
silver_job="${RUN_PREFIX}-silver"
gold_job="${RUN_PREFIX}-gold"

fixture_args=()
if ((SYNTHETIC_WORKS > 0)); then
  fixture_args=(-- --works "$SYNTHETIC_WORKS" --seed "$SYNTHETIC_SEED")
fi

if [[ "$DRY_RUN" == true ]]; then
  log "[dry-run] Namespace       : $NAMESPACE"
  log "[dry-run] Spark image     : ${SKL_SPARK_IMAGE:-skl/spark:dev}"
  log "[dry-run] 1. Check rollout status of postgres, minio, iceberg-rest, trino, superset"
  log "[dry-run] 2. $PYTHON_BIN scripts/kubernetes/submit.py $bronze_job publish-fixture ${fixture_args[*]}"
  log "[dry-run] 3. $PYTHON_BIN scripts/kubernetes/submit.py $silver_job silver <dataset> $silver_job -- --namespace $SILVER_NAMESPACE"
  log "[dry-run] 4. $PYTHON_BIN scripts/kubernetes/submit.py $gold_job gold <dataset> $gold_job -- --silver-namespace $SILVER_NAMESPACE --gold-namespace $GOLD_NAMESPACE"
  if [[ "$WITH_FAULT_TEST" == true ]]; then
    log "[dry-run] 5. experiments/fault_tolerance/run.sh --dataset <dataset> --silver-namespace $SILVER_NAMESPACE --trials 1 --prefix ${RUN_PREFIX}-ft"
  fi
  exit 0
fi

command -v kubectl >/dev/null 2>&1 || die "kubectl is not installed."

log "Checking platform health in namespace '$NAMESPACE'..."
kubectl -n "$NAMESPACE" rollout status statefulset/postgres --timeout=3m
kubectl -n "$NAMESPACE" rollout status statefulset/minio --timeout=5m
kubectl -n "$NAMESPACE" rollout status deployment/iceberg-rest --timeout=3m
kubectl -n "$NAMESPACE" rollout status deployment/trino-coordinator --timeout=3m
kubectl -n "$NAMESPACE" rollout status deployment/trino-worker --timeout=3m
kubectl -n "$NAMESPACE" rollout status deployment/superset --timeout=3m

log "Step 1/3: Publishing synthetic Bronze cohort (job: $bronze_job)..."
"$PYTHON_BIN" "$repo_dir/scripts/kubernetes/submit.py" "$bronze_job" publish-fixture "${fixture_args[@]}"
kubectl -n "$NAMESPACE" wait --for=condition=complete "job/${bronze_job}" --timeout=10m
dataset=$(kubectl -n "$NAMESPACE" logs "job/${bronze_job}" | tail -n 1 | tr -d '\r')
[[ -n "$dataset" ]] || die "Failed to read dataset ID from job/${bronze_job} logs."
log "Published Bronze dataset ID: $dataset"

log "Step 2/3: Running Silver normalization on Spark/K8s (job: $silver_job)..."
"$PYTHON_BIN" "$repo_dir/scripts/kubernetes/submit.py" "$silver_job" silver \
  "$dataset" "$silver_job" -- --namespace "$SILVER_NAMESPACE"
kubectl -n "$NAMESPACE" wait --for=condition=complete "job/${silver_job}" --timeout=20m

log "Step 3/3: Running Gold analytics on Spark/K8s (job: $gold_job)..."
"$PYTHON_BIN" "$repo_dir/scripts/kubernetes/submit.py" "$gold_job" gold \
  "$dataset" "$gold_job" -- \
  --silver-namespace "$SILVER_NAMESPACE" \
  --gold-namespace "$GOLD_NAMESPACE"
kubectl -n "$NAMESPACE" wait --for=condition=complete "job/${gold_job}" --timeout=20m

log "Checking Gold table row counts via Trino coordinator..."
kubectl -n "$NAMESPACE" exec deployment/trino-coordinator -- \
  trino --catalog iceberg --schema "$GOLD_NAMESPACE" --execute \
  "SELECT 'institution_output' AS mart, count(*) AS rows FROM institution_output UNION ALL SELECT 'institution_collaboration', count(*) FROM institution_collaboration UNION ALL SELECT 'topic_citation_edges', count(*) FROM topic_citation_edges"

if [[ "$WITH_FAULT_TEST" == true ]]; then
  log "Running 1-trial fault tolerance verification against dataset '$dataset'..."
  "$repo_dir/experiments/fault_tolerance/run.sh" \
    --dataset "$dataset" \
    --silver-namespace "$SILVER_NAMESPACE" \
    --trials 1 \
    --prefix "${RUN_PREFIX}-ft"
fi

mkdir -p "$repo_dir/output/kubernetes"
cat >"$repo_dir/output/kubernetes/last-dataset.env" <<EOF
# Recorded by scripts/kubernetes/verify_cluster.sh on $(date -u +%Y-%m-%dT%H:%M:%SZ)
export SKL_DATASET_ID="${dataset}"
export SKL_SILVER_NAMESPACE="${SILVER_NAMESPACE}"
export SKL_GOLD_NAMESPACE="${GOLD_NAMESPACE}"
EOF

printf '\n================ Cluster Verification Passed ================\n'
printf '  Dataset ID       : %s\n' "$dataset"
printf '  Silver namespace : %s\n' "$SILVER_NAMESPACE"
printf '  Gold namespace   : %s\n' "$GOLD_NAMESPACE"
printf '  Saved handoff env: %s\n' "$repo_dir/output/kubernetes/last-dataset.env"
printf '=============================================================\n'
