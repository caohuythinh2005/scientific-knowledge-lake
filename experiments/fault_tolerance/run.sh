#!/usr/bin/env bash
# Reproducible runner for Experiment 5: Executor Loss and Fault-Tolerance Recovery.
# Runs paired (baseline, executor_loss) trials sequentially under identical Spark
# resources and pinned Iceberg snapshots, then optionally summarizes evidence.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

NAMESPACE=${SKL_KUBERNETES_NAMESPACE:-skl-platform}
DATASET_ID=${SKL_DATASET_ID:-}
SILVER_NAMESPACE=${SKL_SILVER_NAMESPACE:-silver}
TRIALS=${TRIALS:-3}
PREFIX=${PREFIX:-"ft-$(date -u +%m%d%H%M)"}
PARTITIONS=${SKL_SHUFFLE_PARTITIONS:-200}
EXECUTORS=${SKL_EXECUTORS:-2}
TIMEOUT=${JOB_TIMEOUT:-90m}
SUMMARIZE=false
SUMMARY_OUT=${SUMMARY_OUT:-"$repo_dir/output/report/fault_tolerance"}
DRY_RUN=false

usage() {
  cat <<'EOF'
Usage: experiments/fault_tolerance/run.sh --dataset DATASET_ID [OPTIONS]

Run paired fault-tolerance trials (baseline + executor_loss) on Kubernetes.
Each executor_loss run pins the exact same Silver snapshots and Spark config as
its paired baseline, injects a single executor pod kill mid-shuffle, and verifies
executor removal telemetry plus exact output count & checksum equality.

Options:
  --dataset ID           Bronze cohort dataset ID (or set SKL_DATASET_ID)
  --silver-namespace NS  Silver Iceberg namespace (default: silver)
  --trials N             Number of measured (baseline, executor_loss) pairs (default: 3)
  --prefix NAME          Short job prefix, <= 24 chars (default: ft-MMDDHHMM)
  --executors N          Spark executor count, must be >= 2 (default: 2)
  --partitions N         Spark shuffle partitions (default: 200)
  --timeout DURATION     kubectl wait timeout per Job (default: 90m)
  --summarize            Run experiments/summarize.py after trials complete
  --summary-out DIR      Output directory for summary CSV/charts
  --dry-run              Print planned Jobs without submitting to Kubernetes
  -h, --help             Show this help message
EOF
}

log() {
  printf '[exp-fault] %s\n' "$*"
}

die() {
  printf '[exp-fault] ERROR: %s\n' "$*" >&2
  exit 1
}

while (($# > 0)); do
  case "$1" in
    --dataset)
      (($# >= 2)) || die "--dataset requires a value"
      DATASET_ID=$2
      shift
      ;;
    --silver-namespace)
      (($# >= 2)) || die "--silver-namespace requires a value"
      SILVER_NAMESPACE=$2
      shift
      ;;
    --trials)
      (($# >= 2)) || die "--trials requires a value"
      TRIALS=$2
      shift
      ;;
    --prefix)
      (($# >= 2)) || die "--prefix requires a value"
      PREFIX=$2
      shift
      ;;
    --executors)
      (($# >= 2)) || die "--executors requires a value"
      EXECUTORS=$2
      shift
      ;;
    --partitions)
      (($# >= 2)) || die "--partitions requires a value"
      PARTITIONS=$2
      shift
      ;;
    --timeout)
      (($# >= 2)) || die "--timeout requires a value"
      TIMEOUT=$2
      shift
      ;;
    --summarize) SUMMARIZE=true ;;
    --summary-out)
      (($# >= 2)) || die "--summary-out requires a value"
      SUMMARY_OUT=$2
      shift
      ;;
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

[[ -n "$DATASET_ID" ]] || die "Pass --dataset <dataset_id> (or export SKL_DATASET_ID)."
((EXECUTORS >= 2)) || die "Fault tolerance requires --executors >= 2 (got: $EXECUTORS)."
((TRIALS >= 1)) || die "--trials must be >= 1 (got: $TRIALS)."
if ((${#PREFIX} > 24)); then
  die "--prefix must be <= 24 characters to fit Kubernetes Job naming limits."
fi

PYTHON_BIN="$repo_dir/.venv/bin/python"
[[ -x "$PYTHON_BIN" ]] || PYTHON_BIN=$(command -v python3 || command -v python)

skl_load_images_env || true

export SKL_EXECUTORS="$EXECUTORS"
export SKL_SHUFFLE_PARTITIONS="$PARTITIONS"

run_ids=()

for trial in $(seq -w 1 "$TRIALS"); do
  base_id="${PREFIX}-base-${trial}"
  loss_id="${PREFIX}-loss-${trial}"
  run_ids+=("$base_id" "$loss_id")

  if [[ "$DRY_RUN" == true ]]; then
    log "[dry-run] Trial $trial baseline : SKL_EXECUTORS=$EXECUTORS SKL_SHUFFLE_PARTITIONS=$PARTITIONS $PYTHON_BIN scripts/kubernetes/submit.py $base_id benchmark fault_tolerance baseline $DATASET_ID $base_id -- --silver-namespace $SILVER_NAMESPACE --partitions $PARTITIONS"
    log "[dry-run] Trial $trial loss     : SKL_EXECUTORS=$EXECUTORS SKL_SHUFFLE_PARTITIONS=$PARTITIONS $PYTHON_BIN scripts/kubernetes/submit.py $loss_id benchmark fault_tolerance executor_loss $DATASET_ID $loss_id -- --silver-namespace $SILVER_NAMESPACE --partitions $PARTITIONS --baseline-id $base_id"
    continue
  fi

  command -v kubectl >/dev/null 2>&1 || die "kubectl is not installed."

  log "Trial $trial/$TRIALS — submitting baseline ($base_id)..."
  "$PYTHON_BIN" "$repo_dir/scripts/kubernetes/submit.py" "$base_id" benchmark \
    fault_tolerance baseline "$DATASET_ID" "$base_id" -- \
    --silver-namespace "$SILVER_NAMESPACE" \
    --partitions "$PARTITIONS"
  kubectl -n "$NAMESPACE" wait --for=condition=complete "job/${base_id}" --timeout="$TIMEOUT"

  log "Trial $trial/$TRIALS — submitting executor_loss ($loss_id, baseline: $base_id)..."
  "$PYTHON_BIN" "$repo_dir/scripts/kubernetes/submit.py" "$loss_id" benchmark \
    fault_tolerance executor_loss "$DATASET_ID" "$loss_id" -- \
    --silver-namespace "$SILVER_NAMESPACE" \
    --partitions "$PARTITIONS" \
    --baseline-id "$base_id"
  kubectl -n "$NAMESPACE" wait --for=condition=complete "job/${loss_id}" --timeout="$TIMEOUT"
done

if [[ "$DRY_RUN" == true ]]; then
  log "[dry-run] Planned run IDs: ${run_ids[*]}"
  exit 0
fi

mkdir -p "$repo_dir/output/experiments"
run_record="$repo_dir/output/experiments/${PREFIX}_fault_tolerance_runs.txt"
printf '%s\n' "${run_ids[@]}" >"$run_record"
log "Recorded completed run IDs to $run_record"

if [[ "$SUMMARIZE" == true ]]; then
  log "Summarizing evidence into $SUMMARY_OUT..."
  "$PYTHON_BIN" "$repo_dir/experiments/summarize.py" --output "$SUMMARY_OUT" "${run_ids[@]}"
else
  printf '\nTo generate summary tables and plots once S3 evidence access is configured:\n'
  printf '  python experiments/summarize.py --output %s %s\n' "$SUMMARY_OUT" "${run_ids[*]}"
fi
