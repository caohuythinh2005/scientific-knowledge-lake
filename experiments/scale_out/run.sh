#!/usr/bin/env bash
# Starter runner for Part 3 (Strong & Weak Scale-Out Experiments).
# Intentionally minimal scaffold — Member 3 extends this to sweep nested cohorts
# (05gb, 20gb, 40gb) across 1, 2, and 4 executors and compute speedup/efficiency.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
skl_load_images_env || true

NAMESPACE=${SKL_KUBERNETES_NAMESPACE:-skl-platform}
DATASET_ID=${SKL_DATASET_ID:-${1:-}}
SILVER_NAMESPACE=${SKL_SILVER_NAMESPACE:-silver}
EXECUTOR_COUNTS=${EXECUTOR_COUNTS:-"1 2 4"}
PREFIX=${PREFIX:-"scale-$(date -u +%m%d%H%M)"}
DRY_RUN=${DRY_RUN:-false}

if [[ -z "$DATASET_ID" ]]; then
  echo "Usage: SKL_DATASET_ID=<dataset_id> $0 [dataset_id]" >&2
  exit 1
fi

PYTHON_BIN="$repo_dir/.venv/bin/python"
[[ -x "$PYTHON_BIN" ]] || PYTHON_BIN=$(command -v python3 || command -v python)

# TODO(member-3): Expand into a full cohort (5/20/40 GB) x executor (1/2/4) matrix
#                 with repeated trials and strong/weak scaling charts via summarize.py.
for executors in $EXECUTOR_COUNTS; do
  job_id="${PREFIX}-e${executors}"
  cmd=(
    env "SKL_EXECUTORS=${executors}"
    "$PYTHON_BIN" "$repo_dir/scripts/kubernetes/submit.py"
    "$job_id" benchmark scale_out sort_merge "$DATASET_ID" "$job_id"
    -- --silver-namespace "$SILVER_NAMESPACE"
  )
  if [[ "$DRY_RUN" == true ]]; then
    printf '[dry-run] %s\n' "${cmd[*]}"
  else
    "${cmd[@]}"
    kubectl -n "$NAMESPACE" wait --for=condition=complete "job/${job_id}" --timeout=90m
  fi
done
