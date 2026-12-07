#!/usr/bin/env bash
# Starter runner for Part 3 (Spark Join Strategy Optimization).
# Intentionally minimal scaffold — Member 3 extends this with multi-trial loops,
# warm-up separation, execution plan diffing, and summary generation.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
skl_load_images_env || true

NAMESPACE=${SKL_KUBERNETES_NAMESPACE:-skl-platform}
DATASET_ID=${SKL_DATASET_ID:-${1:-}}
SILVER_NAMESPACE=${SKL_SILVER_NAMESPACE:-silver}
PARTITIONS=${SKL_SHUFFLE_PARTITIONS:-200}
PREFIX=${PREFIX:-"join-$(date -u +%m%d%H%M)"}
DRY_RUN=${DRY_RUN:-false}

if [[ -z "$DATASET_ID" ]]; then
  echo "Usage: SKL_DATASET_ID=<dataset_id> $0 [dataset_id]" >&2
  exit 1
fi

PYTHON_BIN="$repo_dir/.venv/bin/python"
[[ -x "$PYTHON_BIN" ]] || PYTHON_BIN=$(command -v python3 || command -v python)

# TODO(member-3): Add warm-up + >=3 interleaved repetitions and capture EXPLAIN FORMATTED diffs.
for variant in sort_merge broadcast repartition; do
  job_id="${PREFIX}-${variant//_/-}"
  cmd=(
    "$PYTHON_BIN" "$repo_dir/scripts/kubernetes/submit.py"
    "$job_id" benchmark join_strategy "$variant" "$DATASET_ID" "$job_id"
    -- --silver-namespace "$SILVER_NAMESPACE" --partitions "$PARTITIONS"
  )
  if [[ "$DRY_RUN" == true ]]; then
    printf '[dry-run] %s\n' "${cmd[*]}"
  else
    "${cmd[@]}"
    kubectl -n "$NAMESPACE" wait --for=condition=complete "job/${job_id}" --timeout=60m
  fi
done

# TODO(member-3): Aggregate run IDs with experiments/summarize.py and analyze shuffle/spill metrics.
