#!/usr/bin/env bash
# Starter runner for Part 2 (Data Model, 5 GB cohort & Iceberg Partitioning).
# Intentionally minimal scaffold — Member 2 extends this with full 5 GB ETL
# preparation, multi-trial loops, Trino latency probes, and layout analysis.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
skl_load_images_env || true

NAMESPACE=${SKL_KUBERNETES_NAMESPACE:-skl-platform}
DATASET_ID=${SKL_DATASET_ID:-${1:-}}
SILVER_NAMESPACE=${SKL_SILVER_NAMESPACE:-silver_05gb}
FILTER_YEAR=${FILTER_YEAR:-2023}
TRINO_REPS=${TRINO_REPS:-3}
PREFIX=${PREFIX:-"part-$(date -u +%m%d%H%M)"}
DRY_RUN=${DRY_RUN:-false}

if [[ -z "$DATASET_ID" ]]; then
  echo "Usage: SKL_DATASET_ID=<dataset_id> $0 [dataset_id]" >&2
  echo "Tip:   Prepare the 5 GB cohort first via: skl plan output/scale05.lock.json --recipe configs/scale/05gb.json" >&2
  exit 1
fi

PYTHON_BIN="$repo_dir/.venv/bin/python"
[[ -x "$PYTHON_BIN" ]] || PYTHON_BIN=$(command -v python3 || command -v python)

# TODO(member-2): Automate 5 GB cohort lock -> ingest -> Silver/Gold ETL pipeline
#                 and validate Iceberg file counts (<32 MiB) & Superset datasets.
for variant in year year_bucket; do
  job_id="${PREFIX}-${variant//_/-}"
  cmd=(
    "$PYTHON_BIN" "$repo_dir/scripts/kubernetes/submit.py"
    "$job_id" benchmark partitioning "$variant" "$DATASET_ID" "$job_id"
    -- --silver-namespace "$SILVER_NAMESPACE" --year "$FILTER_YEAR" --trino-repetitions "$TRINO_REPS"
  )
  if [[ "$DRY_RUN" == true ]]; then
    printf '[dry-run] %s\n' "${cmd[*]}"
  else
    "${cmd[@]}"
    kubectl -n "$NAMESPACE" wait --for=condition=complete "job/${job_id}" --timeout=60m
  fi
done

# TODO(member-2): Run experiments/summarize.py and document partitioning trade-offs in report.
