#!/usr/bin/env bash
# Part 2: Iceberg partition layout experiment (year vs year + 32 work-ID buckets).
# Runs one warm-up pair, then REPS measured pairs, alternating the variants so cluster drift
# affects both equally (docs/guides/run-experiments.md: warm-up recorded separately, >= 3 measured runs).
# Run experiments/partitioning/prepare_05gb.sh first (it writes output/kubernetes/cohort-05gb.env).
#
# Usage: experiments/partitioning/run.sh [dataset_id]
#        REPS=3 FILTER_YEAR=2023 DRY_RUN=true experiments/partitioning/run.sh
#        SUMMARIZE=true ...   # also builds output/report/partitioning-<prefix>/ (needs MinIO access)
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
skl_load_images_env || true
# shellcheck disable=SC1091
[[ -f "$repo_dir/output/kubernetes/cohort-05gb.env" ]] && source "$repo_dir/output/kubernetes/cohort-05gb.env"

NAMESPACE=${SKL_KUBERNETES_NAMESPACE:-skl-platform}
DATASET_ID=${SKL_DATASET_ID:-${1:-}}
SILVER_NAMESPACE=${SKL_SILVER_NAMESPACE:-silver_05gb}
FILTER_YEAR=${FILTER_YEAR:-2023}
TRINO_REPS=${TRINO_REPS:-3}
REPS=${REPS:-3}
PREFIX=${PREFIX:-"part-$(date -u +%m%d%H%M)"}
DRY_RUN=${DRY_RUN:-false}
SUMMARIZE=${SUMMARIZE:-false}
JOB_TIMEOUT=${JOB_TIMEOUT:-3600}

if [[ -z "$DATASET_ID" ]]; then
  echo "Usage: SKL_DATASET_ID=<dataset_id> $0 [dataset_id]" >&2
  echo "Tip:   Prepare the 5 GB cohort first: experiments/partitioning/prepare_05gb.sh" >&2
  exit 1
fi

PYTHON_BIN="$repo_dir/.venv/bin/python"
[[ -x "$PYTHON_BIN" ]] || PYTHON_BIN=$(command -v python3 || command -v python)

measured=()

run_variant() { # <kind: w|rN> <variant>
  local kind=$1 variant=$2
  local job_id="${PREFIX}-${kind}-${variant//_/-}"
  local cmd=(
    "$PYTHON_BIN" "$repo_dir/scripts/kubernetes/submit.py"
    "$job_id" benchmark partitioning "$variant" "$DATASET_ID" "$job_id"
    -- --silver-namespace "$SILVER_NAMESPACE" --year "$FILTER_YEAR" --trino-repetitions "$TRINO_REPS"
  )
  if [[ "$DRY_RUN" == true ]]; then
    printf '[dry-run] %s\n' "${cmd[*]}"
  else
    "${cmd[@]}"
    kubectl -n "$NAMESPACE" wait --for=condition=complete "job/${job_id}" --timeout="${JOB_TIMEOUT}s"
  fi
  [[ "$kind" == w ]] || measured+=("$job_id")
}

for variant in year year_bucket; do run_variant w "$variant"; done
for ((rep = 1; rep <= REPS; rep++)); do
  for variant in year year_bucket; do run_variant "r$rep" "$variant"; done
done

printf 'Measured run IDs: %s\n' "${measured[*]}"
if [[ "$SUMMARIZE" == true && "$DRY_RUN" != true ]]; then
  "$PYTHON_BIN" "$repo_dir/experiments/summarize.py" \
    --output "$repo_dir/output/report/partitioning-$PREFIX" "${measured[@]}"
else
  echo "Summarize with: python experiments/summarize.py --output output/report/partitioning-$PREFIX ${measured[*]}"
fi
