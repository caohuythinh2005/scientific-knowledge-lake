#!/usr/bin/env bash
# Part 3: scale-out matrix (data size x executor count) for the representative join.
# Each Job warms Spark up before timing. REPS measured rounds; executor counts rotate between rounds.
#
# Usage: SKL_SILVER_NAMESPACE=silver_05gb experiments/scale_out/run.sh <dataset_id>     # one cohort
#        COHORTS="05gb:<dataset_id>:silver_05gb 20gb:<dataset_id>:silver_20gb" experiments/scale_out/run.sh
#        EXECUTOR_COUNTS="1 2 4" (default) ...
#        Other settings (REPS, PREFIX, DRY_RUN, SUMMARIZE, ...): see experiments/lib/trials.sh
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=experiments/lib/trials.sh
source "$repo_dir/experiments/lib/trials.sh"

trials_init scale_out scale "${1:-}"

read -r -a executor_counts <<<"${EXECUTOR_COUNTS:-1 2 4}"
if [[ -n "${COHORTS:-}" ]]; then
  read -r -a cohorts <<<"$COHORTS"
else
  require_dataset
  cohorts=("main:$DATASET_ID:$SILVER_NAMESPACE")
fi

# Check every entry before the first Job, so a typo does not surface hours into the matrix.
for cohort in "${cohorts[@]}"; do
  [[ "$cohort" =~ ^[a-z0-9]+:[^:]+:[a-z0-9_]+$ ]] \
    || skl_die "$TAG" "Invalid COHORTS entry '$cohort' (expected label:dataset_id:silver_namespace)"
done
for executors in "${executor_counts[@]}"; do
  [[ "$executors" =~ ^[1-9][0-9]*$ ]] || skl_die "$TAG" "Invalid EXECUTOR_COUNTS entry '$executors'"
done

if ((WARMUP_RUNS == 0)); then
  for cohort in "${cohorts[@]}"; do
    IFS=: read -r label dataset silver <<<"$cohort"
    run_trial "$PREFIX-w-$label" "${executor_counts[-1]}" sort_merge "$dataset" "$silver"
  done
fi

for ((rep = 1; rep <= REPS; rep++)); do
  mapfile -t order < <(rotate $((rep - 1)) "${executor_counts[@]}")
  for cohort in "${cohorts[@]}"; do
    IFS=: read -r label dataset silver <<<"$cohort"
    for executors in "${order[@]}"; do
      run_trial "$PREFIX-r$rep-$label-e$executors" "$executors" sort_merge "$dataset" "$silver"
      MEASURED_RUNS+=("$PREFIX-r$rep-$label-e$executors")
    done
  done
done
trials_finish
