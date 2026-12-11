#!/usr/bin/env bash
# Part 3: Spark join strategies (sort-merge vs broadcast vs explicit repartition).
# Each Job warms Spark up before timing. REPS measured rounds in rotating order, so cluster drift
# does not favour one variant. Each run stores its EXPLAIN FORMATTED plans and metrics as evidence.
#
# Usage: SKL_SILVER_NAMESPACE=silver_05gb experiments/join_strategy/run.sh <dataset_id>
#        Other settings (REPS, PREFIX, DRY_RUN, SUMMARIZE, ...): see experiments/lib/trials.sh
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=experiments/lib/trials.sh
source "$repo_dir/experiments/lib/trials.sh"

trials_init join_strategy join "${1:-}"
run_variants sort_merge broadcast repartition
trials_finish
