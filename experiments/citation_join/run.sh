#!/usr/bin/env bash
# Part 3: a join of two large tables. Every citation edge joins the works table twice (citing and
# cited side), and the query counts the citations between topics. Compares sort-merge, shuffled
# hash and broadcast joins. A broadcast that outgrows memory is recorded as failed, not retried.
#
# Usage: SKL_SILVER_NAMESPACE=silver_05gb experiments/citation_join/run.sh <dataset_id>
#        VARIANTS="sort_merge shuffle_hash" runs a subset, in order (default: all three).
#        Other settings (REPS, PREFIX, DRY_RUN, SUMMARIZE, ...): see experiments/lib/trials.sh
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=experiments/lib/trials.sh
source "$repo_dir/experiments/lib/trials.sh"

allowed=(sort_merge shuffle_hash broadcast)
read -r -a variants <<<"${VARIANTS:-${allowed[*]}}"
((${#variants[@]} > 0)) || skl_die exp-cite "VARIANTS is empty"
for variant in "${variants[@]}"; do
  [[ " ${allowed[*]} " == *" $variant "* ]] || skl_die exp-cite "Variant '$variant' is not one of: ${allowed[*]}"
done
trials_init citation_join cite "${1:-}"
run_variants "${variants[@]}"
trials_finish
