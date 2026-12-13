#!/usr/bin/env bash
# Part 3: data skew mitigation (no mitigation vs AQE skew splitting vs key salting).
# Each Job warms Spark up before timing. REPS measured rounds in rotating order.
#
# Usage: SKL_SILVER_NAMESPACE=silver_05gb experiments/skew_mitigation/run.sh <dataset_id>
#        SKEW_THRESHOLD=1m SKEW_FACTOR=2 ADVISORY_SIZE=1m ... run.sh <dataset_id>
#        Other settings (REPS, PREFIX, DRY_RUN, SUMMARIZE, ...): see experiments/lib/trials.sh
#
# WORKLOAD=institutions (default) joins each work with its institution record.
# WORKLOAD=peers compares each work with a sample of works from the same institution, where one
# dominant institution holds most of the cost. PEER_SAMPLE=64 (default) keeps 1 in 64 works as
# peers; the cost grows with the square of the data, so raise it for larger cohorts.
# Peers adds three variants. salted_hot salts only the institutions holding at least 1% of the
# links instead of copying the peers of every institution once per salt. broadcast_hot joins the
# peers of those institutions by broadcast and the others by sort-merge. aqe_raw is aqe with
# uncompressed shuffle files, to test whether compression hides the skew from AQE.
# VARIANTS="sort_merge salted" runs a subset, in that order.
#
# Tuning (unset = Spark/benchmark defaults; needs an image built from this version of src/):
#   SKEW_THRESHOLD  aqe, aqe_raw: minimum size of a skewed partition (Spark default 256m)
#   SKEW_FACTOR     aqe, aqe_raw: multiple of the median partition size (Spark default 5)
#   ADVISORY_SIZE   aqe, aqe_raw: target size of the pieces a skewed partition is split into
#                   (default 64m)
#   SALT_BUCKETS    salted, salted_hot: number of salt values (default 16)
# Use one tuning per PREFIX: experiments/summarize.py groups runs by variant, not by tuning.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=experiments/lib/trials.sh
source "$repo_dir/experiments/lib/trials.sh"

trial_options() { # <variant>
  OPTIONS=()
  [[ "$WORKLOAD" != peers || -z "${PEER_SAMPLE:-}" ]] || OPTIONS+=(--peer-sample "$PEER_SAMPLE")
  case "$1" in
    aqe | aqe_raw)
      [[ -z "${SKEW_THRESHOLD:-}" ]] || OPTIONS+=(--skew-threshold "$SKEW_THRESHOLD")
      [[ -z "${SKEW_FACTOR:-}" ]] || OPTIONS+=(--skew-factor "$SKEW_FACTOR")
      [[ -z "${ADVISORY_SIZE:-}" ]] || OPTIONS+=(--advisory-size "$ADVISORY_SIZE")
      ;;
    salted | salted_hot)
      [[ -z "${SALT_BUCKETS:-}" ]] || OPTIONS+=(--salt-buckets "$SALT_BUCKETS")
      ;;
  esac
}

WORKLOAD=${WORKLOAD:-institutions}
case "$WORKLOAD" in
  institutions)
    suite=skew_mitigation
    allowed=(sort_merge aqe salted)
    ;;
  peers)
    suite=skew_peers
    allowed=(sort_merge aqe aqe_raw salted salted_hot broadcast_hot)
    ;;
  *) skl_die exp-skew "WORKLOAD must be institutions or peers (got: $WORKLOAD)" ;;
esac
read -r -a variants <<<"${VARIANTS:-${allowed[*]}}"
((${#variants[@]} > 0)) || skl_die exp-skew "VARIANTS is empty"
for variant in "${variants[@]}"; do
  [[ " ${allowed[*]} " == *" $variant "* ]] \
    || skl_die exp-skew "Variant '$variant' is not one of: ${allowed[*]}"
done
trials_init "$suite" skew "${1:-}"
run_variants "${variants[@]}"
trials_finish
