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
# Peers adds the variant salted_hot, which salts only the institutions holding at least 1% of the
# links instead of copying the peers of every institution once per salt.
#
# Tuning (unset = Spark/benchmark defaults; needs an image built from this version of src/):
#   SKEW_THRESHOLD  aqe: minimum size of a skewed partition (Spark default 256m)
#   SKEW_FACTOR     aqe: multiple of the median partition size (Spark default 5)
#   ADVISORY_SIZE   aqe: target size of the pieces a skewed partition is split into (default 64m)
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
    aqe)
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
    trials_init skew_mitigation skew "${1:-}"
    run_variants sort_merge aqe salted
    ;;
  peers)
    trials_init skew_peers skew "${1:-}"
    run_variants sort_merge aqe salted salted_hot
    ;;
  *) skl_die exp-skew "WORKLOAD must be institutions or peers (got: $WORKLOAD)" ;;
esac
trials_finish
