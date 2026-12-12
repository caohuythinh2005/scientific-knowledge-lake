#!/usr/bin/env bash
# Shared trial runner for the Part 3 experiments (join_strategy, skew_mitigation, scale_out).
# Source it after scripts/lib/common.sh, then call trials_init, the run_* helpers, trials_finish.
#
# Environment (all optional except the dataset):
#   SKL_DATASET_ID          Bronze cohort ID (or pass it as the first script argument)
#   SKL_SILVER_NAMESPACE    Silver Iceberg namespace (default: silver)
#   SKL_SHUFFLE_PARTITIONS  Spark shuffle partitions (default: 200)
#   SKL_EXECUTORS           Executors per run; scale_out uses EXECUTOR_COUNTS instead (default: 2)
#   REPS                    Measured repetitions per case (default: 3)
#   WARMUP_RUNS             Untimed runs of the query inside each Job before the timed one, so that
#                           JVM start-up is not measured (default: 2). 0 times a cold JVM, after one
#                           discarded Job per case. Never compare results across values.
#   PREFIX                  Job name prefix. Re-run with the same PREFIX *and the same settings* to
#                           resume after a disconnect: completed Jobs are kept, not repeated.
#   JOB_TIMEOUT             Seconds to wait for each Job (default: 5400)
#   API_RETRIES             Attempts to reach the Kubernetes API before giving up (default: 15)
#   DRY_RUN=true            Print the Jobs without contacting the cluster
#   SUMMARIZE=true          Run experiments/summarize.py at the end (needs S3 access to evidence)

trials_init() { # <suite> <prefix stem> [dataset_id]
  SUITE=$1
  TAG="exp-$2"
  DATASET_ID=${3:-${SKL_DATASET_ID:-}}
  NAMESPACE=skl-platform # fixed in scripts/kubernetes/submit.py
  SILVER_NAMESPACE=${SKL_SILVER_NAMESPACE:-silver}
  PARTITIONS=${SKL_SHUFFLE_PARTITIONS:-200}
  EXECUTORS=${SKL_EXECUTORS:-2}
  REPS=${REPS:-3}
  WARMUP_RUNS=${WARMUP_RUNS:-2}
  PREFIX=${PREFIX:-"$2-$(date -u +%m%d%H%M)"}
  JOB_TIMEOUT=${JOB_TIMEOUT:-5400}
  POLL_SECONDS=${POLL_SECONDS:-10}
  API_RETRIES=${API_RETRIES:-15}
  DRY_RUN=${DRY_RUN:-false}
  SUMMARIZE=${SUMMARIZE:-false}
  MEASURED_RUNS=()

  [[ "$REPS" =~ ^[1-9][0-9]*$ ]] || skl_die "$TAG" "REPS must be a positive integer (got: $REPS)"
  [[ "$WARMUP_RUNS" =~ ^[0-9]+$ ]] || skl_die "$TAG" "WARMUP_RUNS must be 0 or more (got: $WARMUP_RUNS)"

  PYTHON_BIN="$repo_dir/.venv/bin/python"
  [[ -x "$PYTHON_BIN" ]] || PYTHON_BIN=$(command -v python3 || command -v python)
  skl_load_images_env || true
  [[ "$DRY_RUN" == true ]] && return 0

  skl_require_cmds "$TAG" kubectl
  [[ -n "${SKL_SPARK_IMAGE:-}" ]] \
    || skl_die "$TAG" "SKL_SPARK_IMAGE is not set. Run ./scripts/cloud.sh join --project <ID> first."
  local ready
  ready=$(retry_api ready_nodes) || skl_die "$TAG" "Cannot reach the Kubernetes API."
  ((ready > 0)) || skl_die "$TAG" "The cluster has no Ready nodes. Run: make cloud-resume"
}

# Run a kubectl query until it succeeds, so one dropped connection does not end a long experiment.
retry_api() { # <function> [args...]
  local try out
  for ((try = 1; try <= API_RETRIES; try++)); do
    if out=$("$@"); then
      printf '%s\n' "$out"
      return 0
    fi
    sleep "$POLL_SECONDS"
  done
  return 1
}

ready_nodes() {
  kubectl get nodes --no-headers 2>/dev/null | awk '$2 == "Ready" {n++} END {print n + 0}'
}

require_dataset() {
  [[ -n "$DATASET_ID" ]] || skl_die "$TAG" "Pass a dataset ID as the first argument or set SKL_DATASET_ID."
}

# Print absent, running, complete or failed. Returns non-zero when the API did not answer, so a
# dropped connection is never mistaken for a missing Job.
job_state() { # <job>
  local out
  out=$(kubectl -n "$NAMESPACE" get job "$1" --ignore-not-found \
    -o jsonpath='{.metadata.name}|{.status.conditions[?(@.status=="True")].type}' 2>/dev/null) || return 1
  case "$out" in
    "") echo absent ;;
    *Failed*) echo failed ;;
    *Complete*) echo complete ;;
    *) echo running ;;
  esac
}

wait_job() { # <job>
  local job=$1 state deadline=$((SECONDS + JOB_TIMEOUT))
  while ((SECONDS < deadline)); do
    state=$(job_state "$job") || state=unreachable
    case "$state" in
      complete)
        skl_log "$TAG" "job/$job completed"
        return 0
        ;;
      failed)
        kubectl -n "$NAMESPACE" logs "job/$job" --tail=40 >&2 || true
        skl_die "$TAG" "job/$job failed (last log lines above). Fix the cause and use a new PREFIX."
        ;;
      absent) skl_die "$TAG" "job/$job no longer exists." ;;
    esac
    sleep "$POLL_SECONDS"
  done
  skl_die "$TAG" "job/$job did not finish within ${JOB_TIMEOUT}s. It may still be running; re-run with PREFIX=$PREFIX to keep waiting."
}

# Submit one benchmark Job and wait for it; reuse it when an earlier attempt already started it.
run_trial() { # <job> <executors> <variant> <dataset> <silver namespace> [benchmark options...]
  local job=$1 executors=$2 variant=$3 dataset=$4 silver=$5
  shift 5
  [[ "$job" =~ ^[a-z][a-z0-9-]{0,35}[a-z0-9]$ ]] \
    || skl_die "$TAG" "Invalid Job name '$job' (lowercase, at most 37 characters). Use a shorter PREFIX."
  local cmd=(
    env "SKL_EXECUTORS=$executors" "SKL_SHUFFLE_PARTITIONS=$PARTITIONS"
    "$PYTHON_BIN" "$repo_dir/scripts/kubernetes/submit.py"
    "$job" benchmark "$SUITE" "$variant" "$dataset" "$job"
    -- --silver-namespace "$silver" --partitions "$PARTITIONS"
    --warmup-runs "$WARMUP_RUNS" "$@"
  )
  if [[ "$DRY_RUN" == true ]]; then
    printf '[dry-run] %s\n' "${cmd[*]}"
    return 0
  fi
  local state try
  state=$(retry_api job_state "$job") \
    || skl_die "$TAG" "Cannot reach the Kubernetes API. Re-run with PREFIX=$PREFIX."
  case "$state" in
    absent)
      # The connection can drop after the server accepted the Job, so look before submitting again.
      for try in 1 2 3; do
        "${cmd[@]}" && break
        skl_warn "$TAG" "Submitting job/$job failed (attempt $try); checking whether it was created"
        sleep "$POLL_SECONDS"
        state=$(retry_api job_state "$job") \
          || skl_die "$TAG" "Cannot reach the Kubernetes API. Re-run with PREFIX=$PREFIX."
        [[ "$state" == absent ]] || break
        ((try < 3)) || skl_die "$TAG" "Could not submit job/$job."
      done
      state=running
      ;;
    complete) skl_log "$TAG" "job/$job already completed; keeping its result" ;;
    running) skl_log "$TAG" "job/$job is already running; waiting for it" ;;
    failed) skl_die "$TAG" "job/$job failed earlier. Run IDs cannot be reused; choose a new PREFIX." ;;
  esac
  [[ "$state" == complete ]] || wait_job "$job"
}

# Print the arguments rotated left by n, one per line, so each repetition starts with another case.
rotate() { # <n> <item...>
  local n=$1
  shift
  n=$((n % $#))
  printf '%s\n' "${@:n+1}" "${@:1:n}"
}

# Extra benchmark options for one variant, set in OPTIONS. Scripts may override this.
trial_options() { # <variant>
  OPTIONS=()
}

# REPS measured rounds over the variants in rotating order.
run_variants() { # <variant...>
  local variant rep order
  require_dataset
  if ((WARMUP_RUNS == 0)); then
    for variant in "$@"; do
      trial_options "$variant"
      run_trial "$PREFIX-w-${variant//_/-}" "$EXECUTORS" "$variant" "$DATASET_ID" \
        "$SILVER_NAMESPACE" "${OPTIONS[@]}"
    done
  fi
  for ((rep = 1; rep <= REPS; rep++)); do
    mapfile -t order < <(rotate $((rep - 1)) "$@")
    for variant in "${order[@]}"; do
      trial_options "$variant"
      run_trial "$PREFIX-r$rep-${variant//_/-}" "$EXECUTORS" "$variant" "$DATASET_ID" \
        "$SILVER_NAMESPACE" "${OPTIONS[@]}"
      MEASURED_RUNS+=("$PREFIX-r$rep-${variant//_/-}")
    done
  done
}

trials_finish() {
  printf 'Measured run IDs: %s\n' "${MEASURED_RUNS[*]}"
  [[ "$DRY_RUN" == true ]] && return 0
  mkdir -p "$repo_dir/output/experiments"
  printf '%s\n' "${MEASURED_RUNS[@]}" >"$repo_dir/output/experiments/${PREFIX}_${SUITE}_runs.txt"
  local report="output/report/$PREFIX"
  if [[ "$SUMMARIZE" == true ]]; then
    "$PYTHON_BIN" "$repo_dir/experiments/summarize.py" --output "$repo_dir/$report" "${MEASURED_RUNS[@]}"
  else
    echo "Summarize with: python experiments/summarize.py --output $report ${MEASURED_RUNS[*]}"
  fi
}
