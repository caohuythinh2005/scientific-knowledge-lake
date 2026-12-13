#!/usr/bin/env bash
# Executor-loss recovery on OpenAlex cohorts: paired baseline and executor_loss Spark Jobs per
# trial, with the evidence of each run copied into the repository.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

tag=fault
cohort_dir=${SKL_COHORT_DIR:-"$repo_dir/configs/scale"}
results_dir=${SKL_FAULT_RESULTS_DIR:-"$repo_dir/experiments/fault_tolerance/results/openalex"}
poll_seconds=${SKL_KUBE_POLL_SECONDS:-10}
trials=3
executors=2
partitions=200
warmup_runs=2
timeout=5400
idle_seconds=180
wait_idle=true
dry_run=false
fetch_only=false
prefix=

usage() {
  cat <<'EOF'
Usage: scripts/kubernetes/run-fault-tolerance.sh <COHORT|all>... [OPTIONS]

Terminate one Spark executor during an expensive distributed join on each OpenAlex cohort and
record the recovery. Every trial runs two Jobs on the same pinned Silver snapshots and Spark
resources: a baseline of the institution join (works x work_authorships x institutions,
sort-merge, broadcast disabled) and an executor_loss run that deletes one executor pod with no
grace period while a timed shuffle stage is reading. The loss run fails unless the driver
reports the executor removal and the output rows, joined rows and checksum equal the baseline.

Cohorts are configs/scale/<COHORT>.lock.json names (05gb, 20gb, 39gb); "all" runs every cohort,
smallest first. Each run's evidence is reduced into
experiments/fault_tolerance/results/openalex/<COHORT>/<RUN>.json. Silver is read, never written.

Options:
  --trials N           Baseline/executor-loss pairs per cohort (default: 3)
  --executors N        Spark executors per Job, at least 2 (default: 2)
  --partitions N       Spark shuffle partitions (default: 200)
  --warmup-runs N      Untimed runs of the join inside each Job before the timed one (default: 2)
  --prefix NAME        Job name prefix; rerun with the same prefix and settings to resume
                       (default: ft-<UTC MMDDHHMM>)
  --timeout SECONDS    Maximum wait per Job (default: 5400)
  --idle-seconds N     Required quiet period with no other active Job before each submission
                       (default: 180)
  --no-wait            Fail instead of waiting when other Jobs are active
  --fetch-only         Copy the evidence of the completed runs of --prefix again; submit nothing
  --dry-run            Check the Silver inputs and print the submissions
  -h, --help           Show this help message

Select the cluster through SKL_KUBECTL_CONTEXT or the current context. Export
SKL_SPARK_IMAGE with the published Spark image before submitting Jobs.
EOF
}

positive() { [[ "$2" =~ ^[1-9][0-9]{0,6}$ ]] || skl_die "$tag" "$1 requires a positive integer"; }

cohorts=()
while (($#)); do
  case "$1" in
    --trials|--executors|--partitions|--timeout|--idle-seconds|--warmup-runs|--prefix)
      (($# >= 2)) || skl_die "$tag" "$1 requires a value"
      case "$1" in
        --trials) positive "$1" "$2"; trials=$2 ;;
        --executors) positive "$1" "$2"; executors=$2 ;;
        --partitions) positive "$1" "$2"; partitions=$2 ;;
        --timeout) positive "$1" "$2"; timeout=$2 ;;
        --idle-seconds) positive "$1" "$2"; idle_seconds=$2 ;;
        --warmup-runs)
          [[ "$2" =~ ^[0-9]$ ]] || skl_die "$tag" "--warmup-runs requires 0–9"
          warmup_runs=$2 ;;
        --prefix)
          [[ "$2" =~ ^[a-z][a-z0-9-]{0,14}[a-z0-9]$ ]] \
            || skl_die "$tag" "--prefix needs 2–16 lowercase letters, digits or hyphens"
          prefix=$2 ;;
      esac
      shift ;;
    --no-wait) wait_idle=false ;;
    --fetch-only) fetch_only=true ;;
    --dry-run) dry_run=true ;;
    -h|--help) usage; exit 0 ;;
    -*) skl_die "$tag" "Unknown option: $1" ;;
    *) cohorts+=("$1") ;;
  esac
  shift
done
((${#cohorts[@]})) || { usage >&2; exit 2; }
((executors >= 2)) || skl_die "$tag" "Executor loss needs at least 2 executors."
((partitions >= 2)) || skl_die "$tag" "Use at least 2 shuffle partitions."
[[ "$fetch_only" == false || -n "$prefix" ]] || skl_die "$tag" "--fetch-only needs --prefix."
[[ "$poll_seconds" =~ ^[1-9][0-9]{0,2}$ ]] \
  || skl_die "$tag" "SKL_KUBE_POLL_SECONDS must be a positive integer from 1 to 999."
prefix=${prefix:-"ft-$(date -u +%m%d%H%M)"}

skl_require_cmds "$tag" kubectl python3
rows=$(python3 "$repo_dir/src/skl/ingestion/cohorts.py" --root "$cohort_dir" "${cohorts[@]}") \
  || skl_die "$tag" "Unknown cohort in: ${cohorts[*]}"
context=${SKL_KUBECTL_CONTEXT:-$(kubectl config current-context)}
[[ -n "$context" ]] || skl_die "$tag" "Select a Kubernetes context first."
kube=(kubectl --context "$context" -n skl-platform --request-timeout=60s)
skl_log "$tag" "Context: $context"
skl_log "$tag" "Prefix: $prefix ($trials trials, $executors executors, $partitions partitions)"

trino() {
  "${kube[@]}" exec deploy/trino-coordinator -- trino --output-format TSV --execute "$1" \
    2> >(grep -Ev 'org\.jline\.utils\.Log|Unable to create a system terminal' >&2 || true)
}

# The join reads these Silver tables; every one must belong to the cohort's dataset.
check_silver() { # <cohort> <dataset> <silver namespace>
  local cohort=$1 dataset=$2 silver=$3 sql= table owner owners
  for table in works work_authorships institutions; do
    sql+="SELECT '$table', element_at(s.summary, 'skl.dataset-id')
      FROM iceberg.$silver.\"$table\$refs\" r
      JOIN iceberg.$silver.\"$table\$snapshots\" s ON s.snapshot_id = r.snapshot_id
      WHERE r.name = 'main' UNION ALL "
  done
  owners=$(trino "${sql% UNION ALL }") \
    || skl_die "$tag" "Could not read $silver. Publish Silver with run-silver.sh $cohort first."
  while IFS=$'\t' read -r table owner; do
    [[ "$owner" == "$dataset" ]] \
      || skl_die "$tag" "$silver.$table belongs to ${owner:-nothing}, not $dataset."
  done <<< "$owners"
  skl_log "$tag" "Input: $silver ($dataset)"
}

# Print absent, running, complete or failed.
job_state() { # <job>
  local conditions
  if ! conditions=$("${kube[@]}" get job "$1" --ignore-not-found \
    -o 'jsonpath={.metadata.name}{" "}{range .status.conditions[?(@.status=="True")]}{.type}{" "}{end}'); then
    return 1
  fi
  case " $conditions " in
    "  ") echo absent ;;
    *" Complete "*) echo complete ;;
    *" Failed "*) echo failed ;;
    *) echo running ;;
  esac
}

# Recovery timings are only comparable on an otherwise idle cluster. Submit only after no Job
# outside this prefix has been active for idle_seconds; the window covers the gap between two Jobs
# of another sequential runner. The clock starts with this script, so the first submission always
# waits a full window, and later ones wait again only if another Job appeared meanwhile.
last_busy=$SECONDS
wait_for_idle() {
  local active
  while :; do
    active=$("${kube[@]}" get jobs \
      -o 'jsonpath={range .items[?(@.status.active>0)]}{.metadata.name}{"\n"}{end}' \
      | grep -v "^$prefix-" | tr '\n' ' ' || true)
    if [[ -n "${active// /}" ]]; then
      [[ "$wait_idle" == true ]] || skl_die "$tag" "Other Jobs are active: $active. Retry later."
      last_busy=$SECONDS
      printf '[%s] Waiting for an idle cluster; active: %s\n' "$tag" "$active"
    elif ((SECONDS - last_busy >= idle_seconds)); then
      return 0
    else
      printf '[%s] Cluster idle for %d/%d s\n' "$tag" "$((SECONDS - last_busy))" "$idle_seconds"
    fi
    sleep "$poll_seconds"
  done
}

wait_job() { # <job>
  local job=$1 deadline=$((SECONDS + timeout)) started=$SECONDS state
  while ((SECONDS < deadline)); do
    state=$(job_state "$job") || state=unknown
    case "$state" in
      complete)
        skl_log "$tag" "Completed job/$job in $((SECONDS - started)) s"
        return 0 ;;
      failed) break ;;
    esac
    printf '[%s] Waiting for job/%s (%d s)\n' "$tag" "$job" "$((SECONDS - started))"
    sleep "$poll_seconds"
  done
  "${kube[@]}" get job "$job" >&2 || true
  "${kube[@]}" logs "job/$job" --tail=60 >&2 || true
  skl_die "$tag" "job/$job failed or timed out. Inspect it; rerun with --prefix $prefix to resume."
}

evidence_uri=
locate_evidence() {
  evidence_uri=$("${kube[@]}" get configmap skl-platform -o 'jsonpath={.data.SKL_EVIDENCE_URI}')
  [[ "$evidence_uri" =~ ^s3://([a-z0-9.-]+)/(.+)$ ]] \
    || skl_die "$tag" "SKL_EVIDENCE_URI must be an s3:// URI, got: ${evidence_uri:-nothing}"
  evidence_bucket=${BASH_REMATCH[1]}
  evidence_prefix=${BASH_REMATCH[2]%/}
}

# Read metadata, result, spark, metrics and (for a loss run) fault documents of one run from MinIO
# and reduce them into experiments/fault_tolerance/results/openalex/<cohort>/<run>.json.
fetch_evidence() { # <cohort> <dataset> <run>
  local cohort=$1 dataset=$2 run=$3 output
  output="$results_dir/$cohort/$run.json"
  mkdir -p "$(dirname "$output")"
  "${kube[@]}" exec minio-0 -- sh -ec '
    config=$(mktemp -d)
    trap "rm -rf \"$config\"" EXIT
    mc --config-dir "$config" alias set localstore http://127.0.0.1:9000 \
      "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
    base="localstore/$1/$2/$3"
    printf "{"
    for name in metadata result spark metrics; do
      printf "\"%s\": " "$name"
      mc --config-dir "$config" cat "$base/$name.json"
      printf ", "
    done
    printf "\"fault\": "
    mc --config-dir "$config" cat "$base/fault.json" 2>/dev/null || printf "null"
    printf "}"
  ' -- "$evidence_bucket" "$evidence_prefix" "$run" \
    | python3 "$repo_dir/experiments/fault_tolerance/evidence.py" \
      --cohort "$cohort" --dataset "$dataset" --run "$run" > "$output.tmp" \
    || { rm -f "$output.tmp"; return 1; }
  mv "$output.tmp" "$output"
  skl_log "$tag" "Evidence: ${output#"$repo_dir/"}"
}

# Submit one benchmark Job (or reuse an earlier attempt of it), wait, and copy its evidence.
run_job() { # <cohort> <dataset> <silver> <job> <variant> [benchmark options...]
  local cohort=$1 dataset=$2 silver=$3 job=$4 variant=$5 state
  shift 5
  local submit=(
    env "SKL_KUBECTL_CONTEXT=$context" "SKL_EXECUTORS=$executors"
    "SKL_SHUFFLE_PARTITIONS=$partitions"
    python3 "$repo_dir/scripts/kubernetes/submit.py"
    "$job" benchmark fault_tolerance "$variant" "$dataset" "$job"
    -- --silver-namespace "$silver" --partitions "$partitions" --warmup-runs "$warmup_runs" "$@"
  )
  if [[ "$dry_run" == true ]]; then
    printf '%q ' "${submit[@]}"
    printf '\n'
    return 0
  fi
  state=$(job_state "$job") || skl_die "$tag" "Cannot reach the Kubernetes API."
  if [[ "$fetch_only" == true ]]; then
    if [[ "$state" == complete ]]; then
      fetch_evidence "$cohort" "$dataset" "$job" \
        || skl_die "$tag" "Could not copy the evidence of $job."
    else
      skl_warn "$tag" "job/$job is $state; nothing to copy"
    fi
    return 0
  fi
  case "$state" in
    absent)
      wait_for_idle
      "${submit[@]}" ;;
    running) skl_log "$tag" "job/$job is already running; waiting for it" ;;
    complete) skl_log "$tag" "job/$job already completed; keeping its result" ;;
    failed) skl_die "$tag" "job/$job failed earlier. Inspect it, then use a new --prefix." ;;
  esac
  [[ "$state" == complete ]] || wait_job "$job"
  [[ -s "$results_dir/$cohort/$job.json" ]] || fetch_evidence "$cohort" "$dataset" "$job" \
    || skl_die "$tag" "Could not copy the evidence of $job."
}

if [[ "$dry_run" == false ]]; then
  [[ "$fetch_only" == true || -n "${SKL_SPARK_IMAGE:-}" ]] \
    || skl_die "$tag" "Export the published SKL_SPARK_IMAGE."
  if ! "${kube[@]}" wait --for=condition=Available deployment/iceberg-rest --timeout=15s \
    >/dev/null; then
    skl_die "$tag" "Iceberg REST is unavailable. Resume the existing cluster if it is paused."
  fi
  locate_evidence
fi

while IFS=$'\t' read -r cohort dataset silver _ _ <&3; do
  skl_log "$tag" "Cohort $cohort"
  check_silver "$cohort" "$dataset" "$silver"
  for trial in $(seq 1 "$trials"); do
    base="$prefix-$cohort-$trial-base"
    loss="$prefix-$cohort-$trial-loss"
    run_job "$cohort" "$dataset" "$silver" "$base" baseline
    run_job "$cohort" "$dataset" "$silver" "$loss" executor_loss --baseline-id "$base"
  done
done 3<<< "$rows"

if [[ "$dry_run" == false ]]; then
  skl_log "$tag" "Summarize with: python3 experiments/fault_tolerance/summarize.py"
fi
