#!/usr/bin/env bash
# Run the OpenAlex stretch suites on one cohort and copy each run's evidence into the repo.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

tag=stretch
timeout=7200
dry_run=false
cohort_dir=${SKL_COHORT_DIR:-"$repo_dir/configs/scale"}
results_dir=${SKL_STRETCH_RESULTS_DIR:-"$repo_dir/experiments/stretch/results/openalex"}
poll_seconds=${SKL_KUBE_POLL_SECONDS:-10}
all_suites=(pagerank graphframes-pagerank approximate data-skipping partition-evolution)
suites=()
job_options=()
fetch_runs=()

usage() {
  cat <<'EOF'
Usage: scripts/kubernetes/run-stretch.sh <COHORT|all>... [OPTIONS]

Run stretch experiments against completed Silver cohorts (configs/scale/<COHORT>.lock.json
names such as 05gb, 20gb or 39gb; "all" selects every cohort, smallest first). Several cohorts
run one after another in that order, and the runner stops at the first failure. The runner checks that the Silver inputs belong to the
cohort's dataset, submits one Spark Job per suite in order, waits for each, and copies its
metadata.json and result.json from the evidence bucket to
experiments/stretch/results/openalex/<COHORT>/<RUN>.json. Silver is read, never written; each
run writes its own table in iceberg.stretch.

Suites (repeat --suite; default: all):
  pagerank               Bounded citation PageRank (DataFrame implementation)
  graphframes-pagerank   Bounded citation PageRank with GraphFrames on GraphX
  approximate            Exact COUNT DISTINCT vs HyperLogLog++ distinct authors
  data-skipping          Trino scan with and without Parquet Bloom filters on work_id
  partition-evolution    Add work-ID buckets to a year-partitioned Iceberg table in place

Options:
  --suite SUITE          Run only this suite (repeatable), or "all"
  --max-vertices N       PageRank vertices: 0 = full in-cohort citation graph (default),
                         N = subgraph of the N most-cited works (at most 100000)
  --iterations N         PageRank iterations (default: 10)
  --repetitions N        Measured repetitions for approximate and data-skipping (default: 3)
  --year YEAR            Publication year for approximate and partition-evolution (default: 2023)
  --file-partitions N    Write partitions for the Bloom filter table (default: 16)
  --timeout SECONDS      Maximum wait per Job (default: 7200)
  --fetch RUN            Only copy the evidence of an existing run (repeatable)
  --dry-run              Check the Silver inputs and print the submissions
  -h, --help             Show this help message

Select the cluster through SKL_KUBECTL_CONTEXT or the current context. Export
SKL_SPARK_IMAGE with the published Spark image before submitting Jobs.
EOF
}

cohorts=()
options=()
while (($#)); do
  [[ "$1" == -* ]] || { cohorts+=("$1"); shift; continue; }
  options+=("$1")
  [[ "$1" =~ ^--(suite|max-vertices|iterations|repetitions|year|file-partitions|timeout|fetch)$ \
    && $# -ge 2 ]] && options+=("$2")
  case "$1" in
    --suite)
      (($# >= 2)) || skl_die "$tag" "--suite requires a value"
      if [[ "$2" == all ]]; then
        suites+=("${all_suites[@]}")
      elif [[ " ${all_suites[*]} " == *" $2 "* ]]; then
        suites+=("$2")
      else
        skl_die "$tag" "Unknown suite: $2"
      fi
      shift ;;
    --max-vertices)
      (($# >= 2)) && [[ "$2" =~ ^(0|[1-9][0-9]{0,5})$ ]] \
        || skl_die "$tag" "--max-vertices requires 0 (full graph) or a positive integer"
      job_options+=("$1" "$2")
      shift ;;
    --iterations|--repetitions|--year|--file-partitions)
      (($# >= 2)) && [[ "$2" =~ ^[1-9][0-9]{0,5}$ ]] \
        || skl_die "$tag" "$1 requires a positive integer"
      job_options+=("$1" "$2")
      shift ;;
    --timeout)
      (($# >= 2)) && [[ "$2" =~ ^[1-9][0-9]{0,6}$ ]] \
        || skl_die "$tag" "--timeout requires 1–9999999 seconds"
      timeout=$2
      shift ;;
    --fetch)
      (($# >= 2)) && [[ "$2" =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?$ ]] \
        || skl_die "$tag" "--fetch requires a Job name"
      fetch_runs+=("$2")
      shift ;;
    --dry-run) dry_run=true ;;
    -h|--help) usage; exit 0 ;;
    -*) skl_die "$tag" "Unknown option: $1" ;;
  esac
  shift
done
((${#cohorts[@]})) || { usage >&2; exit 2; }
((${#suites[@]})) || suites=("${all_suites[@]}")
[[ "$poll_seconds" =~ ^[1-9][0-9]{0,2}$ ]] \
  || skl_die "$tag" "SKL_KUBE_POLL_SECONDS must be a positive integer from 1 to 999."

skl_require_cmds "$tag" kubectl python3
rows=$(python3 "$repo_dir/src/skl/ingestion/cohorts.py" --root "$cohort_dir" "${cohorts[@]}") \
  || skl_die "$tag" "Unknown cohort in: ${cohorts[*]}"
mapfile -t names < <(cut -f1 <<< "$rows")
if ((${#names[@]} > 1)); then
  ((${#fetch_runs[@]} == 0)) || skl_die "$tag" "--fetch takes exactly one cohort"
  for name in "${names[@]}"; do
    skl_log "$tag" "Cohort $name (${names[*]})"
    "$0" "$name" "${options[@]}" || skl_die "$tag" "Cohort $name failed; later cohorts skipped."
  done
  exit 0
fi
cohort=${names[0]}
IFS=$'\t' read -r _ dataset silver _ _ <<< "$rows"
context=${SKL_KUBECTL_CONTEXT:-$(kubectl config current-context)}
[[ -n "$context" ]] || skl_die "$tag" "Select a Kubernetes context first."
kube=(kubectl --context "$context" -n skl-platform --request-timeout=60s)

trino() {
  "${kube[@]}" exec deploy/trino-coordinator -- trino --output-format TSV --execute "$1" \
    2> >(grep -Ev 'org\.jline\.utils\.Log|Unable to create a system terminal' >&2 || true)
}

# Every suite reads a subset of these Silver tables; all must belong to the cohort's dataset.
owners_sql=
for table in works work_authorships work_citations; do
  owners_sql+="SELECT '$table', element_at(s.summary, 'skl.dataset-id')
    FROM iceberg.$silver.\"$table\$refs\" r
    JOIN iceberg.$silver.\"$table\$snapshots\" s ON s.snapshot_id = r.snapshot_id
    WHERE r.name = 'main' UNION ALL "
done
skl_log "$tag" "Context: $context"
owners=$(trino "${owners_sql% UNION ALL }") \
  || skl_die "$tag" "Could not read $silver. Publish Silver with run-silver.sh $cohort first."
while IFS=$'\t' read -r table owner; do
  [[ "$owner" == "$dataset" ]] \
    || skl_die "$tag" "$silver.$table belongs to ${owner:-nothing}, not $dataset."
done <<< "$owners"
skl_log "$tag" "Input: $silver ($dataset)"

if [[ "$dry_run" == false ]]; then
  ((${#fetch_runs[@]})) || [[ -n "${SKL_SPARK_IMAGE:-}" ]] \
    || skl_die "$tag" "Export the published SKL_SPARK_IMAGE."
  if ! "${kube[@]}" wait --for=condition=Available deployment/iceberg-rest --timeout=15s \
    >/dev/null; then
    "${kube[@]}" get pods >&2 || true
    skl_die "$tag" "Iceberg REST is unavailable. Resume the existing cluster if it is paused."
  fi
  evidence_uri=$("${kube[@]}" get configmap skl-platform -o 'jsonpath={.data.SKL_EVIDENCE_URI}')
  [[ "$evidence_uri" =~ ^s3://([a-z0-9.-]+)/(.+)$ ]] \
    || skl_die "$tag" "SKL_EVIDENCE_URI must be an s3:// URI, got: ${evidence_uri:-nothing}"
  evidence_bucket=${BASH_REMATCH[1]}
  evidence_prefix=${BASH_REMATCH[2]%/}
fi

# Copy metadata.json and result.json of one run from MinIO into a single repo file.
fetch_evidence() {
  local run=$1 output
  output="$results_dir/$cohort/$run.json"
  mkdir -p "$(dirname "$output")"
  "${kube[@]}" exec minio-0 -- sh -ec '
    config=$(mktemp -d)
    trap "rm -rf \"$config\"" EXIT
    mc --config-dir "$config" alias set localstore http://127.0.0.1:9000 \
      "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
    printf "{\"metadata\": "
    mc --config-dir "$config" cat "localstore/$1/$2/$3/metadata.json"
    printf ", \"result\": "
    mc --config-dir "$config" cat "localstore/$1/$2/$3/result.json"
    printf "}"
  ' -- "$evidence_bucket" "$evidence_prefix" "$run" | python3 -c '
import json
import sys

cohort, dataset, run = sys.argv[1:]
evidence = json.load(sys.stdin)
if evidence["metadata"].get("dataset_id") != dataset:
    sys.exit(f"{run} used {evidence['metadata'].get('dataset_id')}, not cohort {cohort}")
record = {"cohort": cohort, "run_id": run, "suite": evidence["metadata"]["suite"], **evidence}
json.dump(record, sys.stdout, indent=2, sort_keys=True)
print()
' "$cohort" "$dataset" "$run" > "$output.tmp" || { rm -f "$output.tmp"; return 1; }
  mv "$output.tmp" "$output"
  skl_log "$tag" "Evidence: ${output#"$repo_dir/"}"
}

wait_job() {
  local run=$1 deadline=$((SECONDS + timeout)) conditions started=$SECONDS
  while ((SECONDS < deadline)); do
    conditions=$("${kube[@]}" get job "$run" \
      -o 'jsonpath={range .status.conditions[?(@.status=="True")]}{.type}{" "}{end}') || true
    case " $conditions" in
      *" Complete "*)
        skl_log "$tag" "Completed job/$run in $((SECONDS - started)) s"
        return 0 ;;
      *" Failed "*) break ;;
    esac
    printf '[%s] Waiting for job/%s (%d s)\n' "$tag" "$run" "$((SECONDS - started))"
    sleep "$poll_seconds"
  done
  "${kube[@]}" get job "$run" >&2 || true
  "${kube[@]}" logs "job/$run" --tail=40 >&2 || true
  skl_die "$tag" "job/$run failed or timed out. Inspect it before starting another run."
}

if ((${#fetch_runs[@]})); then
  [[ "$dry_run" == false ]] || skl_die "$tag" "--fetch does not submit anything; omit --dry-run"
  for run in "${fetch_runs[@]}"; do
    fetch_evidence "$run" || skl_die "$tag" "Could not copy the evidence of $run."
  done
  exit 0
fi

cd "$repo_dir"
run_prefix="st-$cohort-$(date -u +%m%d%H%M%S)"
for suite in "${suites[@]}"; do
  case "$suite" in
    pagerank) run="$run_prefix-pr" ;;
    graphframes-pagerank) run="$run_prefix-gf" ;;
    approximate) run="$run_prefix-hll" ;;
    data-skipping) run="$run_prefix-bloom" ;;
    partition-evolution) run="$run_prefix-evo" ;;
  esac
  submit=(python3 scripts/kubernetes/submit.py "$run" stretch "$suite" "$dataset" "$run"
    --silver-namespace "$silver" "${job_options[@]}")
  if [[ "$dry_run" == true ]]; then
    printf '%q ' "${submit[@]}"
    printf '\n'
    continue
  fi
  SKL_KUBECTL_CONTEXT="$context" "${submit[@]}"
  wait_job "$run"
  fetch_evidence "$run"
done
if [[ "$dry_run" == false ]]; then
  skl_log "$tag" "Summarize with: python3 experiments/stretch/summarize.py"
fi
