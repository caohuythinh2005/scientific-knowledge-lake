#!/usr/bin/env bash
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
tag=cohort
timeout=14400
dry_run=false
stages=both
read_attempts=${SKL_KUBE_READ_ATTEMPTS:-3}
poll_seconds=${SKL_KUBE_POLL_SECONDS:-10}
gold_sql=${SKL_GOLD_SQL_DIR:-"$repo_dir/sql/gold"}
cohort_dir=${SKL_COHORT_DIR:-"$repo_dir/configs/scale"}
interactive=false
green=
yellow=
red=
reset=
if [[ -t 1 && "${TERM:-dumb}" != dumb ]]; then
  interactive=true
  if [[ -z "${NO_COLOR:-}" ]]; then
    green=$'\033[32m'
    yellow=$'\033[33m'
    red=$'\033[31m'
    reset=$'\033[0m'
  fi
fi

stage_status() {
  local state=$1 color
  shift
  case "$state" in
    OK) color=$green ;;
    WAIT) color=$yellow ;;
    ERROR) color=$red ;;
  esac
  printf '%s[%s] %s%s\n' "$color" "$state" "$*" "$reset"
}

report_publication() {
  local namespace=$1 status=$2
  if [[ "$status" == ready* ]]; then
    stage_status OK "$namespace: $status"
  else
    stage_status WAIT "$namespace: $status"
  fi
}

usage() {
  cat <<'EOF'
Usage: scripts/kubernetes/run-cohort.sh <COHORT...|all> [--stage silver|gold|both]
                                        [--dry-run] [--timeout SECONDS]

Verify each cohort's Bronze manifest and publish any missing Silver and Gold
tables in order. A cohort is a lock file <COHORT>.lock.json in SKL_COHORT_DIR
(default: configs/scale); its dataset ID is derived from the lock content and
it publishes to silver_<COHORT> and gold_<COHORT>. "all" runs every cohort,
smallest first. Select the cluster through SKL_KUBECTL_CONTEXT or the current
context. Set SKL_SPARK_IMAGE to a published image before submitting work.
EOF
}

requested=()
while (($#)) && [[ "$1" != -* ]]; do
  requested+=("$1")
  shift
done
case "${1:-}" in
  -h|--help) usage; exit 0 ;;
esac
((${#requested[@]})) || { usage >&2; exit 2; }
while (($#)); do
  case "$1" in
    --dry-run) dry_run=true ;;
    --stage)
      (($# >= 2)) && [[ "$2" =~ ^(silver|gold|both)$ ]] \
        || skl_die "$tag" "--stage requires silver, gold or both"
      stages=$2
      shift ;;
    --timeout)
      (($# >= 2)) && [[ "$2" =~ ^[1-9][0-9]{0,6}$ ]] \
        || skl_die "$tag" "--timeout requires 1–9999999 seconds"
      timeout=$2
      shift ;;
    -h|--help) usage; exit 0 ;;
    *) skl_die "$tag" "Unknown option: $1" ;;
  esac
  shift
done

[[ "$read_attempts" =~ ^[1-9][0-9]{0,2}$ ]] \
  || skl_die "$tag" "SKL_KUBE_READ_ATTEMPTS must be a positive integer from 1 to 999."
[[ "$poll_seconds" =~ ^[1-9][0-9]{0,2}$ ]] \
  || skl_die "$tag" "SKL_KUBE_POLL_SECONDS must be a positive integer from 1 to 999."
skl_require_cmds "$tag" kubectl python3
cohort_rows=$(python3 "$repo_dir/src/skl/ingestion/cohorts.py" --root "$cohort_dir" \
  "${requested[@]}") || skl_die "$tag" "Could not resolve cohorts from $cohort_dir."
context=${SKL_KUBECTL_CONTEXT:-$(kubectl config current-context)}
[[ -n "$context" ]] || skl_die "$tag" "Select a Kubernetes context first."
kube=(kubectl --context "$context" -n skl-platform --request-timeout=60s)

read_kube() {
  local output attempt
  for ((attempt = 1; attempt <= read_attempts; attempt++)); do
    if output=$("${kube[@]}" "$@"); then
      printf '%s\n' "$output"
      return 0
    fi
    if ((attempt < read_attempts)); then
      skl_warn "$tag" "Kubernetes read failed on attempt $attempt/$read_attempts. Retrying." >&2
      sleep 2
    fi
  done
  return 1
}

trino() {
  # The Trino CLI warns about the missing TTY on every call; keep real errors visible.
  read_kube exec deploy/trino-coordinator -- trino --output-format TSV --execute "$1" \
    2> >(grep -Ev 'org\.jline\.utils\.Log|Unable to create a system terminal' >&2 || true)
}

check_bronze() {
  read_kube exec minio-0 -- sh -ec '
    config=$(mktemp -d)
    trap "rm -rf \"$config\"" EXIT
    mc --config-dir "$config" alias set localstore http://127.0.0.1:9000 \
      "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
    mc --config-dir "$config" stat "localstore/$1/$2/manifest.json" >/dev/null
  ' -- "$raw_bucket" "$dataset" >/dev/null \
    || skl_die "$tag" "Cannot access the Bronze manifest for $dataset in $raw_bucket."
  stage_status OK "Bronze $cohort: s3://$raw_bucket/$dataset/manifest.json"
}

silver_tables() {
  awk '/^CREATE TABLE IF NOT EXISTS/ {sub(/^.*\./, "", $6); print $6}' \
    "$repo_dir/sql/ddl/01_silver.sql"
}

publication_state() {
  local tables=$1 namespace=$2 table existing snapshots statement= expected=0
  local checked_table snapshot owner ready=0
  existing=$(trino "SELECT table_name FROM iceberg.information_schema.tables
    WHERE table_schema = '$namespace' AND table_type = 'BASE TABLE'") || return 2
  while IFS= read -r table; do
    expected=$((expected + 1))
    if [[ $'\n'"$existing"$'\n' != *$'\n'"$table"$'\n'* ]]; then
      continue
    fi
    statement+="SELECT '$table', CAST(s.snapshot_id AS varchar),
      COALESCE(element_at(s.summary, 'skl.dataset-id'), '(untracked)')
      FROM iceberg.$namespace.\"$table\$refs\" r
      JOIN iceberg.$namespace.\"$table\$snapshots\" s ON s.snapshot_id = r.snapshot_id
      WHERE r.name = 'main' UNION ALL "
  done <<< "$tables"
  if [[ -n "$statement" ]]; then
    snapshots=$(trino "${statement% UNION ALL }") || return 2
    while IFS=$'\t' read -r checked_table snapshot owner; do
      [[ -n "$snapshot" ]] || continue
      [[ "$owner" == "$dataset" ]] \
        || skl_die "$tag" "$namespace.$checked_table belongs to $owner. Check the target namespace."
      ready=$((ready + 1))
    done <<< "$snapshots"
  fi
  if ((ready == expected)); then
    printf 'ready %s/%s\n' "$ready" "$expected"
  else
    printf 'incomplete %s/%s\n' "$ready" "$expected"
  fi
}

find_job() {
  read_kube get jobs -o json | python3 -c '
import json
import sys

stage, flag, target, dataset, prefix = sys.argv[1:]
active = []
names = set()
for job in json.load(sys.stdin)["items"]:
    name = job["metadata"]["name"]
    names.add(name)
    args = job["spec"]["template"]["spec"]["containers"][0].get("args", [])
    if len(args) < 2 or args[0] != stage or flag not in args:
        continue
    index = args.index(flag)
    if args[index + 1 : index + 2] != [target]:
        continue
    terminal = any(c["status"] == "True" and c["type"] in {"Complete", "Failed"}
                   for c in job.get("status", {}).get("conditions", []))
    if not terminal:
        if args[1] != dataset:
            sys.exit(f"Job {name} is publishing {target} for a different dataset.")
        active.append(name)
if len(active) > 1:
    sys.exit(f"Multiple jobs already target {target}: {active}")
attempt = 1
while f"{prefix}-{attempt}" in names:
    attempt += 1
print("existing", active[0]) if active else print("new", f"{prefix}-{attempt}")
' "$1" "$2" "$3" "$dataset" "$4"
}

wait_job() {
  local name=$1 deadline=$((SECONDS + timeout)) job status_started conditions pods
  local description elapsed duration start_epoch now next_poll recorded_start=
  local spinner='|/-\'
  printf -v start_epoch '%(%s)T' -1
  while :; do
    job=$(read_kube get job "$name" -o \
      'jsonpath={.status.startTime}{"|"}{.status.active}{"|"}{range .status.conditions[?(@.status=="True")]}{.type}{" "}{end}')
    IFS='|' read -r status_started pods conditions <<< "$job"
    if [[ -n "$status_started" && -z "$recorded_start" ]]; then
      recorded_start=$status_started
      start_epoch=$(python3 -c '
from datetime import datetime
import sys
print(int(datetime.fromisoformat(sys.argv[1]).timestamp()))
' "$status_started")
    fi
    printf -v now '%(%s)T' -1
    elapsed=$((now > start_epoch ? now - start_epoch : 0))
    printf -v duration '%02d:%02d:%02d' "$((elapsed / 3600))" "$((elapsed / 60 % 60))" "$((elapsed % 60))"
    case " $conditions" in
      *" Complete "*) stage_status OK "job/$name completed ($duration)"; return 0 ;;
      *" Failed "*) stage_status ERROR "job/$name failed ($duration)" >&2; break ;;
    esac
    if ((SECONDS >= deadline)); then
      stage_status ERROR "Stopped waiting for job/$name ($duration)" >&2
      break
    fi
    description="job/$name | active pods: ${pods:-0}"
    next_poll=$((SECONDS + poll_seconds))
    ((next_poll <= deadline)) || next_poll=$deadline
    if [[ "$interactive" == true ]]; then
      while ((SECONDS < next_poll)); do
        printf -v now '%(%s)T' -1
        elapsed=$((now > start_epoch ? now - start_epoch : 0))
        printf '\r\033[K%s[%s] %s | elapsed %02d:%02d:%02d%s' \
          "$yellow" "${spinner:SECONDS%4:1}" "$description" \
          "$((elapsed / 3600))" "$((elapsed / 60 % 60))" "$((elapsed % 60))" "$reset"
        sleep 1
      done
      printf '\r\033[K'
    else
      stage_status WAIT "$description | elapsed $duration"
      sleep "$((next_poll - SECONDS > 0 ? next_poll - SECONDS : 0))"
    fi
  done
  "${kube[@]}" get job "$name" >&2 || true
  "${kube[@]}" logs "job/$name" --tail=50 >&2 || true
  skl_die "$tag" "job/$name failed or timed out. Check its status before rerunning."
}

run_stage() {
  local stage=$1 tables=$2 target=$3 status plan action name
  local -a options=(--namespace "$target")
  local -a submit_options=()
  if [[ "$stage" == gold ]]; then
    options=(--gold-namespace "$target" --silver-namespace "$silver")
    submit_options=(--gold-sql-dir "$gold_sql")
  fi
  plan=$(find_job "$stage" "${options[0]}" "$target" "$stage-$cohort-${dataset: -8}")
  read -r action name <<< "$plan"
  if [[ "$action" == existing ]]; then
    stage_status WAIT "Already submitted: job/$name"
    [[ "$dry_run" == false ]] || return 0
  else
    status=$(publication_state "$tables" "$target") \
      || skl_die "$tag" "Could not verify snapshots in $target."
    report_publication "$target" "$status"
    [[ "$status" != ready* ]] || return 0
    if [[ "$dry_run" == true ]]; then
      skl_log "$tag" "Would submit job/$name"
      return 0
    fi
    [[ -n "${SKL_SPARK_IMAGE:-}" ]] || skl_die "$tag" "Set the published SKL_SPARK_IMAGE."
    SKL_KUBECTL_CONTEXT="$context" python3 "$repo_dir/scripts/kubernetes/submit.py" \
      "${submit_options[@]}" "$name" "$stage" "$dataset" "$name" "${options[@]}"
  fi
  stage_status WAIT "Watching job/$name on $context."
  wait_job "$name"
  status=$(publication_state "$tables" "$target") \
    || skl_die "$tag" "Could not verify snapshots in $target after job/$name."
  [[ "$status" == ready* ]] || skl_die "$tag" "$target still $status after job/$name."
  report_publication "$target" "$status"
}

silver_names=$(silver_tables)
[[ -n "$silver_names" ]] || skl_die "$tag" "Missing Silver table definitions."
if [[ "$stages" != silver ]]; then
  gold_names=$(python3 "$repo_dir/src/skl/analytics/gold_sql.py" "$gold_sql")
fi
raw_bucket=$(read_kube get configmap skl-platform -o 'jsonpath={.data.SKL_S3_BUCKET_RAW}')
[[ -n "$raw_bucket" ]] || skl_die "$tag" "No Bronze bucket configured on $context."
skl_log "$tag" "Context: $context"
while IFS=$'\t' read -r cohort dataset silver gold _ <&3; do
  check_bronze
  if [[ "$stages" == gold ]]; then
    status=$(publication_state "$silver_names" "$silver")
    [[ "$status" == ready* ]] || skl_die "$tag" "$silver: $status. Run Silver first."
    report_publication "$silver" "$status"
  else
    run_stage silver "$silver_names" "$silver"
  fi
  if [[ "$stages" != silver ]]; then
    run_stage gold "$gold_names" "$gold"
  fi
done 3<<< "$cohort_rows"
