#!/usr/bin/env bash
# Point the Trino serving schema (iceberg.serving) at one published Gold cohort.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
tag=serve
dry_run=false
gold_sql=${SKL_GOLD_SQL_DIR:-"$repo_dir/sql/gold"}
cohort_dir=${SKL_COHORT_DIR:-"$repo_dir/configs/scale"}
serving=${SKL_SERVING_SCHEMA:-serving}

usage() {
  cat <<'EOF'
Usage: scripts/kubernetes/serve.sh <COHORT | --namespace GOLD_NAMESPACE> [--dry-run]

Replace every view in iceberg.serving (SKL_SERVING_SCHEMA) with an explicit-column
view over the same-named table in gold_<COHORT>, plus serving_cohort, which names
the cohort being served. Superset and sql/queries read only this schema, so the
dashboard shows exactly one cohort. The Gold tables must be complete and belong to
the cohort's dataset. Only views in the serving schema change; Silver and Gold
tables are read, never written. Select the cluster through SKL_KUBECTL_CONTEXT or
the current context.

  --namespace NS  Serve an unregistered Gold namespace (for example the lab's
                  synthetic "gold"); all its tables must share one dataset ID
  --dry-run       Check the Gold tables and print the SQL without running it
  -h, --help      Show this help message

Set SKL_TRINO_EXEC to run Trino another way, for example through Docker Compose.
EOF
}

requested=()
namespace=
while (($#)); do
  case "$1" in
    --namespace)
      (($# >= 2)) && [[ "$2" =~ ^[a-z][a-z0-9_]*$ ]] \
        || skl_die "$tag" "--namespace requires a lowercase namespace"
      namespace=$2
      shift ;;
    --dry-run) dry_run=true ;;
    -h|--help) usage; exit 0 ;;
    -*) skl_die "$tag" "Unknown option: $1" ;;
    *) requested+=("$1") ;;
  esac
  shift
done
if [[ -n "$namespace" ]]; then
  ((${#requested[@]} == 0)) || skl_die "$tag" "Use a cohort name or --namespace, not both"
else
  ((${#requested[@]} == 1)) && [[ "${requested[0]}" != all ]] || { usage >&2; exit 2; }
fi
[[ "$serving" =~ ^[a-z][a-z0-9_]*$ ]] || skl_die "$tag" "Invalid SKL_SERVING_SCHEMA: $serving"

skl_require_cmds "$tag" python3
# Candidate rows: cohort, expected dataset ID (empty = take it from the tables), namespace.
candidates=()
if [[ -n "$namespace" ]]; then
  candidates=("$namespace"$'\t\t'"$namespace")
else
  rows=$(python3 "$repo_dir/src/skl/ingestion/cohorts.py" --root "$cohort_dir" "${requested[@]}") \
    || skl_die "$tag" "Unknown cohort in: ${requested[*]}"
  while IFS=$'\t' read -r name dataset _ gold _; do
    candidates+=("$name"$'\t'"$dataset"$'\t'"$gold")
  done <<< "$rows"
fi
tables=$(python3 "$repo_dir/src/skl/analytics/gold_sql.py" "$gold_sql")

if [[ -n "${SKL_TRINO_EXEC:-}" ]]; then
  read -r -a trino_exec <<< "$SKL_TRINO_EXEC"
  target="$SKL_TRINO_EXEC"
else
  skl_require_cmds "$tag" kubectl
  context=${SKL_KUBECTL_CONTEXT:-$(kubectl config current-context)}
  trino_exec=(kubectl --context "$context" -n skl-platform --request-timeout=60s
    exec deploy/trino-coordinator -- trino)
  target="context $context"
fi

trino() {
  # Hide the CLI's no-TTY warning and per-statement status lines; keep real errors visible.
  "${trino_exec[@]}" --output-format TSV --execute "$1" \
    2> >(grep -Ev 'org\.jline\.utils\.Log|Unable to create a system terminal|^(CREATE|DROP) (SCHEMA|VIEW)$' >&2 || true)
}

skl_log "$tag" "Trino: $target"
schemas=$(trino "SELECT schema_name FROM iceberg.information_schema.schemata") \
  || skl_die "$tag" "Could not list Iceberg namespaces."
columns_sql="SELECT table_schema, table_name,
    array_join(array_agg(column_name ORDER BY ordinal_position), ',')
  FROM iceberg.information_schema.columns WHERE table_schema IN ("
for row in "${candidates[@]}"; do
  IFS=$'\t' read -r _ _ gold <<< "$row"
  columns_sql+="'$gold',"
done
columns=$(trino "${columns_sql%,}) GROUP BY table_schema, table_name") \
  || skl_die "$tag" "Could not read Gold columns."
declare -A columns_of=()
while IFS=$'\t' read -r schema table list; do
  [[ -n "$schema" ]] && columns_of[$schema.$table]=$list
done <<< "$columns"

# Check one cohort: every Gold table exists, has the reference columns, and its current
# snapshot belongs to the cohort's dataset. One owner query per cohort stays under
# Trino's soft limit of 50 stages.
served=()
problem=
check_cohort() {
  local name=$1 dataset=$2 gold=$3 table sql owners owner checked
  if [[ $'\n'"$schemas"$'\n' != *$'\n'"$gold"$'\n'* ]]; then
    problem="$gold does not exist"
    return 1
  fi
  while IFS= read -r table; do
    [[ -n "${columns_of[$gold.$table]:-}" ]] || { problem="$gold.$table is missing"; return 1; }
    if [[ -n "${reference[$table]:-}" && "${reference[$table]}" != "${columns_of[$gold.$table]}" ]]; then
      problem="$gold.$table columns changed while checking"
      return 1
    fi
  done <<< "$tables"
  sql=
  while IFS= read -r table; do
    sql+="SELECT '$table', element_at(s.summary, 'skl.dataset-id')
      FROM iceberg.$gold.\"$table\$refs\" r
      JOIN iceberg.$gold.\"$table\$snapshots\" s ON s.snapshot_id = r.snapshot_id
      WHERE r.name = 'main' UNION ALL "
  done <<< "$tables"
  owners=$(trino "${sql% UNION ALL }") || { problem="could not read $gold snapshots"; return 1; }
  checked=0
  while IFS=$'\t' read -r table owner; do
    [[ -n "$table" ]] || continue
    dataset=${dataset:-$owner}
    [[ -n "$owner" && "$owner" == "$dataset" ]] \
      || { problem="$gold.$table belongs to ${owner:-nothing}, not $dataset"; return 1; }
    checked=$((checked + 1))
  done <<< "$owners"
  ((checked == $(wc -l <<< "$tables"))) || { problem="$gold has unreadable tables"; return 1; }
  served+=("$name"$'\t'"$dataset"$'\t'"$gold")
}

declare -A reference=()
for row in "${candidates[@]}"; do
  IFS=$'\t' read -r name dataset gold <<< "$row"
  if check_cohort "$name" "$dataset" "$gold"; then
    if ((${#served[@]} == 1)); then
      while IFS= read -r table; do
        reference[$table]=${columns_of[$gold.$table]}
      done <<< "$tables"
    fi
    skl_log "$tag" "Serving $name from $gold"
  else
    skl_die "$tag" "Cannot serve $name: $problem."
  fi
done
((${#served[@]})) || skl_die "$tag" "No cohort has complete Gold tables."

statements="CREATE SCHEMA IF NOT EXISTS iceberg.$serving;"
while IFS= read -r table; do
  select_list=${reference[$table]//,/, }
  statements+="
CREATE OR REPLACE VIEW iceberg.$serving.$table AS
  SELECT $select_list FROM iceberg.$gold.$table;"
done <<< "$tables"
IFS=$'\t' read -r name dataset gold <<< "${served[0]}"
statements+="
CREATE OR REPLACE VIEW iceberg.$serving.serving_cohort AS
  SELECT '$name' AS cohort, '$dataset' AS dataset_id, '$gold' AS gold_namespace;"

# Drop serving views whose Gold table no longer exists so the schema mirrors sql/gold.
existing=$(trino "SELECT table_name FROM iceberg.information_schema.tables
  WHERE table_schema = '$serving' AND table_type = 'VIEW'" 2>/dev/null || true)
while IFS= read -r view; do
  [[ -n "$view" && "$view" != serving_cohort ]] || continue
  [[ $'\n'"$tables"$'\n' == *$'\n'"$view"$'\n'* ]] \
    || statements+=$'\n'"DROP VIEW IF EXISTS iceberg.$serving.$view;"
done <<< "$existing"

if [[ "$dry_run" == true ]]; then
  printf '%s\n' "$statements"
  exit 0
fi
trino "$statements" >/dev/null
listed=$(trino "SELECT cohort, dataset_id FROM iceberg.$serving.serving_cohort")
skl_log "$tag" "iceberg.$serving now serves ${listed//$'\t'/ }"
