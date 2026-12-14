#!/usr/bin/env bash
# Export the analytical findings of one Gold cohort to TSV for the report.
# Runs every statement of sql/queries/*.sql and experiments/analytics/robustness.sql in the
# Trino coordinator pod. It reads iceberg.gold_<cohort> and iceberg.silver_<cohort> directly
# instead of the iceberg.serving views, so the cohort is explicit.
#
# Usage: experiments/analytics/run.sh [cohort]          # default 39gb
#        SKL_KUBECTL_CONTEXT=<context> experiments/analytics/run.sh 39gb
set -euo pipefail

repo_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
cohort=${1:-39gb}
[[ "$cohort" =~ ^[0-9]+gb$ ]] || { echo "Cohort must look like 39gb (got: $cohort)" >&2; exit 1; }
namespace=${SKL_KUBERNETES_NAMESPACE:-skl-platform}
kube=(kubectl -n "$namespace")
[[ -z "${SKL_KUBECTL_CONTEXT:-}" ]] || kube+=(--context "$SKL_KUBECTL_CONTEXT")
out_dir="$repo_dir/experiments/analytics/results/gold_$cohort"
mkdir -p "$out_dir"

for file in "$repo_dir"/sql/queries/*.sql "$repo_dir/experiments/analytics/robustness.sql"; do
  base=$(basename "$file" .sql)
  index=0
  # Statements end with ';' on their own line ending; comments are dropped.
  while IFS= read -r -d ';' statement; do
    statement=$(printf '%s\n' "$statement" | sed '/^[[:space:]]*--/d' | sed '/^[[:space:]]*$/d')
    [[ -n "$statement" ]] || continue
    index=$((index + 1))
    sql=${statement//iceberg.serving./iceberg.gold_$cohort.}
    sql=${sql//iceberg.gold_39gb./iceberg.gold_$cohort.}
    sql=${sql//iceberg.silver_39gb./iceberg.silver_$cohort.}
    target="$out_dir/$base.$index.tsv"
    printf '%s\n' "-- $base.$index" >&2
    "${kube[@]}" exec deploy/trino-coordinator -- \
      trino --output-format TSV_HEADER --execute "$sql" >"$target"
    printf '   %s rows -> %s\n' "$(($(wc -l <"$target") - 1))" "${target#"$repo_dir"/}" >&2
  done <"$file"
done
