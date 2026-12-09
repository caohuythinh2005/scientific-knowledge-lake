#!/usr/bin/env bash
# Part 2: prepare the 5 GB OpenAlex cohort end to end on the active Kubernetes cluster.
#   lock (skl plan, only if missing) -> Bronze ingest -> Silver (silver_05gb) -> Gold (gold_05gb)
# Each stage submits one Job through scripts/kubernetes/submit.py and waits for it. Job names are
# unique per run (PREFIX) because Kubernetes Job names cannot be reused. Writes the dataset ID and
# namespaces to output/kubernetes/cohort-05gb.env for experiments/partitioning/run.sh.
#
# Usage: experiments/partitioning/prepare_05gb.sh            # all stages
#        SKIP_INGEST=true experiments/partitioning/prepare_05gb.sh   # Bronze already archived
#        DRY_RUN=true experiments/partitioning/prepare_05gb.sh       # print the commands only
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
skl_load_images_env || true

TAG="prepare-05gb"
NAMESPACE=${SKL_KUBERNETES_NAMESPACE:-skl-platform}
RECIPE=${RECIPE:-configs/scale/05gb.json}
LOCK=${LOCK:-configs/scale/05gb.lock.json}
SILVER_NAMESPACE=${SKL_SILVER_NAMESPACE:-silver_05gb}
GOLD_NAMESPACE=${SKL_GOLD_NAMESPACE:-gold_05gb}
PREFIX=${PREFIX:-"c05-$(date -u +%m%d%H%M)"}
SKIP_INGEST=${SKIP_INGEST:-false}
DRY_RUN=${DRY_RUN:-false}
INGEST_TIMEOUT=${INGEST_TIMEOUT:-3600}
SPARK_TIMEOUT=${SPARK_TIMEOUT:-3600}
OUT_ENV="$repo_dir/output/kubernetes/cohort-05gb.env"

PYTHON_BIN="$repo_dir/.venv/bin/python"
[[ -x "$PYTHON_BIN" ]] || PYTHON_BIN=$(command -v python3 || command -v python)
SKL_BIN="$repo_dir/.venv/bin/skl"
[[ -x "$SKL_BIN" ]] || SKL_BIN=skl

run() {
  if [[ "$DRY_RUN" == true ]]; then printf '[dry-run] %s\n' "$*"; else "$@"; fi
}

# Poll a Job until it succeeds or fails, so a failed Job stops the script immediately instead of
# waiting out a long `kubectl wait` timeout.
wait_job() {
  local job=$1 timeout=$2 waited=0 succeeded failed
  [[ "$DRY_RUN" == true ]] && { echo "[dry-run] wait for job/$job"; return 0; }
  while ((waited < timeout)); do
    succeeded=$(kubectl -n "$NAMESPACE" get "job/$job" -o jsonpath='{.status.succeeded}' 2>/dev/null || true)
    failed=$(kubectl -n "$NAMESPACE" get "job/$job" -o jsonpath='{.status.failed}' 2>/dev/null || true)
    if [[ "${succeeded:-0}" == "1" ]]; then skl_log "$TAG" "job/$job completed"; return 0; fi
    if [[ -n "${failed:-}" && "${failed:-0}" != "0" ]]; then
      kubectl -n "$NAMESPACE" logs "job/$job" --tail=40 >&2 || true
      skl_die "$TAG" "job/$job failed (logs above)"
    fi
    sleep 15
    waited=$((waited + 15))
  done
  skl_die "$TAG" "job/$job did not finish within ${timeout}s"
}

if [[ ! -f "$LOCK" ]]; then
  skl_log "$TAG" "Locking the cohort (reads OpenAlex manifests only, no shard downloads)..."
  run "$SKL_BIN" plan "$LOCK" --recipe "$RECIPE"
fi
DATASET_ID=$("$PYTHON_BIN" -c 'import sys; from skl.ingestion.openalex_downloader import LockedSubset; print(LockedSubset.model_validate_json(open(sys.argv[1], "rb").read()).dataset_id)' "$LOCK")
skl_log "$TAG" "dataset=$DATASET_ID silver=$SILVER_NAMESPACE gold=$GOLD_NAMESPACE prefix=$PREFIX"

submit() { run "$PYTHON_BIN" "$repo_dir/scripts/kubernetes/submit.py" "$@"; }

if [[ "$SKIP_INGEST" != true ]]; then
  submit --locked-manifest "$LOCK" "$PREFIX-ingest" ingest
  wait_job "$PREFIX-ingest" "$INGEST_TIMEOUT"
fi

submit "$PREFIX-silver" silver "$DATASET_ID" "$PREFIX-silver" -- --namespace "$SILVER_NAMESPACE"
wait_job "$PREFIX-silver" "$SPARK_TIMEOUT"

submit "$PREFIX-gold" gold "$DATASET_ID" "$PREFIX-gold" -- \
  --silver-namespace "$SILVER_NAMESPACE" --gold-namespace "$GOLD_NAMESPACE"
wait_job "$PREFIX-gold" "$SPARK_TIMEOUT"

if [[ "$DRY_RUN" != true ]]; then
  mkdir -p "$(dirname "$OUT_ENV")"
  cat >"$OUT_ENV" <<EOF
SKL_DATASET_ID=$DATASET_ID
SKL_SILVER_NAMESPACE=$SILVER_NAMESPACE
SKL_GOLD_NAMESPACE=$GOLD_NAMESPACE
SKL_COHORT_PREFIX=$PREFIX
EOF
  skl_log "$TAG" "Wrote $OUT_ENV"
fi
