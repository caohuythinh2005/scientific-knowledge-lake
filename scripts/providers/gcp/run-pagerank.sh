#!/usr/bin/env bash
# Stretch requirement "Bounded citation PageRank": suite pagerank on one or more GKE cohorts.
set -euo pipefail

provider_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

usage() {
  cat <<'EOF'
Usage: scripts/providers/gcp/run-pagerank.sh <COHORT|all>... [OPTIONS]

Bounded citation PageRank: DataFrame PageRank on the in-cohort citation graph
for a fixed number of iterations.
Run update-spark.sh first after changing Python job code. Silver is read, never written. Evidence is copied to
experiments/stretch/results/openalex/<COHORT>/<RUN>.json.

  --max-vertices N    0 = full citation graph (default); N = the N most-cited works
  --iterations N      Fixed iteration bound (default: 10, at most 30)
  --resume            Resume the worker pool if it has no nodes
  --project ID        GCP project (default: configs/gcp.local.env)
  --timeout SECONDS   Maximum wait per Job (default: 7200)
  --fetch RUN         Only copy the evidence of an existing run (one cohort)
  --dry-run           Check the Silver inputs and print the submission
  -h, --help          Show this help message
EOF
}

for arg in "$@"; do
  case "$arg" in
    -h|--help) usage; exit 0 ;;
    --suite) echo "[stretch] run-pagerank.sh always runs suite pagerank." >&2; exit 2 ;;
  esac
done
(($#)) || { usage >&2; exit 2; }
exec "$provider_dir/run-stretch.sh" "$@" --suite pagerank
