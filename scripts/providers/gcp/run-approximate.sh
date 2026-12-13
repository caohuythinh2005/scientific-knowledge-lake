#!/usr/bin/env bash
# Stretch requirement "Approximate algorithms": suite approximate on one or more GKE cohorts.
set -euo pipefail

provider_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

usage() {
  cat <<'EOF'
Usage: scripts/providers/gcp/run-approximate.sh <COHORT|all>... [OPTIONS]

Approximate algorithms: exact COUNT DISTINCT versus HyperLogLog++ distinct
authors for one publication year.
Run update-spark.sh first after changing Python job code. Silver is read, never written. Evidence is copied to
experiments/stretch/results/openalex/<COHORT>/<RUN>.json.

  --year YEAR         Publication year (default: 2023)
  --repetitions N     Measured repetitions (default: 3)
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
    --suite) echo "[stretch] run-approximate.sh always runs suite approximate." >&2; exit 2 ;;
  esac
done
(($#)) || { usage >&2; exit 2; }
exec "$provider_dir/run-stretch.sh" "$@" --suite approximate
