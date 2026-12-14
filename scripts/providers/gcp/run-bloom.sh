#!/usr/bin/env bash
# Stretch requirement "Bloom filters/data skipping": suite data-skipping on one or more GKE cohorts.
set -euo pipefail

provider_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

usage() {
  cat <<'EOF'
Usage: scripts/providers/gcp/run-bloom.sh <COHORT|all>... [OPTIONS]

Bloom filters/data skipping: Trino equality scans with and without Parquet Bloom
filters on work_id.
Run update-spark.sh first after changing Python job code. Silver is read, never written. Evidence is copied to
experiments/stretch/results/openalex/<COHORT>/<RUN>.json.

  --file-partitions N Write partitions for the Bloom filter table (default: 16)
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
    --suite) echo "[stretch] run-bloom.sh always runs suite data-skipping." >&2; exit 2 ;;
  esac
done
(($#)) || { usage >&2; exit 2; }
exec "$provider_dir/run-stretch.sh" "$@" --suite data-skipping
