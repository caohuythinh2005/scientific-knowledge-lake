#!/usr/bin/env bash
set -euo pipefail

provider_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
case "${1:-}" in
  -h|--help|'') exec "$provider_dir/run-cohort.sh" --help ;;
esac
exec "$provider_dir/run-cohort.sh" "$@" --stage silver
