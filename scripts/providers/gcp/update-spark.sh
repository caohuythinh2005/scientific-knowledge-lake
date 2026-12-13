#!/usr/bin/env bash
# Build and publish only the Spark runner image after a change to src/skl or the Spark Dockerfile.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=scripts/providers/gcp/project-config.sh
source "$repo_dir/scripts/providers/gcp/project-config.sh"
# shellcheck source=scripts/providers/gcp/spark-image.sh
source "$repo_dir/scripts/providers/gcp/spark-image.sh"

tag=gcp-spark
project=${GCP_PROJECT:-}
zone=${GCP_ZONE:-us-central1-a}
dry_run=false

usage() {
  cat <<'EOF_USAGE'
Usage: scripts/providers/gcp/update-spark.sh [OPTIONS]

Build the Spark image from the current checkout (infra/images/spark.Dockerfile, src/skl), push it
to Artifact Registry under a new tag, and record it in output/gcp/spark-<project>.image. Later
run-silver/run-gold/run-cohort and stretch runs use it. Run this once after changing Python job
code or the Spark Dockerfile; shell script changes need no new image. MinIO and Superset images
are untouched (use `make cloud-push` to rebuild every image).

  --project ID  GCP project (default: GCP_PROJECT or local config, then active gcloud project)
  --dry-run     Show the current and target image without building
  -h, --help    Show this help message
EOF_USAGE
}

while (($#)); do
  case "$1" in
    --project)
      (($# >= 2)) && [[ "$2" != -* && -n "$2" ]] || skl_die "$tag" "--project requires a value"
      project=$2
      shift ;;
    --dry-run) dry_run=true ;;
    -h|--help) usage; exit 0 ;;
    *) skl_die "$tag" "Unknown option: $1" ;;
  esac
  shift
done

project=$(skl_gcp_project "$project" "$repo_dir")
[[ "$project" =~ ^[a-z][a-z0-9-]+$ ]] || skl_die "$tag" "Set configs/gcp.local.env or pass --project."
current=$(unset SKL_SPARK_IMAGE; skl_resolve_spark_image "$repo_dir" "$project"; printf '%s' "$SKL_SPARK_IMAGE")
skl_log "$tag" "Current Spark image: ${current:-none}"
if [[ "$dry_run" == true ]]; then
  skl_log "$tag" "Would build $repo_dir/infra/images/spark.Dockerfile for project $project."
  exit 0
fi
skl_require_cmds "$tag" docker gcloud
unset SKL_SPARK_IMAGE
skl_publish_spark_image "$repo_dir" "$project" "$zone"
skl_log "$tag" "Published $SKL_SPARK_IMAGE"
skl_log "$tag" "Saved to $(skl_spark_image_file "$repo_dir" "$project"); runners use it from now on."
