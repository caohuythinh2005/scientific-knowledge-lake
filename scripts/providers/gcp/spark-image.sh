#!/usr/bin/env bash
# Shared Spark-only publishing for the GKE job runners.

skl_publish_spark_image() {
  local repo_dir=$1 project=$2 zone=$3
  local region registry repository image_file
  region=${GCP_REGION:-${zone%-*}}
  registry="$region-docker.pkg.dev"
  repository=${GAR_REPOSITORY:-skl}
  image_file="$repo_dir/output/gcp/stretch-spark-$project.image"
  export SKL_SPARK_IMAGE="$registry/$project/$repository/spark:stretch-$(date -u +%Y%m%d-%H%M%S)-$$"
  gcloud auth configure-docker "$registry" --quiet
  docker build --platform linux/amd64 -f "$repo_dir/infra/images/spark.Dockerfile" \
    -t "$SKL_SPARK_IMAGE" "$repo_dir"
  docker push "$SKL_SPARK_IMAGE"
  mkdir -p "$(dirname "$image_file")"
  printf '%s\n' "$SKL_SPARK_IMAGE" >"$image_file"
}
