#!/usr/bin/env bash
# Spark runner image shared by the GKE job runners (sourced, not executed).
#
# update-spark.sh publishes a Spark-only image and records it in output/gcp/spark-<project>.image.
# A full `make cloud-push` records all images in output/images.env. Runners use SKL_SPARK_IMAGE
# when set, otherwise whichever of the two records is newer.

skl_spark_image_file() {
  printf '%s/output/gcp/spark-%s.image' "$1" "$2"
}

skl_publish_spark_image() {
  local repo_dir=$1 project=$2 zone=$3
  local region registry repository image_file
  region=${GCP_REGION:-${zone%-*}}
  registry="$region-docker.pkg.dev"
  repository=${GAR_REPOSITORY:-skl}
  image_file=$(skl_spark_image_file "$repo_dir" "$project")
  export SKL_SPARK_IMAGE="$registry/$project/$repository/spark:runner-$(date -u +%Y%m%d-%H%M%S)-$$"
  gcloud auth configure-docker "$registry" --quiet
  docker build --platform linux/amd64 -f "$repo_dir/infra/images/spark.Dockerfile" \
    -t "$SKL_SPARK_IMAGE" "$repo_dir"
  docker push "$SKL_SPARK_IMAGE"
  mkdir -p "$(dirname "$image_file")"
  printf '%s\n' "$SKL_SPARK_IMAGE" >"$image_file"
}

skl_resolve_spark_image() {
  local repo_dir=$1 project=$2
  local image_file images_env="$repo_dir/output/images.env"
  [[ -z "${SKL_SPARK_IMAGE:-}" ]] || { export SKL_SPARK_IMAGE; return 0; }
  image_file=$(skl_spark_image_file "$repo_dir" "$project")
  # Earlier versions recorded the Spark-only image under this name.
  [[ -s "$image_file" ]] || image_file="$repo_dir/output/gcp/stretch-spark-$project.image"
  if [[ -s "$image_file" && ( ! -f "$images_env" || "$image_file" -nt "$images_env" ) ]]; then
    read -r SKL_SPARK_IMAGE <"$image_file"
  elif [[ -f "$images_env" ]]; then
    SKL_SPARK_IMAGE=$(
      # shellcheck disable=SC1090
      source "$images_env" && printf '%s' "${SKL_SPARK_IMAGE:-}"
    )
  fi
  export SKL_SPARK_IMAGE
}
