#!/usr/bin/env bash
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
jar=${SKL_ICEBERG_TEST_JAR:-"$repo_dir/output/dependencies/iceberg-spark-runtime-3.5_2.12-1.9.2.jar"}
if [[ ! -s "$jar" ]]; then
  mkdir -p "$(dirname "$jar")"
  tmp_jar=$(mktemp "$(dirname "$jar")/iceberg.XXXXXX")
  trap 'rm -f "$tmp_jar"' EXIT
  central=https://repo.maven.apache.org/maven2/org/apache/iceberg
  artifact=iceberg-spark-runtime-3.5_2.12
  curl --fail --location --silent --show-error \
    "$central/$artifact/1.9.2/$artifact-1.9.2.jar" -o "$tmp_jar"
  mv "$tmp_jar" "$jar"
fi
export SKL_SPARK_INTEGRATION=1
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS="--jars $jar --conf spark.sql.shuffle.partitions=4 pyspark-shell"
pytest tests/integration
