#!/usr/bin/env bash
# Runs one benchmark with a local Spark. Usage: scripts/run.sh <strata args...>
#   scripts/run.sh run --format hudi-mor-rli --rows 2000000 --batches 10 --keys uuid \
#       --root s3a://strata --results results/e2.jsonl --label e2
# Needs: JDK 17, Spark 3.5 (SPARK_HOME), the shaded jar (mvn -DskipTests package), and for s3a:// MinIO
# (scripts/minio.sh).
set -euo pipefail
cd "$(dirname "$0")/.."
SPARK_HOME="${SPARK_HOME:-$HOME/.strata-tools/spark-3.5.7-bin-hadoop3}"
JAR="${STRATA_JAR:-target/strata-0.1.0-all.jar}"
export STRATA_S3_ENDPOINT="${STRATA_S3_ENDPOINT:-http://127.0.0.1:9000}"
exec "$SPARK_HOME/bin/spark-submit" \
  --class io.strata.Main \
  --master "${STRATA_MASTER:-local[6]}" \
  --driver-memory "${STRATA_DRIVER_MEMORY:-3g}" \
  --conf spark.driver.maxResultSize=512m \
  "$JAR" "$@"
