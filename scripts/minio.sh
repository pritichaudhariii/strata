#!/usr/bin/env bash
# Starts a local S3-compatible object store (MinIO) on :9000 and creates the "strata" bucket.
# Data lives under ~/.strata-data/minio. Stop it with: scripts/minio.sh stop
set -euo pipefail
DATA="${STRATA_DATA:-$HOME/.strata-data/minio}"
case "${1:-start}" in
  start)
    mkdir -p "$DATA"
    if ! curl -fs http://127.0.0.1:9000/minio/health/live >/dev/null 2>&1; then
      MINIO_ROOT_USER=strata MINIO_ROOT_PASSWORD=stratastrata \
        nohup minio server "$DATA" --address 127.0.0.1:9000 --console-address 127.0.0.1:9001 \
        >"$DATA/../minio.log" 2>&1 &
      echo $! > "$DATA/../minio.pid"
      for _ in $(seq 1 30); do
        curl -fs http://127.0.0.1:9000/minio/health/live >/dev/null 2>&1 && break
        sleep 1
      done
    fi
    mc alias set strata http://127.0.0.1:9000 strata stratastrata >/dev/null
    mc mb --ignore-existing strata/strata >/dev/null
    echo "MinIO ready: s3a://strata/ at http://127.0.0.1:9000 (user strata)"
    ;;
  stop)
    [ -f "$DATA/../minio.pid" ] && kill "$(cat "$DATA/../minio.pid")" 2>/dev/null || true
    rm -f "$DATA/../minio.pid"
    ;;
  reset)
    mc rm -r --force strata/strata >/dev/null 2>&1 || true
    mc mb --ignore-existing strata/strata >/dev/null
    ;;
esac
