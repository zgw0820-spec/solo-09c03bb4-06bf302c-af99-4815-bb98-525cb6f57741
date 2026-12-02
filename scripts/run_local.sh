#!/usr/bin/env bash
# 无 Docker 时本地直跑三个进程：主镜像 :8001、备镜像 :8002、代理 :8080
set -euo pipefail

cd "$(dirname "$0")/.."
PY=.venv/bin/python
[ -x "$PY" ] || PY=python3

export PROXY_TOTAL_TIMEOUT="${PROXY_TOTAL_TIMEOUT:-3.0}"
export PROXY_PRIMARY_WAIT="${PROXY_PRIMARY_WAIT:-1.0}"
export PROXY_BACKUP_MAX_INFLIGHT="${PROXY_BACKUP_MAX_INFLIGHT:-2}"
export PRIMARY_URL="http://127.0.0.1:8001"
export BACKUP_URL="http://127.0.0.1:8002"

echo "starting primary mirror on :8001"
MIRROR_ROLE=primary SERVICE_NAME=primary-mirror \
  "$PY" -m uvicorn mirror.app:app --host 127.0.0.1 --port 8001 &
PID1=$!
echo "starting backup mirror on :8002"
MIRROR_ROLE=backup SERVICE_NAME=backup-mirror \
  "$PY" -m uvicorn mirror.app:app --host 127.0.0.1 --port 8002 &
PID2=$!
echo "starting proxy on :8080 (total=${PROXY_TOTAL_TIMEOUT}s wait=${PROXY_PRIMARY_WAIT}s slots=${PROXY_BACKUP_MAX_INFLIGHT})"
"$PY" -m uvicorn proxy.app:app --host 127.0.0.1 --port 8080 &
PID3=$!

cleanup() {
  kill "$PID1" "$PID2" "$PID3" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

wait
