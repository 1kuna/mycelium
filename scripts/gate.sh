#!/usr/bin/env bash
# Native quick/full checks and release replay.
set -euo pipefail
scripts=$(cd "$(dirname "$0")" && pwd)
export GOTOOLCHAIN=local GOTELEMETRY=off GOENV=off GOWORK=off
if [[ ${1:-} == release ]]; then
  shift
  exec python3 "$scripts/gate-go-cache.py" python3 "$scripts/gate-release-perf.py" "$@"
fi
exec python3 "$scripts/gate-go-cache.py" bash "$scripts/gate-checks.sh" "$@"
