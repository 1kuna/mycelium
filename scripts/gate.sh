#!/usr/bin/env bash
# Native quick/full checks.
set -euo pipefail
scripts=$(cd "$(dirname "$0")" && pwd)
export GOTOOLCHAIN=local GOTELEMETRY=off GOENV=off GOWORK=off
exec python3 "$scripts/gate-go-cache.py" bash "$scripts/gate-checks.sh" "$@"
