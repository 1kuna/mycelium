#!/usr/bin/env bash
# Profile arguments append literally to go test; preserve its status and output.
set -euo pipefail
missing=0
for tool in go git python3 uv; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    printf 'go test: missing required tool: %s\n' "$tool" >&2
    missing=1
  fi
done
if (( missing )); then exit 127; fi
# Keep the shared Go build cache bounded on fleet hosts, as scripts/gate.sh does (#2655).
build_cache=$(go env GOCACHE)
trim_build_cache() { python3 "$(dirname "$0")/trim-go-cache.py" "$build_cache" || true; }
trim_build_cache
trap trim_build_cache EXIT
go mod download
set +e
go test -json -p 2 -parallel 4 -timeout 15m "$@" 2>&1 | tee go-test-log.jsonl
status=${PIPESTATUS[0]}
set -e
printf 'go test: exit=%s\n' "$status" > go-test-result.txt
exit "$status"
