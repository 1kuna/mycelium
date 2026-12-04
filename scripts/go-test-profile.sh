#!/usr/bin/env bash
# Profile arguments append literally to go test; preserve its status and output.
set -euo pipefail
for tool in go git python3 uv; do command -v "$tool" >/dev/null; done
# Keep the shared Go build cache bounded on fleet hosts, as scripts/gate.sh does (#2655).
build_cache=$(go env GOCACHE)
trim_build_cache() { python3 "$(dirname "$0")/trim-go-cache.py" "$build_cache"; }
finish() {
  local status=$? cache_status=0
  trim_build_cache || cache_status=$?
  if [[ $status == 0 ]]; then status=$cache_status; fi
  exit "$status"
}
trap finish EXIT
trim_build_cache
go mod download
set +e
go test -json -p 2 -parallel 4 -timeout 15m "$@" 2>&1 | tee go-test-log.jsonl
status=${PIPESTATUS[0]}
set -e
printf 'go test: exit=%s\n' "$status" > go-test-result.txt
exit "$status"
