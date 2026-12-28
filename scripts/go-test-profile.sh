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
scripts=$(cd "$(dirname "$0")" && pwd)
go mod download
exec python3 "$scripts/gate-go-cache.py" bash -c '
set -eu
source "$0/gate-test-home.sh"
isolate_test_home
set +e
go test -json -p 2 -parallel 4 -timeout 15m "$@" 2>&1 | tee go-test-log.jsonl
statuses=("${PIPESTATUS[@]}")
set -e
printf "go test: exit=%s\n" "${statuses[0]}" > go-test-result.txt
if (( statuses[0] != 0 )); then exit "${statuses[0]}"; fi
exit "${statuses[1]}"
' "$scripts" "$@"
