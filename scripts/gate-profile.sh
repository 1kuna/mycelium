#!/usr/bin/env bash
# Runs inside the profile's isolated source folder, never in the caller checkout.
# gate-quick passes `quick`; its job input gate-selection.tsv replaces Git history.
set -euo pipefail
mode=${1:-full}
case "$mode:$#" in
  full:0|full:1) gate=(full) ;;
  full-piece:2) gate=(full-piece "$2") ;;
  release:*) shift; gate=(release "$@") ;;
  quick:1) gate=(quick --selection gate-selection.tsv) ;;
  *) echo 'usage: scripts/gate-profile.sh [full|full-piece KEY|quick|release PACKAGE...]' >&2; exit 2 ;;
esac
export GATE_FAILURE_REPORT="$PWD/gate-failures.txt"
: > "$GATE_FAILURE_REPORT"
phase=setup
rm -f gate-result.txt
if [[ $mode == full-piece ]]; then
  export GATE_PACKAGE_REPORT="$PWD/gate-packages.json"
  rm -f "$GATE_PACKAGE_REPORT" gate-piece.json
  if [[ ! -s gate-full-plan.json ]]; then
    printf 'missing full gate plan; run MYCE_GATE=linux ./scripts/gate.sh full\n' | tee "$GATE_FAILURE_REPORT" >&2
    exit 2
  fi
  export CGO_ENABLED=1 GOFLAGS=
fi
failed() {
  status=$?
  if [[ $status != 0 && ! -s $GATE_FAILURE_REPORT ]]; then
    if [[ $status -gt 128 ]] && name=$(kill -l "$status" 2>/dev/null); then
      printf 'gate %s %s: signal SIG%s (exit %s)\n' "$mode" "$phase" "$name" "$status" >> "$GATE_FAILURE_REPORT"
    else
      printf 'gate %s %s: exit %s\n' "$mode" "$phase" "$status" >> "$GATE_FAILURE_REPORT"
    fi
  fi
  if [[ $status != 0 ]]; then
    printf '\nWhat failed:\n' >&2
    cat "$GATE_FAILURE_REPORT" >&2
  fi
}
trap failed EXIT
for tool in go git python3 uv; do
  if ! command -v "$tool" >/dev/null; then
    printf 'gate profile: missing required tool: %s\n' "$tool" >&2
    exit 1
  fi
done
# Don't silently skip the serving and agent tests in the locked gate.
[[ $mode == release ]] || python3.11 -c 'import aiohttp, tomli_w'
python3 - "$(go env GOVERSION)" <<'PYTHON'
import re, sys
version = re.match(r"go(\d+)\.(\d+)(?:\.(\d+))?", sys.argv[1])
if version is None or tuple(int(part or 0) for part in version.groups()) < (1, 26, 7):
    raise SystemExit("Go 1.26.7 or newer is required")
PYTHON

# The build and client checks download the full dependency set once.
# Package pieces let Go fetch just the modules their commands need.
if [[ $mode != full-piece || ${gate[1]:-} == checks ]]; then
  go mod download
fi
phase=execution
./scripts/gate.sh "${gate[@]}"
if [[ $mode == full-piece ]]; then
  if [[ ! -s $GATE_PACKAGE_REPORT ]]; then
    echo 'full gate piece returned no package report' >&2
    exit 1
  fi
  arch=$(go env GOARCH)
  python3 scripts/gate_full_plan.py attest gate-full-plan.json "$arch" > gate-piece.json
fi
printf 'gate %s: exit=0\n' "${mode%-piece}" > gate-result.txt
