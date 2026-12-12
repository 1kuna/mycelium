#!/usr/bin/env bash
# Native checks. Fleet quick and the release script supply their selections.
set -euo pipefail
usage() {
  echo 'usage: scripts/gate.sh [quick [BASE|--selection FILE]|full|release [PACKAGE...]]' >&2
  exit 2
}
mode=${1:-quick}
selection=
case "$mode" in
  quick)
    if [[ ${2:-} == --selection ]]; then
      [[ $# == 3 && -s $3 ]] || usage
      selection=$(cd "$(dirname "$3")" && pwd)/$(basename "$3")
    else
      [[ $# -le 2 ]] || usage
    fi
    ;;
  full) [[ $# == 1 ]] || usage ;;
  release) shift ;;
  *) usage ;;
esac
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"

scratch=$(mktemp -d "${TMPDIR:-/tmp}/myce-gate.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
shared_modules=$(go env GOMODCACHE)
python_client=python3.11
if ! command -v "$python_client" >/dev/null; then
  python_client=$(uv python find --offline --no-python-downloads 3.11 2>/dev/null) || python_client=python3.11
fi
if [[ $mode == quick && -z $selection ]]; then
  selection=$scratch/selection.tsv
  python3 scripts/gate-related.py "${2:-origin/main}" > "$selection"
fi

# Isolate dev fixtures from installed config and credentials.
for setting in ${!MYCE_@}; do
  unset "$setting"
done
mkdir -p "$scratch"/{home,tmp,gopath}
export HOME="$scratch/home" USERPROFILE="$scratch/home" TMPDIR="$scratch/tmp"
export XDG_CONFIG_HOME="$HOME/.config" XDG_CACHE_HOME="$HOME/.cache" XDG_DATA_HOME="$HOME/.local/share"
export GOMODCACHE="$shared_modules" GOPATH="$scratch/gopath"
export UV_OFFLINE=1 UV_PYTHON_DOWNLOADS=never UV_CACHE_DIR="$scratch/uv" PIXI_HOME="$scratch/pixi"
export GORACE=atexit_sleep_ms=0
export PYTHONDONTWRITEBYTECODE=1

# Require actual passing tests for each selected package, even when Go
# exits successfully after skipping every test or finding no test files.
release_tests() {
  go test -json -count=1 -p=1 -vet=off "$@"
}
release_linux_tests() {
  release_tests "$1" | python3 scripts/gate-test-output.py "$1" --linux-files "$2"
}
if [[ $mode == release ]]; then
  go vet ./...
  # Keep the non-race latency checks free of competing package suites.
  if (( $# )); then
    release_tests "$@" | python3 scripts/gate-test-output.py "$@"
  fi
  exit 0
fi

status=0
step() {
  local label=$1 code=0
  shift
  printf '\n== %s ==\n' "$label"
  "$@" || code=$?
  if [[ $code != 0 ]]; then
    status=1
    printf '%s: exit %s\n' "$label" "$code" >&2
    if [[ -n ${GATE_FAILURE_REPORT:-} ]]; then
      printf '%s: exit %s\n' "$label" "$code" >> "$GATE_FAILURE_REPORT"
    fi
  fi
}
go_deadcode() {
  go build -o "$scratch/deadcode" golang.org/x/tools/cmd/deadcode || return
  python3 scripts/gate-deadcode.py "$scratch/deadcode"
}
go_tests() {
  go test -race -count=1 -timeout=1h -p=1 -json "$@" | python3 "$repo/scripts/gate-test-output.py"
}
python_tests() {
  PYTHONPATH="$repo/clients/python/src:$repo/clients/python/tests" "$python_client" -m unittest discover -s clients/python/tests
}
ci_listener_tests() {
  # A worker's command wrapper can start the gate with SIGINT ignored.
  python3 -c '
import os
import signal
import sys

signal.signal(signal.SIGINT, signal.SIG_DFL)
os.execv(sys.executable, [sys.executable, *sys.argv[1:]])
' "$repo/scripts/test-myce-ci.py" --dev "$scratch/myce"
}

step docs-links python3 scripts/check-doc-links.py
step docs-links-regressions python3 scripts/test-check-doc-links.py
step selector-regressions python3 scripts/test-gate-related.py
step deploy-regressions python3 scripts/test-v7-deploy.py
step profile-regressions python3 scripts/test-go-test-profile.py
step build go build -o "$scratch/myce" ./v7/cmd
if [[ -x $scratch/myce ]]; then
  export MYCE_TEST_CLI="$scratch/myce"
fi
step vet go vet ./...
step deadcode go_deadcode
if [[ $mode == full ]]; then
  step go-tests go_tests -vet=off ./...
  step python-client python_tests
  step ci-listener-regressions ci_listener_tests
else
  while IFS=$'\t' read -r package pattern linux_files || [[ -n $package ]]; do
    [[ -n $package ]] || continue
    if [[ $package == @python-client ]]; then
      step python-client python_tests
    elif [[ $package == @release-linux ]]; then
      [[ $(uname -s) == Linux && $pattern == ./* && -n $linux_files ]] || usage
      step "release $pattern" release_linux_tests "$pattern" "$linux_files"
    else
      step "quick $package $pattern" go_tests -vet=off -run "$pattern" "./$package"
    fi
  done < "$selection"
fi
exit "$status"
