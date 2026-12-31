#!/usr/bin/env bash
# Native checks. Fleet quick supplies its selection. CI runs the release
# modes, and a deploy reads their result for the commit it ships. The
# deploy itself runs release-real-mac, which hosted runners can't.
set -euo pipefail
usage() {
  echo 'usage: scripts/gate.sh [quick [BASE|--selection FILE]|full]' >&2
  echo '       scripts/gate-checks.sh release [--shard I/N PACKAGE | PACKAGE...] | release-real-mac | release-linux [COVERED_PACKAGE...]' >&2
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
  full-piece) shift; [[ $# -ge 1 && -n ${GATE_PACKAGE_REPORT:-} ]] || usage ;;
  release) shift; [[ $# -gt 0 ]] || usage ;;
  release-real-mac) [[ $# == 1 && $(uname -s) == Darwin ]] || usage ;;
  release-linux) [[ $(uname -s) == Linux ]] || usage ;;
  *) usage ;;
esac
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"

source "$repo/scripts/gate-test-home.sh"
python_client=python3.11
if ! command -v "$python_client" >/dev/null; then
  python_client=$(uv python find --offline --no-python-downloads 3.11 2>/dev/null) || python_client=python3.11
fi
if [[ $mode == quick && -z $selection ]]; then
  selection=$scratch/selection.tsv
  python3 scripts/gate-related.py "${2:-origin/main}" > "$selection"
fi

# Keep builds on scratch. Give test binaries ordinary storage for disk
# identity and for the upper layers of nested workers' overlays.
if [[ $OSTYPE == linux* && -n ${MYCE_JOB_ID:-} ]]; then
  export GATE_TEST_TMPDIR=${MYCE_CHECKPOINT_DIR:?missing job checkpoint directory}
fi

# Isolate dev fixtures from installed config and credentials.
for setting in ${!MYCE_@}; do
  unset "$setting"
done
isolate_test_home
export UV_OFFLINE=1 UV_PYTHON_DOWNLOADS=never UV_CACHE_DIR="$scratch/uv" PIXI_HOME="$scratch/pixi"
export GORACE=atexit_sleep_ms=0
export PYTHONDONTWRITEBYTECODE=1

# Linux reports each test binary's disk writes to gate-test-output.py.
test_io=()
if [[ -r /proc/self/io ]]; then
  test_io=(-exec "$repo/scripts/gate-test-io.py")
fi
# Require actual passing tests for each selected package, even when Go
# exits successfully after skipping every test or finding no test files.
release_tests() {
  # A caller's later -timeout wins. In CI a hung test must print its stacks
  # before the job's own 20 minute limit ends the run.
  go test -json -count=1 -vet=off -timeout=30m ${CI:+-timeout=15m} ${test_io[@]+"${test_io[@]}"} "$@"
}
test_output() {
  # CI installs what the tests need, so a skip there must be a known one.
  python3 scripts/gate-test-output.py ${CI:+--expected-skips scripts/gate-expected-skips.txt} "$@"
}
release_linux_tests() {
  # The macOS jobs run the common tests.
  # Run only the tests from the additional files selected for Linux.
  local files names
  IFS=, read -r -a files <<< "$2"
  names=$(go run scripts/gate-test-names.go "$1" "${files[@]}" | paste -sd '|' -) || return 1
  release_tests -p=1 -run "^($names)$" "$1" | test_output "$1" --linux-tests "$2" "$names"
}
if [[ $mode == release ]]; then
  if [[ ${1:-} == --shard ]]; then
    # Deal one package's tests across N machines. Listing them means a new,
    # renamed or deleted test needs no change here.
    [[ $# == 3 && $2 =~ ^[1-9][0-9]*/[1-9][0-9]*$ ]] || usage
    go test -vet=off -list '^Test' "$3" > "$scratch/tests"
    names=$(awk -v i="${2%/*}" -v n="${2#*/}" '/^Test/ && ++seen % n == i % n' "$scratch/tests" | paste -sd '|' -)
    release_tests -run "^($names)$" "$3" | test_output "$3"
  else
    go vet ./...
    release_tests "$@" | test_output "$@"
  fi
  exit 0
fi
if [[ $mode == release-real-mac ]]; then
  packages=$(python3 scripts/gate-related.py --release | python3 -c 'import json, sys; print(*json.load(sys.stdin)["real_mac"])')
  release_tests $packages | test_output $packages
  exit 0
fi
if [[ $mode == release-linux ]]; then
  python3 scripts/gate-related.py --linux-only "${@:2}" > "$scratch/linux.tsv"
  status=0
  while IFS=$'\t' read -r package files; do
    printf '\n== release %s ==\n' "$package"
    release_linux_tests "$package" "$files" || status=1
  done < "$scratch/linux.tsv"
  exit "$status"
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
  go test -race -count=1 -timeout=1h -p=1 -json ${test_io[@]+"${test_io[@]}"} "$@" | python3 "$repo/scripts/gate-test-output.py"
}
go_piece_tests() {
  go test -race -count=1 -timeout=1h -p=1 -json ${test_io[@]+"${test_io[@]}"} -vet=off "$@" |
    python3 "$repo/scripts/gate-test-output.py" --package-report "$GATE_PACKAGE_REPORT" --plan gate-full-plan.json "$@"
}
full_plan() {
  python3 scripts/gate_full_plan.py packages gate-full-plan.json "$1" > "$scratch/full-packages"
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

if [[ $mode == full-piece ]]; then
  step full-plan full_plan "$@"
  [[ $status == 0 ]] || exit "$status"
  if [[ $1 != checks ]]; then
    packages=()
    while IFS= read -r package; do
      packages+=("$package")
    done < "$scratch/full-packages"
    if [[ ${#packages[@]} == 0 ]]; then
      printf '{}\n' > "$GATE_PACKAGE_REPORT"
    else
      step go-tests go_piece_tests "${packages[@]}"
    fi
    exit "$status"
  fi
  printf '{}\n' > "$GATE_PACKAGE_REPORT"
fi

step docs-links python3 scripts/check-doc-links.py
step docs-links-regressions python3 scripts/test-check-doc-links.py
step agent-usage-regressions python3 scripts/test-agent-usage.py
step selector-regressions python3 scripts/test-gate-related.py
step deploy-regressions python3 scripts/test-v7-deploy.py
step profile-regressions python3 scripts/test-go-test-profile.py
step build go build -o "$scratch/myce" ./v7/cmd
if [[ -x $scratch/myce ]]; then
  export MYCE_TEST_CLI="$scratch/myce"
fi
step vet go vet ./...
step deadcode go_deadcode
if [[ $mode == full || $mode == full-piece ]]; then
  step dev-regressions python3 scripts/test-dev.py
  step go-cache-seed-regressions python3 scripts/test-go-cache-seed.py
  if [[ $mode == full ]]; then
    step go-tests go_tests -vet=off ./...
  fi
  step python-client python_tests
  step ci-listener-regressions ci_listener_tests
else
  while IFS=$'\t' read -r package pattern || [[ -n $package ]]; do
    [[ -n $package ]] || continue
    if [[ $package == @python-client ]]; then
      step python-client python_tests
    elif [[ $package == @dev ]]; then
      step dev-regressions python3 scripts/test-dev.py
    elif [[ $package == @go-cache-seed ]]; then
      step go-cache-seed-regressions python3 scripts/test-go-cache-seed.py
    else
      step "quick $package $pattern" go_tests -vet=off -run "$pattern" "./$package"
    fi
  done < "$selection"
fi
exit "$status"
