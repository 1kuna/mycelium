#!/usr/bin/env bash
# Native quick/full checks. Fleet quick supplies an already computed selection.
set -euo pipefail
usage() {
  echo 'usage: scripts/gate.sh [quick [BASE|--selection FILE]|full [--memory-cgroup PATH]|release REPLAY_ARGS...]' >&2
  exit 2
}
mode=${1:-quick}
selection=
memory_cgroup=()
case "$mode" in
  release)
    shift
    ;;
  quick)
    if [[ ${2:-} == --selection ]]; then
      [[ $# == 3 && -s $3 ]] || usage
      selection=$(cd "$(dirname "$3")" && pwd)/$(basename "$3")
    else
      [[ $# -le 2 ]] || usage
    fi
    ;;
  full)
    if [[ ${2:-} == --memory-cgroup && $# == 3 && -n $3 ]]; then
      memory_cgroup=("$3")
    else
      [[ $# == 1 ]] || usage
    fi
    ;;
  *) usage ;;
esac
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"

scratch=$(mktemp -d "${TMPDIR:-/tmp}/myce-gate.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
export GOTOOLCHAIN=local GOTELEMETRY=off GOENV=off GOWORK=off
shared_build=$(go env GOCACHE)
# Parallel worktrees grew the shared build cache by ~55 GB in three hours
# (2026-11-25), and fleet gate jobs left 50.9 GB in a worker's home cache
# (#2655). Trim before and after every run. The next start also trims what a
# killed run left.
trim_build_cache() { python3 "$repo/scripts/trim-go-cache.py" "$shared_build"; }
finish() {
  local result=$? cache_result=0
  trim_build_cache || cache_result=$?
  rm -rf -- "$scratch"
  if [[ $cache_result != 0 && -n ${GATE_FAILURE_REPORT:-} ]]; then
    printf 'go cache: exit %s\n' "$cache_result" >> "$GATE_FAILURE_REPORT"
  fi
  if [[ $result == 0 ]]; then result=$cache_result; fi
  printf 'gate %s: exit=%s\n' "$mode" "$result"
  exit "$result"
}
trap finish EXIT
trim_build_cache
if [[ $mode == release ]]; then
  python3 scripts/gate-release-perf.py "$@"
  exit
fi
shared_modules=$(go env GOMODCACHE)
python_client=python3.11
if ! command -v "$python_client" >/dev/null; then
  python_client=$(uv python find --offline --no-python-downloads 3.11 2>/dev/null) || python_client=python3.11
fi
if [[ $mode == quick && -z $selection ]]; then
  selection=$scratch/selection.tsv
  python3 scripts/gate-related.py "${2:-origin/main}" > "$selection"
fi

# Keep credentials and installed config away from fixtures. Go's normal caches
# are safe to share across checkouts. Let tests own their own process cleanup.
for setting in ${!MYCE_@}; do
  [[ $setting == MYCE_PROCESS_SESSION ]] || unset "$setting"
done
mkdir -p "$scratch"/{home,tmp,gopath}
export HOME="$scratch/home" USERPROFILE="$scratch/home" TMPDIR="$scratch/tmp"
export XDG_CONFIG_HOME="$HOME/.config" XDG_CACHE_HOME="$HOME/.cache" XDG_DATA_HOME="$HOME/.local/share"
export GOCACHE="$shared_build" GOMODCACHE="$shared_modules" GOPATH="$scratch/gopath"
export UV_OFFLINE=1 UV_PYTHON_DOWNLOADS=never UV_CACHE_DIR="$scratch/uv" PIXI_HOME="$scratch/pixi"
# Fixtures explicitly join helper processes, so omit the race runtime's
# one-second exit delay for every child.
export GORACE=atexit_sleep_ms=0
# A selected shared-queue proof must exercise a real disposable database.
export MYCE_GATE_REQUIRE_POSTGRES=1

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
go_tests() {
  go test -race -count=1 -timeout=1h -p=1 -json "$@" | python3 "$repo/scripts/gate-test-output.py"
}
go_core_tests() {
  go test -c -race -vet=off -o "$scratch/myce.test" ./internal/myce || return
  python3 "$repo/scripts/gate-core-tests.py" "$scratch/myce.test" ${memory_cgroup[@]+"${memory_cgroup[@]}"} | python3 "$repo/scripts/gate-test-output.py"
}
go_other_tests() {
  local packages package
  local -a selected=()
  packages=$(go list ./...) || return
  while IFS= read -r package; do
    [[ $package == mycelium/internal/myce ]] || selected+=("$package")
  done <<< "$packages"
  go_tests -vet=off "${selected[@]}"
}
# A directory with its own go.mod (scripts/queue-qualify) is a separate
# module that ./... at the root skips; vet and test it from inside.
module_tests() {
  local dir=$1
  shift
  (cd "$dir" && go vet ./... && go_tests -vet=off "$@" ./...)
}
python_tests() {
  PYTHONPATH="$repo/clients/python/src:$repo/clients/python/tests" "$python_client" -m unittest "$@"
}
ci_listener_tests() {
  # The worker's background command wrapper can start the gate with SIGINT
  # ignored. Give the listener the normal interrupt disposition of a CI step.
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
step profile-regressions python3 scripts/test-go-test-profile.py
step release-replay-verdict python3 scripts/test-gate-release-perf.py
step build go build -o "$scratch/myce" ./cmd/myce
if [[ -x $scratch/myce ]]; then
  export MYCE_TEST_CLI="$scratch/myce"
fi
step vet go vet ./...
if [[ $mode == full ]]; then
  step ci-listener-regressions ci_listener_tests
  step go-tests-core go_core_tests
  step go-tests go_other_tests
  while IFS= read -r module; do
    step "go-tests ${module%/go.mod}" module_tests "${module%/go.mod}"
  done < <(find scripts -name go.mod -mindepth 2 | sort)
  step python-client python_tests discover -s clients/python/tests
  step upgrade-compat-regressions python3 scripts/test-upgrade-compat.py
  step upgrade-compat python3 scripts/upgrade-compat.py run
else
  while IFS=$'\t' read -r package pattern || [[ -n $package ]]; do
    [[ -n $package ]] || continue
    case "$package" in
      @python-client)
        step python-client python_tests "$pattern"
        ;;
      *)
        if [[ -f $package/go.mod ]]; then
          step "quick $package $pattern" module_tests "$package" -run "$pattern"
        else
          step "quick $package $pattern" go_tests -vet=off -run "$pattern" "./$package"
        fi
        ;;
    esac
  done < "$selection"
fi
exit "$status"
