#!/usr/bin/env bash
# Route development checks before acquiring a local Go cache lock.
set -euo pipefail
scripts=$(cd "$(dirname "$0")" && pwd)
export GOTOOLCHAIN=local GOTELEMETRY=off GOENV=off GOWORK=off
target=native
if [[ -z ${MYCE_JOB_ID:-} && ${1:-quick} != release && -e $scripts/../.git ]]; then
  target=${MYCE_GATE:-$(git -C "$scripts/.." config --local --default native --get mycelium.gate)}
fi
case "$target" in
  native)
    if [[ ${1:-quick} == release && $(uname -s) == Darwin ]]; then
      exec python3 "$scripts/gate-go-cache.py" --test-slot bash "$scripts/gate-checks.sh" "$@"
    fi
    exec python3 "$scripts/gate-go-cache.py" bash "$scripts/gate-checks.sh" "$@" ;;
  linux) ;;
  *) echo 'mycelium.gate must be linux or native' >&2; exit 2 ;;
esac

mode=${1:-quick}
selection=
usage() {
  echo 'usage: scripts/gate.sh [quick [BASE|--selection FILE]|full]' >&2
  exit 2
}
case "$mode" in
  quick)
    if [[ ${2:-} == --selection ]]; then
      [[ $# == 3 && -s $3 ]] || usage
      selection=$(cd "$(dirname "$3")" && pwd)/$(basename "$3")
    else
      [[ $# -le 2 ]] || usage
    fi ;;
  full) [[ $# == 1 ]] || usage ;;
  *) usage ;;
esac
cd "$scripts/.."
# myce checks the source tree but excludes the adapter from its dirty check.
git diff --quiet HEAD -- .mycelium/adapter.yaml || {
  echo 'Commit the gate adapter before submitting a fleet gate.' >&2
  exit 1
}
scratch=$(mktemp -d "${TMPDIR:-/tmp}/myce-gate.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
unset MYCE_NOTIFY
if [[ $mode == quick ]]; then
  if [[ -z $selection ]]; then
    selection="$scratch/gate-selection.tsv"
    GOOS=linux GOCACHE="$scratch/go-build" GOTMPDIR="$scratch" \
      python3 scripts/gate-related.py "${2:-origin/main}" > "$selection"
  fi
  myce run --entry mycelium-gate-quick --out "$scratch" --input "gate-selection.tsv=$selection"
else
  myce run --entry mycelium-gate-full-linux --out "$scratch"
fi
printf 'gate %s: exit=0\n' "$mode" | cmp - "$scratch/gate-result.txt"
