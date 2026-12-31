#!/usr/bin/env bash
# Route development checks before acquiring a local Go cache lock.
set -euo pipefail
scripts=$(cd "$(dirname "$0")" && pwd)
export GOTOOLCHAIN=auto GOTELEMETRY=off GOENV=off GOWORK=off
target=native
if [[ -z ${MYCE_JOB_ID:-} && -e $scripts/../.git ]]; then
  target=${MYCE_GATE:-$(git -C "$scripts/.." config --local --default native --get mycelium.gate)}
fi
case "$target" in
  native)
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
unset MYCE_NOTIFY
if [[ $mode == full ]]; then
  # Each piece checks its own receipt. The parent waits for every piece.
  exec myce run --summary --entry mycelium-gate-full-linux
fi
scratch=$(mktemp -d "${TMPDIR:-/tmp}/myce-gate.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
if [[ -z $selection ]]; then
  selection="$scratch/gate-selection.tsv"
  GOOS=linux GOCACHE="$scratch/go-build" GOTMPDIR="$scratch" \
    python3 scripts/gate-related.py "${2:-origin/main}" > "$selection"
fi
myce run --entry mycelium-gate-quick --out "$scratch" --input "gate-selection.tsv=$selection"
printf 'gate %s: exit=0\n' "$mode" | cmp - "$scratch/gate-result.txt"
