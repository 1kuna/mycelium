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
scratch=$(mktemp -d "${TMPDIR:-/tmp}/myce-gate.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
if [[ $mode == full ]]; then
  myce run --summary --entry mycelium-gate-full-linux --out "$scratch"
  shopt -s nullglob
  receipts=("$scratch"/*/gate-result.txt)
  if (( ${#receipts[@]} == 0 )); then
    echo 'full gate returned no piece receipts' >&2
    exit 1
  fi
  for receipt in "${receipts[@]}"; do
    printf 'gate full: exit=0\n' | cmp - "$receipt"
    [[ -s ${receipt%/*}/gate-packages.json ]]
  done
  exit 0
fi
if [[ -z $selection ]]; then
  selection="$scratch/gate-selection.tsv"
  GOOS=linux GOCACHE="$scratch/go-build" GOTMPDIR="$scratch" \
    python3 scripts/gate-related.py "${2:-origin/main}" > "$selection"
fi
myce run --entry mycelium-gate-quick --out "$scratch" --input "gate-selection.tsv=$selection"
printf 'gate %s: exit=0\n' "$mode" | cmp - "$scratch/gate-result.txt"
