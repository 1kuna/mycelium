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
out=
usage() {
  echo 'usage: scripts/gate.sh [quick [BASE|--selection FILE]|full [--out DIR]]' >&2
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
  full)
    if [[ ${2:-} == --out ]]; then
      [[ $# == 3 && -n $3 ]] || usage
      mkdir -p -- "$3"
      out=$(cd -- "$3" && pwd)
      if [[ -n $(find "$out" -mindepth 1 -maxdepth 1 -print -quit) ]]; then
        echo 'full gate --out requires an empty directory' >&2
        exit 2
      fi
    else
      [[ $# == 1 ]] || usage
    fi ;;
  *) usage ;;
esac
cd "$scripts/.."
unset MYCE_NOTIFY
scratch=$(mktemp -d "${TMPDIR:-/tmp}/myce-gate.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
if [[ $mode == full ]]; then
  plan="$scratch/gate-full-plan.json"
  python3 scripts/gate_full_plan.py create > "$plan"
  out=${out:-"$scratch/results"}
  myce run --summary --entry mycelium-gate-full-linux --out "$out" --input "gate-full-plan.json=$plan"
  python3 scripts/gate_full_receipts.py "$out" "$plan"
  cp -- "$plan" "$out/gate-full-plan.json"
  exit 0
fi
if [[ -z $selection ]]; then
  selection="$scratch/gate-selection.tsv"
  GOOS=linux GOCACHE="$scratch/go-build" GOTMPDIR="$scratch" \
    python3 scripts/gate-related.py "${2:-origin/main}" > "$selection"
fi
myce run --entry mycelium-gate-quick --out "$scratch" --input "gate-selection.tsv=$selection"
printf 'gate %s: exit=0\n' "$mode" | cmp - "$scratch/gate-result.txt"
