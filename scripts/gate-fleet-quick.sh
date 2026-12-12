#!/usr/bin/env bash
# Usage: scripts/gate-fleet-quick.sh [--linux] [BASE|--selection FILE]
# Run the Linux leg alone or both Linux and Darwin. Propagate failures.
# Commit first: each leg's source is HEAD.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
linux=false
if [[ ${1:-} == --linux ]]; then
  linux=true
  shift
fi
if [[ ${1:-} == --selection ]]; then
  [[ $# == 2 && -s $2 ]] || exit 2
  selection=$(cd "$(dirname "$2")" && pwd)/$(basename "$2")
else
  (( $# <= 1 )) || exit 2
  scratch=$(mktemp -d "${TMPDIR:-/tmp}/myce-selection.XXXXXXXX")
  trap 'rm -rf -- "$scratch"' EXIT
  selection="$scratch/gate-selection.tsv"
  export GOCACHE="$scratch/go-build" GOTMPDIR="$scratch"
  if $linux; then export GOOS=linux; fi
  (cd "$repo" && python3 scripts/gate-related.py "${1:-origin/main}") > "$selection"
fi
cd "$repo"
if $linux; then
  unset MYCE_NOTIFY
  myce run --wait --entry mycelium-gate-quick --input "gate-selection.tsv=$selection"
  exit
fi
jobs=()
for entry in mycelium-gate-quick mycelium-gate-quick-darwin; do
  receipt=$(myce run --entry "$entry" --input "gate-selection.tsv=$selection")
  job=$(python3 -c 'import json, sys; print(json.load(sys.stdin)["job_id"])' <<<"$receipt")
  echo "$entry: job $job"
  jobs+=("$job")
done
# myce wait waits for every job and exits 0 only when all succeeded.
if myce wait "${jobs[@]}"; then
  echo "fleet quick: linux+darwin passed"
else
  status=$?
  echo "fleet quick: failed (exit $status); inspect with myce logs JOB_ID" >&2
  exit "$status"
fi
