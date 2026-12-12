#!/usr/bin/env bash
# Usage: scripts/gate-fleet-quick.sh [BASE]
# Run Linux and Darwin with the same selection on committed HEAD.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
(( $# <= 1 )) || exit 2
git diff --quiet HEAD -- .mycelium/adapter.yaml || {
  echo 'Commit the gate adapter before submitting a fleet gate.' >&2
  exit 1
}
scratch=$(mktemp -d "${TMPDIR:-/tmp}/myce-selection.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
selection="$scratch/gate-selection.tsv"
export GOCACHE="$scratch/go-build" GOTMPDIR="$scratch"
python3 scripts/gate-related.py "${1:-origin/main}" > "$selection"
jobs=()
for entry in mycelium-gate-quick mycelium-gate-quick-darwin; do
  receipt=$(myce run --entry "$entry" --input "gate-selection.tsv=$selection")
  job=$(python3 -c 'import json, sys; print(json.load(sys.stdin)["job_id"])' <<<"$receipt")
  echo "$entry: job $job"
  jobs+=("$job")
done
# myce wait waits for every job and exits 0 only when all succeeded.
if myce wait "${jobs[@]}"; then
  for job in "${jobs[@]}"; do
    myce result "$job" --out "$scratch/$job"
    printf 'gate quick: exit=0\n' | cmp - "$scratch/$job/gate-result.txt"
  done
  echo "fleet quick: linux+darwin passed"
else
  status=$?
  echo "fleet quick: failed (exit $status); inspect with myce logs JOB_ID" >&2
  exit "$status"
fi
