#!/usr/bin/env bash
# Check that HEAD preserves newer main changes and merges cleanly.
# Usage: scripts/gate-merge-check.sh [BASE] [--allow-reverts]   (BASE: origin/main)
# Commit first: only HEAD is merged. Set MERGE_CHECK_NO_FETCH=1 to skip the fetch.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
base=origin/main
allow=
for arg in "$@"; do
  case "$arg" in
    --allow-reverts) allow=--allow-reverts ;;
    -*) echo "usage: scripts/gate-merge-check.sh [BASE] [--allow-reverts]" >&2; exit 2 ;;
    *) base=$arg ;;
  esac
done
if [[ ${MERGE_CHECK_NO_FETCH:-} != 1 && $base == origin/* ]]; then
  git fetch -q origin "${base#origin/}"
fi
if [[ -n $(git status --porcelain --untracked-files=no) ]]; then
  echo 'merge-check: warning: uncommitted changes are not part of the checked merge' >&2
fi
python3 scripts/gate-revert-check.py "$base" ${allow:+"$allow"}
# Writes objects only; the working tree, index and refs are untouched.
if ! tree=$(git merge-tree --write-tree --name-only "$base" HEAD); then
  printf 'merge-check: HEAD does not merge cleanly onto %s:\n%s\n' "$base" "$tree" >&2
  exit 1
fi
printf 'merge-check: HEAD merges cleanly onto %s\n' "$base"
