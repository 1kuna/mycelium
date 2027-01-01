#!/bin/sh
# Optional arguments: JOBS FILES ROUNDS ONLY [RATE].
set -eu
jobs=${1:-600}
files=${2:-1200}
rounds=${3:-1}
only=${4:-cut-leader}
s=$(mktemp -d "${MYCE_SCRATCH_DIR:?}/review.XXXXXX"); trap 'rm -rf -- "$s"' EXIT
mkdir "$s/ram"; go build -o "$s/lab" ./v7/standby/lab
export LAB_RATE_FILE="$s/ram/rate" LAB_RATE="${5:-0}"
unshare -Urm --kill-child sh -eu -c '
 mount -t tmpfs -o size=10G tmpfs "$1/ram"; export TMPDIR="$1/ram"
 "$1/lab" gen -dir "$1/ram/gen" -jobs "$2" -files "$3" >/dev/null 2>&1
 ls -l "$1/ram/gen/queue/queue.db"; mkdir "$1/ram/r"
 rc=0; "$1/lab" cuts -db "$1/ram/gen/queue/queue.db" -root "$1/ram/r" -n "$4" -only "$5" || rc=$?
 echo "== node logs"; for f in "$1"/ram/r/n*.log; do echo "-- $f"; grep -v "ASKS\|CUT after" "$f" | cut -c1-260 | tail -25; done; exit $rc
' sh "$s" "$jobs" "$files" "$rounds" "$only"
