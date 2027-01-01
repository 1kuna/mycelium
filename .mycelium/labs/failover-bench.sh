#!/usr/bin/env bash
set -euo pipefail
kind=${1:-bench}
if [[ $# -gt 0 ]]; then shift; fi
d=$(mktemp -d "${MYCE_SCRATCH_DIR:-${TMPDIR:-/tmp}}/lab.XXXXXX")
clean() { kill $w 2>/dev/null || true; chmod -R u+rwX "$d" 2>/dev/null || true; rm -rf "$d"; [ -e "$d" ] && echo "LEFT $d" || echo "scratch deleted"; }
( while sleep 3; do n=$(du -sm "$d" 2>/dev/null | cut -f1); [ "${n:-0}" -gt "${LIMIT_MB:-20000}" ] && { echo "SIZE LIMIT ${n} MB"; pkill -9 -f "$d/lab" ; }; done ) & w=$!
trap clean EXIT
df -T "$d" | tail -1 | awk '{print "filesystem", $2}'
go build -o "$d/lab" ./v7/standby/lab
mkdir "$d/r"
rc=0
if [ "$kind" = cuts ]; then
 "$d/lab" gen -dir "$d/g" -jobs 600 -files 1200 2>&1 | tail -1
 "$d/lab" cuts -db "$d/g/queue/queue.db" -root "$d/r" "$@" >"$d/lab.log" 2>&1 || rc=$?
 grep -E "round|WRONG|won|n=|rounds|identical|LIMIT|rror" "$d/lab.log" | grep -v "raft" || cat "$d/lab.log"
else
 "$d/lab" gen -dir "$d/g" -jobs 19370 -files 30 -lock 126 -locks 2802 -logs 34 2>&1 | tail -1
 "$d/lab" bench -db "$d/g/queue/queue.db" -root "$d/r" "$@" >"$d/lab.log" 2>&1 || rc=$?
 grep -v raft "$d/lab.log" | tail -40 || cat "$d/lab.log"
fi
exit "$rc"
