#!/usr/bin/env bash
set -eu
d=$(mktemp -d "${MYCE_SCRATCH_DIR:-${TMPDIR:-/tmp}}/lab.XXXXXX")
clean() {
    pkill -9 -f "$d/lab" 2>/dev/null || true
    rm -rf -- "$d"
    echo "scratch deleted"
}
trap clean EXIT
go build -o "$d/lab" ./v7/standby/lab
mkdir "$d/r"; "$d/lab" gen -dir "$d/g" -jobs 600 -files 1200 >/dev/null 2>&1
rc=0
timeout -k 5 210 "$d/lab" cuts -db "$d/g/queue/queue.db" -root "$d/r" -n 1 -only restart-while-home-has-no-vote > "$d/out" 2>&1 < /dev/null || rc=$?
echo "lab exit $rc"
du -sm "$d" | cut -f1 | sed 's/$/ MB used/'
grep -vE "raft|terms were" "$d/out" | tail -15 | cut -c1-300
grep -h "key to its database" "$d"/r/n*.log | tail -2 | sed 's/: open .*//'
exit "$rc"
