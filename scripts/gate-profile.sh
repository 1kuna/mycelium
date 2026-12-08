#!/usr/bin/env bash
# Runs inside the profile's isolated source folder, never in the caller checkout.
# gate-quick passes `quick`; its job input gate-selection.tsv replaces Git history.
set -euo pipefail
profile_mode=${1:-full}
mode=$profile_mode
[[ $profile_mode != full-linux-cgroup ]] || mode=full
case "$mode" in full) gate=(full "${@:2}");; quick) gate=(quick --selection gate-selection.tsv);; *) echo "gate profile: unknown mode: $mode" >&2; exit 2;; esac
export GATE_FAILURE_REPORT="$PWD/gate-failures.txt"
: > "$GATE_FAILURE_REPORT"
phase=setup
rm -f gate-result.txt
failed() {
  status=$?
  if [[ $status != 0 && ! -s $GATE_FAILURE_REPORT ]]; then
    if [[ $status -gt 128 ]] && name=$(kill -l "$status" 2>/dev/null); then
      printf 'gate %s %s: signal SIG%s (exit %s)\n' "$mode" "$phase" "$name" "$status" >> "$GATE_FAILURE_REPORT"
    else
      printf 'gate %s %s: exit %s\n' "$mode" "$phase" "$status" >> "$GATE_FAILURE_REPORT"
    fi
  fi
}
trap failed EXIT
if [[ $profile_mode == full-linux-cgroup ]]; then
  phase=cgroup-delegation
  id=${MYCE_PROCESS_ID:-}
  membership=
  while IFS= read -r line; do
    if [[ $line == 0::/* ]]; then
      membership=${line#0::}
      break
    fi
  done < /proc/self/cgroup
  if [[ ! $id =~ ^[0-9a-f]{32}$ || $membership != */attempt-"$id"/main ||
        $membership/ == */../* || $membership/ == */./* ]]; then
    echo 'gate profile: expected the current Mycelium attempt main cgroup' >&2
    exit 1
  fi
  parent=/sys/fs/cgroup$membership
  # The result-check wrapper and gate share main. Evacuate that cgroup
  # before enabling the domain controller, keeping every PID inside main.
  mkdir "$parent/worker"
  mapfile -t members < "$parent/cgroup.procs"
  for pid in "${members[@]}"; do
    printf '%s\n' "$pid" > "$parent/worker/cgroup.procs"
  done
  printf '+memory\n' > "$parent/cgroup.subtree_control"
  gate+=(--memory-cgroup "$parent")
  phase=setup
fi
for tool in go git python3 uv; do
  if ! command -v "$tool" >/dev/null; then
    printf 'gate profile: missing required tool: %s\n' "$tool" >&2
    exit 1
  fi
done
python3 - "$(go env GOVERSION)" <<'PYTHON'
import re, sys
version = re.match(r"go(\d+)\.(\d+)(?:\.(\d+))?", sys.argv[1])
if version is None or tuple(int(part or 0) for part in version.groups()) < (1, 25, 6):
    raise SystemExit("Go 1.25.6 or newer is required")
PYTHON

go mod download
phase=execution
./scripts/gate.sh "${gate[@]}"
printf 'gate %s: exit=0\n' "$mode" > gate-result.txt
