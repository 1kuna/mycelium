#!/usr/bin/env bash
# See docs/development.md#reuse-the-ci-listener.
set -euo pipefail

# Full-history entry point on the worker. The bundle contains only the event
# commit and its ancestors. Install it in the staged source with no remote.
if [[ ${1:-} == restore ]]; then
  shift
  git init --quiet --template=
  git -c fetch.fsckObjects=true fetch --quiet --no-tags "$PWD/.ci-source.bundle" HEAD
  git checkout --quiet --detach --force FETCH_HEAD
  rm -- .ci-source.bundle .ci-restore.sh
  exec "$@"
fi

die() { printf '%s\n' "$*" >&2; exit 64; }
usage() {
  die 'usage: myce-ci.sh [--dev] run source-only|full-history SHA PROJECT RUN_ID:RUN_ATTEMPT ENTRY... | myce-ci.sh [--dev] cancel SHA PROJECT RUN_ID:RUN_ATTEMPT ENTRY...'
}

umask 077
scratch=${RUNNER_TEMP:-${TMPDIR:-/tmp}}
client=(env -i HOME="$HOME" PATH="$PATH" TMPDIR="$scratch")
if [[ ${1:-} == --dev ]]; then
  shift
  [[ ${MYCE_QUEUE:-} =~ ^http://127\.0\.0\.1:[0-9]+$ && -n ${MYCE_TOKEN:-} ]] ||
    die '--dev requires a local myce dev command session'
  client+=(MYCE_QUEUE="$MYCE_QUEUE" MYCE_TOKEN="$MYCE_TOKEN")
fi
operation=${1:-}
case $operation in
  run)
    [[ $# -ge 6 ]] || usage
    mode=$2
    [[ $mode == source-only || $mode == full-history ]] || usage
    shift 2
    ;;
  cancel) shift ;;
  *) usage ;;
esac
[[ $# -ge 4 ]] || usage
sha=$1 project=$2 attempt=$3
shift 3
[[ $sha =~ ^[0-9a-f]{40}$ && $project =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]*$ &&
   $attempt =~ ^[0-9]+:[0-9]+$ ]] || usage
job_key() { printf 'main-ci:%s:%s:%s' "$sha" "$1" "$attempt"; }
seen=' '
for entry in "$@"; do
  [[ $entry =~ ^[a-z0-9][a-z0-9._-]{0,63}$ ]] || usage
  [[ $seen != *" $entry "* ]] || die 'List each CI entry once.'
  seen+="$entry "
  key=$(job_key "$entry")
  [[ ${#key} -le 128 ]] || die 'The CI submission key exceeds 128 characters. Shorten the entry name.'
done
if [[ $operation == cancel ]]; then
  exec "${client[@]}" python3 - "$sha" "$project" "$attempt" "$@" <<'PY'
from contextlib import suppress
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time


def receipt_dir():
    # Actions clears RUNNER_TEMP when the job finishes.
    location = '~/.local/state/myce-ci/cancellations'
    root = Path(location).expanduser()
    try:
        root.mkdir(parents=True, exist_ok=True)
        receipts = Path(tempfile.mkdtemp(prefix='myce-ci-cancel-', dir=root))
    except OSError:
        print('Could not create private cancellation receipts.', file=sys.stderr)
        return None
    print(f'Private cancellation receipts in {location}: {receipts.name}', file=sys.stderr, flush=True)
    return receipts


def save_receipt(receipts, entry, record):
    # Saved as each request ends, so a later timeout or interrupt keeps it.
    if receipts is None:
        return
    pending = receipts / f'{entry}.partial'
    try:
        pending.write_text(json.dumps(record) + '\n', encoding='utf-8')
        pending.rename(receipts / f'{entry}.json')
    except OSError:
        with suppress(OSError):
            pending.unlink()
        print(f'{entry}: could not save cancellation receipt', file=sys.stderr)


# This runs inside the listener's allowlisted environment. Strip its values
# before writing diagnostics, including local dev authority if present.
values = sorted({value for value in os.environ.values() if value}, key=len, reverse=True)
private_values = re.compile('|'.join(map(re.escape, values)))

sha, project, attempt, *entries = sys.argv[1:]
receipts = receipt_dir()
failed = False
for entry in entries:
    argv = ['myce', 'cancel', '--wait', '--project', project, '--key', f'main-ci:{sha}:{entry}:{attempt}']
    started = time.monotonic()
    try:
        result = subprocess.run(argv, stdin=subprocess.DEVNULL, capture_output=True, encoding='utf-8', errors='replace')
        status = result.returncode if result.returncode >= 0 else 128 - result.returncode
        stdout, stderr = result.stdout, result.stderr
    except OSError as error:
        status = 127 if isinstance(error, FileNotFoundError) else 126
        stdout, stderr = '', f'myce: {error.strerror}\n'
    elapsed = time.monotonic() - started
    record = {
        'argv': [private_values.sub('[redacted]', arg) for arg in argv],
        'exit_status': status,
        'stdout': private_values.sub('[redacted]', stdout),
        'stderr': private_values.sub('[redacted]', stderr),
        'elapsed_seconds': elapsed,
    }
    save_receipt(receipts, entry, record)
    print(f"{entry}: cleanup {'unconfirmed' if status else 'confirmed'}", flush=True)
    failed |= status != 0

sys.exit(int(failed))
PY
fi

client+=(myce)
[[ $(git rev-parse --show-prefix 2>/dev/null) == "" &&
   $(git rev-parse --verify HEAD 2>/dev/null) == "$sha" ]] ||
  die 'Check out the exact event SHA and run from the repository root.'

if [[ $mode == full-history ]]; then
  [[ $(git rev-parse --is-shallow-repository 2>/dev/null) == false ]] ||
    die 'full-history requires a complete Git checkout. Set actions/checkout fetch-depth: 0, or choose source-only.'
fi
git cat-file -e "$sha:.mycelium/adapter.yaml" 2>/dev/null &&
  git diff --quiet "$sha" -- .mycelium/adapter.yaml 2>/dev/null ||
  die 'Commit .mycelium/adapter.yaml in the event SHA and use its checked-out contents.'

private=$(mktemp -d "$scratch/myce-ci.XXXXXXXX")
inputs=()
if [[ $mode == full-history ]]; then
  bundle=$private/source.bundle
  trap 'rm -f -- "$bundle"' EXIT
  # Include the ancestry of the checked-out SHA, without unrelated refs,
  # configuration, hooks, or credentials from the listener checkout.
  git --no-replace-objects bundle create "$bundle" HEAD >"$private/bundle.log" 2>&1 &&
    [[ $(git bundle list-heads "$bundle" HEAD 2>>"$private/bundle.log") == "$sha HEAD" ]] ||
    die 'Could not bundle the complete history of the event SHA. Inspect the private bundle log.'
  inputs=(--input ".ci-source.bundle=$bundle" --input ".ci-restore.sh=$0")
fi

report() {
  printf '%s\n' "$1"
  if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
    if ! { printf '%s\n' "$1" >>"$GITHUB_STEP_SUMMARY"; } 2>/dev/null; then
      printf '%s\n' 'Could not write the GitHub step summary. See the job log.' >&2
      unset GITHUB_STEP_SUMMARY
    fi
  fi
}

pids=()
entries=("$@")
stopped=0
stop_runs() {
  stopped=1
  kill -TERM ${pids[@]+"${pids[@]}"} 2>/dev/null || :
}
trap stop_runs INT TERM
report "Main CI source: $sha ($mode)"
for i in "${!entries[@]}"; do
  entry=${entries[i]}
  # Bash 3.2 on macOS treats empty arrays as unset under nounset.
  "${client[@]}" run --entry "$entry" --key "$(job_key "$entry")" --out "$private/$i-results" \
    ${inputs[@]+"${inputs[@]}"} >"$private/$i.stdout" 2>"$private/$i.stderr" &
  pids[i]=$!
  if [[ $stopped == 1 ]]; then
    kill -TERM "${pids[i]}" 2>/dev/null || :
  fi
done

collect_result() {
  local i=$1 pid=${pids[$1]} code job state
  # An interrupted shell wait resumes only to collect the same child.
  while :; do
    code=0
    wait "$pid" || code=$?
    [[ $code -gt 128 ]] && kill -0 "$pid" 2>/dev/null || break
  done
  unset 'pids[i]'
  # The CLI emits the receipt on stderr and payload logs on stdout.
  job=$(awk -v key="$(job_key "${entries[i]}")" -v project="$project" '
    $1 ~ /^[A-Za-z0-9_-]+$/ {
      tail = ": project " project ", key " key
      if ($0 == $1 " submitted" tail || $0 == $1 " submitted (reused)" tail) {
        print $1
        exit
      }
    }
  ' "$private/$i.stderr")
  case $code in
    0)
      if [[ -n $job ]]; then
        state=succeeded
      else
        state='infrastructure failure (missing receipt)'
        code=125
      fi
      ;;
    126) state=detached ;;
    125) state='infrastructure failure' ;;
    2|64|65|69|74|75|78)
      if [[ -n $job ]]; then
        state="failed (exit $code)"
      elif [[ $code == 2 ]]; then
        state='infrastructure failure'
      else
        state="submission refused (exit $code)"
      fi
      ;;
    *) state="failed (exit $code)" ;;
  esac
  [[ $code == 0 ]] || failed=1
  report "$sha ${entries[i]}: $state; job ${job:-none}"
}

failed=0
remaining=${#entries[@]}
while (( remaining > 0 )); do
  # Bash 3.2 has no wait -n. Read the shell's job table so a slow entry
  # cannot delay reporting a finished one.
  live=$(jobs -pr; jobs -ps)
  for i in "${!pids[@]}"; do
    [[ $'\n'$live$'\n' == *$'\n'"${pids[i]}"$'\n'* ]] && continue
    collect_result "$i"
    remaining=$((remaining - 1))
  done
  if (( remaining > 0 )); then
    sleep 0.2
  fi
done
exit "$((failed || stopped))"
