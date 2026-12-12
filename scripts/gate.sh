#!/usr/bin/env bash
# Route development checks before acquiring a local Go cache lock.
set -euo pipefail
scripts=$(cd "$(dirname "$0")" && pwd)
export GOTOOLCHAIN=local GOTELEMETRY=off GOENV=off GOWORK=off
if [[ -z ${MYCE_JOB_ID:-} && ${1:-quick} != release && -e $scripts/../.git ]]; then
  target=${MYCE_GATE:-$(git -C "$scripts/.." config --local --default native --get mycelium.gate)}
  case "$target" in
    linux)
      if [[ ${1:-quick} == quick ]]; then
        exec bash "$scripts/gate-fleet-quick.sh" --linux "${@:2}"
      elif [[ $1 == full && $# == 1 ]]; then
        cd "$scripts/.."
        unset MYCE_NOTIFY
        exec myce run --wait --entry mycelium-gate-full-linux
      fi
      echo 'usage: scripts/gate.sh [quick [BASE|--selection FILE]|full]' >&2
      exit 2 ;;
    native) ;;
    *) echo 'mycelium.gate must be linux or native' >&2; exit 2 ;;
  esac
fi
exec python3 "$scripts/gate-go-cache.py" bash "$scripts/gate-checks.sh" "$@"
