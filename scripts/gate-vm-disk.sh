#!/usr/bin/env bash
# Run a native Linux gate or maintain the running Lima VZ guest disk.
set -euo pipefail

usage() {
  echo "Usage: $0 INSTANCE [--trim [GUEST_GO_CACHE ...] | --gate GUEST_CHECKOUT [quick [BASE] | full]]" >&2
  exit 2
}
(( $# > 0 )) || usage
instance=$1
shift
mode=${1:---status}
if (( $# > 0 )); then shift; fi
case "$mode" in
  --status) (( $# == 0 )) || usage ;;
  --trim) ;;
  --gate) [[ ${1:-} == /* ]] || usage ;;
  *) usage ;;
esac

if [[ $(limactl list --format '{{.Status}} {{.VMType}}' -- "$instance") != 'Running vz' ]]; then
  echo "This command needs a running Lima VZ instance." >&2
  exit 1
fi
disk=$(limactl list --format '{{.Dir}}' -- "$instance")/disk
du -k -- "$disk"
status=0
limactl shell -- "$instance" bash -se -- "$mode" "$@" <<'GUEST' || status=$?
mode=$1
shift
df -k /
if [[ $mode == --status ]]; then
  systemctl is-enabled fstrim.timer
  exit
fi

gate_cache=${XDG_CACHE_HOME:-$HOME/.cache}/mycelium-gates
mkdir -p -- "$gate_cache"
exec 9>>"$gate_cache/cycle.lock"
if ! flock -n 9; then
  echo 'A Lima gate or disk maintenance cycle is already running.' >&2
  exit 1
fi

idle_trim() {
  local running
  if command -v docker >/dev/null; then
    running=$(docker ps -q) || return
    if [[ -n $running ]]; then
      echo 'Guest discard deferred while containers are running.' >&2
      [[ $mode == --gate ]]
      return
    fi
  fi
  if [[ $mode == --trim ]]; then
    sudo -n du -sk /var/cache/apt/archives &&
      sudo -n apt-get clean &&
      sudo -n du -sk /var/cache/apt/archives || return
  fi
  sudo -n fstrim -v /
}

if [[ $mode == --gate ]]; then
  cd -- "$1"
  shift
  export PATH="$HOME/.local/bin:/usr/local/go/bin:$PATH"
  export GOTOOLCHAIN=local GOTELEMETRY=off GOENV=off GOWORK=off
  export GOCACHE="$gate_cache/go-build" GATE_GOCACHE_CAP_GB=2
  export GOMODCACHE="$gate_cache/go-mod"
  mkdir -p -- "$GOMODCACHE"
  bound_modules() {
    local used
    used=$(du -sk -- "$GOMODCACHE") || return
    used=${used%%[[:space:]]*}
    if (( used > 1048576 )); then
      echo "Lima gate module cache: ${used} KiB exceeds 1 GiB; clearing."
      go clean -modcache
    fi
  }

  bound_modules
  gate_status=0
  ./scripts/gate.sh "$@" || gate_status=$?
  maintenance_status=0
  bound_modules || maintenance_status=$?
  idle_trim || maintenance_status=$?
  df -k /
  if (( gate_status != 0 )); then exit "$gate_status"; fi
  exit "$maintenance_status"
fi

# The operator reserves an idle window. Cooperating local gates also
# take the lock in their configured Go cache before they start.
if (( $# == 0 )); then
  for cache in "${XDG_CACHE_HOME:-$HOME/.cache}/go-build" "$gate_cache/go-build"; do
    if [[ -d $cache ]]; then set -- "$@" "$cache"; fi
  done
fi
for cache in "$@"; do
  if [[ $cache != /* || ! -d $cache || -L $cache/gate.lock ]]; then
    echo "Expected an existing absolute guest Go cache directory: $cache" >&2
    exit 2
  fi
  exec {lock}>>"$cache/gate.lock"
  if ! flock -n "$lock"; then
    echo "A gate is using the cache: $cache" >&2
    exit 1
  fi
done
if command -v docker >/dev/null; then
  running=$(docker ps -q)
  if [[ -n $running ]]; then
    echo "The guest still has running containers." >&2
    exit 1
  fi
fi

idle_trim
df -k /
GUEST
du -k -- "$disk"
exit "$status"
