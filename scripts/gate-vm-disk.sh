#!/usr/bin/env bash
# Report allocation or reclaim package cache and discard unused guest blocks.
set -euo pipefail

if (( $# == 0 )); then
  echo "Usage: $0 INSTANCE [--trim [GUEST_GO_CACHE ...]]" >&2
  exit 2
fi
instance=$1
shift
mode=${1:---status}
if (( $# > 0 )); then shift; fi
if [[ $mode != --trim && ( $mode != --status || $# != 0 ) ]]; then
  echo "Usage: $0 INSTANCE [--trim [GUEST_GO_CACHE ...]]" >&2
  exit 2
fi

if [[ $(limactl list --format '{{.Status}} {{.VMType}}' -- "$instance") != 'Running vz' ]]; then
  echo "This command needs a running Lima VZ instance." >&2
  exit 1
fi
disk=$(limactl list --format '{{.Dir}}' -- "$instance")/disk
du -k -- "$disk"
limactl shell -- "$instance" bash -se -- "$mode" "$@" <<'GUEST'
mode=$1
shift
df -k /
if [[ $mode == --status ]]; then
  systemctl is-enabled fstrim.timer
  exit
fi

# The operator reserves an idle window. Cooperating local gates also
# take the lock in their configured Go cache before they start.
if (( $# == 0 )); then
  set -- "${XDG_CACHE_HOME:-$HOME/.cache}/go-build"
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

sudo -n du -sk /var/cache/apt/archives
sudo -n apt-get clean
sudo -n du -sk /var/cache/apt/archives
sudo -n fstrim -v /
df -k /
GUEST
du -k -- "$disk"
