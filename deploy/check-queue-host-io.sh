#!/usr/bin/env bash
# Read back the aggregate worker cap from the kernel before allowing grants.
set -euo pipefail

if [[ $# != 3 || ! $1 =~ ^[0-9]+:[0-9]+$ || ! $2 =~ ^[1-9][0-9]*$ || ! $3 =~ ^[1-9][0-9]*$ ]]; then
  echo "usage: $0 MAJOR:MINOR READ_BYTES_PER_SECOND WRITE_BYTES_PER_SECOND" >&2
  exit 2
fi

control_group() {
  if ! systemctl --user is-active --quiet "$1"; then
    echo "required user unit is inactive or unavailable: $1" >&2
    return 1
  fi
  systemctl --user show --property=ControlGroup --value "$1"
}

worker=$(control_group myce-worker.service)
queue=$(control_group myce-queue.service)
if [[ $worker != /*/* || $queue != /*/* || $queue/ == "$worker/"* || $worker/ == "$queue/"* ]]; then
  echo 'expected separate active worker and queue cgroups' >&2
  exit 1
fi

# An empty file, a missing controller, or a cap on another device alone
# all fail the check. systemd may accept the properties without enforcing
# them when the user manager lacks the kernel controller.
if ! awk -v device="$1" -v read_limit="$2" -v write_limit="$3" '
  $1 == device {
    for (i = 2; i <= NF; i++) {
      read_ok = read_ok || $i == "rbps=" read_limit
      write_ok = write_ok || $i == "wbps=" write_limit
    }
  }
  END { exit !(read_ok && write_ok) }
' "/sys/fs/cgroup$worker/io.max"; then
  echo 'aggregate worker I/O limit is missing or differs from the requested budget' >&2
  exit 1
fi
echo 'aggregate worker I/O budget verified'
