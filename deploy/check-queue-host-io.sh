#!/usr/bin/env bash
# Verify that a parked canary writer belongs to the capped worker unit.
set -euo pipefail

if [[ $# != 5 || ! $1 =~ ^[a-zA-Z0-9][a-zA-Z0-9_.@-]*\.(service|scope)$ ||
      ! $2 =~ ^[1-9][0-9]*$ || ! $3 =~ ^[0-9]+:[0-9]+$ ||
      ! $4 =~ ^[1-9][0-9]*$ || ! $5 =~ ^[1-9][0-9]*$ ]]; then
  echo "usage: $0 WORKER_UNIT WRITER_PID MAJOR:MINOR READ_BYTES_PER_SECOND WRITE_BYTES_PER_SECOND" >&2
  exit 2
fi

control_group() {
  if ! systemctl --user is-active --quiet "$1"; then
    echo "required user unit is inactive or unavailable: $1" >&2
    return 1
  fi
  systemctl --user show --property=ControlGroup --value "$1"
}

worker=$(control_group "$1")
queue=$(control_group myce-queue.service)
if [[ $worker != /*/* || $queue != /*/* || $queue/ == "$worker/"* || $worker/ == "$queue/"* ]]; then
  echo 'expected separate active worker and queue cgroups' >&2
  exit 1
fi

if ! writer=$(sed -n 's/^0:://p' "/proc/$2/cgroup") ||
   [[ $writer != "$worker" && $writer != "$worker/"* ]]; then
  echo "writer PID $2 is outside the capped worker unit or has no readable cgroup v2 membership" >&2
  exit 1
fi

# An empty file, a missing controller, or a cap on another device alone
# all fail the check. systemd may accept the properties without enforcing
# them when the user manager lacks the kernel controller.
if ! awk -v device="$3" -v read_limit="$4" -v write_limit="$5" '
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

# A fresh cgroup can have no row for this device until its first block I/O.
# Print the parent counter for a before/after probe with only one writer.
if ! counters=$(awk -v device="$3" '
  $1 == device {
    seen = 1
    for (i = 2; i <= NF; i++) {
      if ($i ~ /^rbytes=[0-9]+$/) read_bytes = $i
      if ($i ~ /^wbytes=[0-9]+$/) write_bytes = $i
    }
  }
  END {
    if (seen && (!read_bytes || !write_bytes)) exit 1
    print (seen ? read_bytes " " write_bytes : "rbytes=0 wbytes=0")
  }
' "/sys/fs/cgroup$worker/io.stat"); then
  echo 'cannot read the capped worker unit per-device I/O counters' >&2
  exit 1
fi
printf 'writer membership and aggregate worker I/O budget verified for %s\n%s\n' "$3" "$counters"
