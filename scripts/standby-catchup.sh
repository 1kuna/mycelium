#!/bin/sh
# Run from the repository root on a Linux Mycelium worker:
# myce run --os linux --cpu 2 --priority low --preemptible \
#   --needs '{host_memory_gb: 24, network: true, disk: {min_scratch_bytes: 23622320128}}' \
#   -- sh scripts/standby-catchup.sh
set -eu

scratch=$(mktemp -d "${MYCE_SCRATCH_DIR:?}/standby-catchup.XXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
mkdir "$scratch/ram"

# Build before entering the private network namespace. All test database
# writes go to the size-limited tmpfs, which disappears even on a killed job.
go test -c -o "$scratch/standby.test" ./v7/standby
unshare -Urmn --kill-child sh -eu -c '
    mount -t tmpfs -o size=22G,nosuid,nodev tmpfs "$1/ram"
    ip link set lo up
    export TMPDIR="$1/ram" MYCE_TEST_SCRATCH="$1/ram"
    df -BG "$TMPDIR"
    "$1/standby.test" -test.timeout=4m -test.run="^TestSnapshotCatchup$" -test.v
    MYCE_FULL_CATCHUP_TEST=1 "$1/standby.test" -test.timeout=12m -test.run="^TestSnapshotCatchup$" -test.v
' sh "$scratch"
