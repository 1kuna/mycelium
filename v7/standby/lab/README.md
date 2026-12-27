# Timing standby recovery

Run `busy` on a disposable Linux worker with user, mount and network
namespaces, iproute2 and Python 3. It creates three real queue processes
with a throwaway identity. Use only a generated database and fresh, empty
directories. Keep the binary and all data in the worker's scratch directory.
Return only the timing log. The full-size run needs room for three copies,
their replacements, working databases, logs, the generated input and a
7 GB competing write.

```sh
d=${MYCE_SCRATCH_DIR:?}
go build -o "$d/lab" ./v7/standby/lab
mkdir "$d/link" "$d/quiet" "$d/cold" "$d/slow"
"$d/lab" gen -dir "$d/small" -jobs 600 -files 1200
"$d/lab" busy -db "$d/small/queue/queue.db" -root "$d/link" -rate 20mbit
```

The returning member misses the ordinary tail, shortened to 16 entries
for this case. The link is slow enough that more than one snapshot comes
due during a transfer. The return must reach the live tail under load.
Look for repeated missing log indices in the sender's log if it fails.

For a repeatable slow disk, use the lab's FUSE filesystem. The marker
exists from the start of the competing write through takeover. During
that interval the simulated disk writes the working database at 10 MB/s.

```sh
"$d/lab" gen -dir "$d/medium" -jobs 2000 -files 1800
LAB_SLOW_DISK="$d/slow/busy" "$d/lab" busy -root "$d/slow" \
  -db "$d/medium/queue/queue.db" -disk -faults move
```

For the full-size comparison, run these separately. Each round starts
with the home leading and both followers prepared. The pause is the
longest gap between confirmed submissions. The cold run asks the kernel
to evict only the test databases and starts a 7 GB write on the same disk.
Check the writer's elapsed time to see whether it overlapped the whole
pause. A fast disk may finish the write before an election. The cases
cover killing the leader, requesting a move, a service restart and a
ten-second process freeze.

```sh
"$d/lab" gen -dir "$d/full" -jobs 19370 -files 30 -lock 126 -locks 2802 -logs 34
"$d/lab" busy -db "$d/full/queue/queue.db" -root "$d/quiet"
"$d/lab" busy -db "$d/full/queue/queue.db" -root "$d/cold" -disk
```

Use `-measure 240s -faults freeze` for a longer sample of refresh writes.
The reported MB/h excludes initial preparation and counts data written
by the follower's preparation code, before filesystem write amplification.
Short samples can miss entire batches. Use `cuts` separately for power
loss, network partitions, disk stalls and byte-for-byte comparison.
