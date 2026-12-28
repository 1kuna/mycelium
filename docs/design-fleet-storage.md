# Storage layout and capacity for a shared machine

Part of [#3244](https://github.com/1kuna/mycelium/issues/3244): how to keep the
queue's disk safe beside heavy work, and how to count room once. How files are
kept, copied and repaired is in
[two kept copies](files.md#two-kept-copies-with-or-without-a-nas). The rest of the
2026-12-13 proposal was replaced on 2026-12-14 and is in
[Git history](https://github.com/1kuna/mycelium/blob/482a6951a/docs/design-fleet-storage.md).

## Isolate the journal and share the disk

In [the disk incident](https://github.com/1kuna/mycelium/issues/3024),
bulk writes shared an ext4 journal with SQLite and starved a production
service. A FULL WAL sync took 899 ms, including 482 ms waiting for journal
updates. Another lock wait spent about 3 s in dirty-page throttling. Two
ext4 partitions on one memory-backed device cut the maximum test commit
from 4,051 to 1.35 ms. Separate the filesystems and qualify the shared
device under load.

Put SQLite, WAL, voter log, snapshots and recovery space on a protected
control filesystem. Keep attempts, logs, temporary files, downloads,
builds, caches and replicas on the main data filesystem. Protect existing
critical-service filesystems too. If one occupies the main filesystem,
place bulk roots on another qualified volume. Resolve backing devices,
allocation pools and mounts, including guests. Confine every bulk writer,
recheck opened roots on restart and fence writes on a mount change or
unknown overlap. Reserve control CPU, memory and I/O first. Pace bulk
traffic before submission at background priority. Isolate stalled mounts
in bounded helpers.

- On macOS use a separate APFS volume with a space reserve in the same
  container. APFS shares allocation and checkpoints across volumes.
  Qualify actual sync isolation under pressure. Count the container once.
- On Linux prefer an independent ext4 journal on an existing partition
  or logical volume. With only one ext4 filesystem, test a fully allocated
  direct-I/O loop image holding control ext4. Keep flushes and barriers.
  [Loop forwards flushes to the backing file](https://github.com/torvalds/linux/blob/master/drivers/block/loop.c),
  so the outer filesystem can still delay commits. Never count the image
  as extra capacity. An image file or mount path alone proves nothing.

In two fresh Linux 6.18 guests per case, a 16 KiB SQLite FULL WAL update
and a separate 4 KiB overwrite plus fsync repeated beside a 64 MiB write
and 23,000 file creates. The 640 MiB ext4 disk was memory-backed. The
inner ext4 image was 96 MiB. Times are maxima across both runs in ms.

| Control layout and bulk load | FULL commit | Probe fsync |
| --- | ---: | ---: |
| Same filesystem, 12 MiB/s kernel write cap | 4,684 | 3.50 |
| Buffered loop, same cap | 3,387 | 81.41 |
| Direct loop, same cap | 3,340 | 104.01 |
| Direct loop, idle priority, 12 MiB/s application pacing | 7.24 | 4.83 |

The last case spread creates across the write and removed the kernel
cap. These short runs support testing the paced layout. Qualify on the
actual stack with unpaced job bursts, writeback, full checkpoints and
sustained service load. Require the [sync and check-in gates](operations.md#share-a-queue-hosts-disk-with-a-worker)
and service deadlines. Reduce bulk concurrency on contention. If the
layout fails, choose another control placement before using the machine
as a worker and base. Keep critical-service protections in force. A sole
host needs a qualifying control path before concurrent bulk work. Report
the failing limit.

## One capacity ledger

A plan, partly built. [#3244](https://github.com/1kuna/mycelium/issues/3244) tracks the rest.

Replace minimum free space across roots in [room.go](../v7/plan/room.go)
and separate store and [sweeper](../v7/files/sweeper.go) reservations.
Placement, first delivery, [preparation](../v7/plan/prewarm.go) and
reclamation use one ledger per host, partitioned by allocation pool.
All NAS gateways charge one shared pool at the queue. Check narrower
volume quotas too. Account in bytes.

`room = measured available bytes − floor − sum(remaining commitments)`

- Keep [DiskFloor](../v7/localfs/budget.go), at least 40 GiB on Macs,
  and any higher owner or share floor. Enforce an optional base quota on
  used plus promised space. No fixed per-cache slices. Reserve queue
  recovery and signed update staging space ahead of ordinary claims.
  Allow signed recovery into that reserve below floor after verification.
- Each row names pool epoch, claim ID, content or private attempt key,
  representation, holders, peak and allocated bytes reflected in the
  **same sample**. Remaining means peak less those bytes, clamped at zero.
  Use allocated blocks including metadata, never file length or guessed
  clone savings. Count a shared fetch once, each private copy separately.
  A 4 MiB archive already on disk plus a 7 MiB extraction owes 7 MiB.
  Keep the archive row through unlink. Free space already paid for it.
- The queue commits provisional claims with plans before delivery.
  Serialize allocation receipts with free-space sampling at the host.
  Recheck at delivery and before growth. Report monotonic revisions with
  custody. Merge by claim ID, charging unseen grants in full exactly once.
  Reject stale revisions. Reconcile before new writes after restart.
  Require exact release after writers and cleanup settle. Keep ambiguous
  claims charged, including hung NAS requests. Never credit planned frees.
- Budget simultaneous peaks for archive and tree, source unpack, model
  selection, build volume and published image, qualification, private
  view or full copy, scratch, outputs, logs, restore, overlapping saves,
  replica writes, repair and migration. Use manifests, `advanced.disk` and
  measured peaks. Discover unknown sizes before committing bulk space.
  Reserve in bounded increments for streams. On unexpected job growth,
  record the overrun, reclaim and hold new writes. External writers can
  consume headroom between samples. Use OS quotas for hard isolation.
- Qualification takes a byte claim alongside unrelated launches. A
  stalled download releases unused room after cancellation settles.
  [Withdrawn prewarms](../v7/worker/prewarm.go) retain charges until the
  helper exits. Their deadline never applies to a foreground build.
- On no fit, send per-pool `DiskNeed` to **every** otherwise eligible
  candidate with reclaimable space. Replan on changed samples. Sweep
  idle rebuildable entries oldest first, then eligible failed scratch
  after a fresh custody check. Protect active, queued, production and
  resume holds. Trim proactively toward the greater of floor and
  `min(20% of capacity, 150 GiB)`. [#3240](https://github.com/1kuna/mycelium/pull/3240)
- Apply ordered borrower claims **inside placement** across disk, RAM,
  cores and devices. Find ordinary plans and victims with the full
  candidate set. Test unrelated work against the remaining room on each
  host, including pending preparation and shared content. Allow backfill
  that fits. If a claim blocks the winner, try a free peer. Keep the
  original victim set for any preemption. Never redirect or add a stop
  to satisfy a claim. Count lenders until release. Convert
  claims to grants once, restore on failed launch and consume on confirmed
  start. Persist order, cancellation and expiry. [#3239](https://github.com/1kuna/mycelium/pull/3239)
