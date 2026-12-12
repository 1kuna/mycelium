# A shared queue on ordinary fleet machines

## Recommendation

Follow the [replicated queue implementation contract](design-queue-consensus.md)
for [MY-40](DECISIONS.md#my-40) and
[#1176](https://github.com/1kuna/mycelium/issues/1176). Keep standalone
SQLite authoritative until the [sealed cutover](design-queue-consensus.md#moving-the-live-queue).

Every trusted member keeps a complete local copy. Three ordinary fleet
machines vote in one embedded Raft group. A decision requires two durable
copies, with both majorities required during a membership change. The
leader serves all authoritative reads and writes. Learners replicate and
may serve explicitly stale diagnostics. Payload files use independent
shared storage.

The 2026-12-12 ruling supersedes the
[PostgreSQL recommendation](https://github.com/1kuna/mycelium/blob/d57da1a02239b665b0609e582400f61c75de884c/docs/design-queue-beyond-one-host.md).
The renewable turn let a single surviving machine coordinate, but every
change still depended on one database disk. The new design can lose one
voter or its disk and continue after a brief handover. A lone voter waits
for a majority.

## What we measured

| Measurement | Result |
| --- | --- |
| Live SQLite file sizes, 2026-11-25, from a read-only directory listing | Database **8,157,110,272 bytes (7.60 GiB)**, WAL **7,329,512 bytes (6.99 MiB)**, shared-memory file **32 KiB**. File size includes retained history, indexes and any reusable pages. The listing cannot show the size of active records or table contents. |
| Job payload, earlier file-store snapshot | About **88 GiB** in the old store at that instant, subject to custody and retention. [File-store correction](https://github.com/1kuna/mycelium/pull/2040#issuecomment-7169120452) |
| Stage 0–1 laptop fixture, 11,500 retained jobs | WAL **598,362 → 494,469 B/s**, or **51.7 → 42.7 GB/day** if sustained. After stage 1, bound row values included about **585 kB/s** of wait diagnostics, **50 kB/s** of control state, **2.7 kB/s** of usage and **1.3 kB/s** of job rows. Those are separate measures from WAL bytes and actual replication traffic. [Stage 0 report](https://github.com/1kuna/mycelium/blob/a41607ba78670d5ab96d4acc072f34129e849b34/docs/queue-write-baseline.md) |

These are historical sizing measurements. Keep local copies across
restarts and catch up from retained records or a verified snapshot.
The [earlier rehearsal](https://github.com/1kuna/mycelium/issues/1176)
used a different authority. Qualify the new design with the
[laptop harness and all three voter pairs](design-queue-consensus.md#proof-required-before-deployment).

The [r6.77 rehearsal and migration procedure](https://github.com/1kuna/mycelium/blob/3d6c3424e3a5e80d8e73accd32b5917a1f1838f9/docs/design-queue-beyond-one-host.md#shared-queue-cutover-and-rollback) is in Git history.
