# A shared queue on ordinary fleet machines

Approved design for [MY-40](DECISIONS.md#my-40) and
[#1176](https://github.com/1kuna/mycelium/issues/1176). The
[single-queue design](design-proposal.md) stays in force until the stage 3
cutover.

The [fleet replication proposal](design-queue-consensus.md) revisits where
commits live and what must stay online after the loss of one disk or machine.

## Recommendation

Use the NAS to keep one authoritative record of queue changes. Run a small
PostgreSQL database **on the NAS itself**, using its local storage, with a
separate network connection from the SMB file share. Every enabled fleet
machine runs the queue beside its worker, keeps a local SQLite copy of the
committed records, and can serve reads or take over coordination. One machine
at a time orders changes. A single surviving fleet machine can run the queue
as long as it can reach the database. Sleeping or removing a machine never
changes how many machines must be online.

Keep inputs, outputs and durable checkpoints on the NAS. A worker stages
verified bytes to its own disk as needed and sends its own new artifacts to
the NAS. Caches are disposable after custody and delivery obligations settle.
The queue copies records such as job specs, grants, usage and artifact
references. Keep the current [retention and checkpoint rules](files.md)
and remove bulk transfer, hashing and file-share operations from queue
transactions.

This removes the dependency on any **fleet machine** and makes the NAS
database a shared dependency even for cached work. A coordinator crash can
briefly delay new decisions while another machine takes over. Already-started
work on the other machines keeps running as far as its own dependencies allow.
Jobs tied to hardware that is offline wait for compatible capacity.

## What we measured

| Measurement | Result |
| --- | --- |
| Live SQLite file sizes, 2026-11-25, from a read-only directory listing | Database **8,157,110,272 bytes (7.60 GiB)**, WAL **7,329,512 bytes (6.99 MiB)**, shared-memory file **32 KiB**. File size includes retained history, indexes and any reusable pages. The listing cannot show the size of active records or table contents. |
| Job payload, earlier file-store snapshot | About **88 GiB** in the old store at that instant, subject to custody and retention. [File-store correction](https://github.com/1kuna/mycelium/pull/2040#issuecomment-7169120452) |
| Stage 0–1 laptop fixture, 11,500 retained jobs | WAL **598,362 → 494,469 B/s**, or **51.7 → 42.7 GB/day** if sustained. After stage 1, bound row values included about **585 kB/s** of wait diagnostics, **50 kB/s** of control state, **2.7 kB/s** of usage and **1.3 kB/s** of job rows. Those are separate measures from WAL bytes and actual replication traffic. [Stage 0 report](https://github.com/1kuna/mycelium/blob/a41607ba78670d5ab96d4acc072f34129e849b34/docs/queue-write-baseline.md) |

A full cold copy is already multi-GiB, so a returning machine keeps its local
copy and catches up by record number. NAS commit latency, durability and
catch-up results are on [#1176](https://github.com/1kuna/mycelium/issues/1176).

## Why a NAS database

A shared queue needs one atomic order of decisions: two callers must not both
claim the same waiting job. The chosen design, A, gets that order from a
NAS database. Three other ways were weighed and rejected.
Majority voting stalls whenever a majority of the last agreed group is
offline, which the Macs' sleep and departures make routine. Scheduling while
disconnected needs conflict rules for starts, cancellations, results and
quotas, and can run work twice during a split. A managed database elsewhere
adds a service, credentials and a WAN dependency while job bytes still need
the NAS.

A file lock on the share isn't enough either. The Macs have repeatedly lost
their SMB mounts ([#2058](https://github.com/1kuna/mycelium/issues/2058)), an
SMB lock belongs to a handle the server may keep for reconnect, and a lock
can't reject an old owner's local writes or replies. A database connection
grants a numbered, renewable turn and refuses a stale writer.

## How A works

1. **One durable decision.** In a short database transaction, lock the
   coordinator record, check its owner and handover number, check expiry
   against database time after taking the lock, and append the next
   ordered change. Taking over increments the handover number under that
   same lock. Use durable commits.
   Acknowledge assignments, starts, cancellations and results only after the
   transaction commits. For a lost reply, look up the stable operation or
   submission key before retrying. A failed renewal or uncertain write
   stops new grants until authority and the committed outcome are known.
   No file I/O or worker RPC runs inside this transaction or the queue mutex.
   [PostgreSQL commit durability](https://www.postgresql.org/docs/current/runtime-config-wal.html)
2. **Take over from the committed record.** Reuse stage 1's changed-row
   batches. Define a versioned form with stable IDs, assigned sequences and
   explicit deletes. Stream changes to each machine's local SQLite copy and
   keep a verified snapshot plus the subsequent changes on the NAS
   ([retention](https://github.com/1kuna/mycelium/issues/2157): the
   coordinator snapshots its copy once the changes since the last snapshot
   reach that snapshot's size, and prunes below the previous one). The NAS
   commit need not wait for another machine's copy. Before serving decisions,
   the new coordinator applies every committed change through the handover
   point. Local status/history reads can share load. Freshness-sensitive
   reads, waits and negative lookups catch up or go to the authority. Workers
   use the local queue endpoint. External clients retry known authenticated
   endpoints under the same fleet identity, without the old host or its keys
   being needed at runtime.
3. **Keep attempt checks.** A worker handles launch and stop instructions
   against the current committed handover number and exact job, attempt and
   worker session. A stale coordinator cannot commit new authority. After
   handover, reconcile outstanding grants, live sessions and physical release
   before making replacements. Reports from an already-running attempt can
   still be accepted if that exact attempt remains current. Keep the existing
   startup and worker-loss rules so handover does not itself count as worker
   loss. An isolated old attempt can still run briefly after reassignment as
   today. Publish only the result the queue accepts.
4. **Keep file custody separate.** Stage or upload immutable bytes in
   attempt-specific storage, verify the durable NAS copy, then commit the
   accepted artifact or checkpoint reference under the attempt check.
   Reclaim unreferenced bytes through retention. Publish managed destinations
   from the accepted reference only. A mutable destination must serialize
   replacement with its own current-version check to keep delayed delivery
   from overwriting a newer result. Keep pending bytes through replay.
   Local-first checkpoints still write locally first, but in shared mode
   durable acceptance needs the NAS copy. A share outage can therefore
   delay a save that today can queue an asynchronous mirror. A mount
   fault with the database reachable holds only work that needs that
   backing. External writes still need repeat-safe outputs. [File contract](files.md)

Each addition addresses one failure. The renewable turn lets a survivor
take over a vanished coordinator. The handover number prevents a former
coordinator from writing after it returns. Saving the change on the NAS
before replying prevents an acknowledged write from dying with one
machine, even if all the other copies were asleep. Pick renewal and
handover timing from measured commit, network and start latency.

## What keeps working

| Failure | What the fleet does |
| --- | --- |
| **Coordinator goes down** | Already-started work elsewhere continues. New decisions resume after a reachable machine takes the expired turn and catches up. Accepted queue records and durable NAS files survive. |
| **Any other fleet machine goes down** | No handover and no change to write availability. Work on that machine follows existing loss, release and checkpoint rules. Other machines continue. |
| **NAS or its database goes down** | No new starts, authoritative writes or result acknowledgements. Local copies can serve clearly marked last-known status. Already-started jobs can continue where local dependencies permit and buffer pending reports. Recover from the NAS database when it returns. Permanent NAS loss can lose writes newer than the surviving copies or backups, as well as job files without a storage backup. |
| **Network splits** | The coordinator and workers that can reach it keep using the database. If the coordinator loses database access, a reachable machine can take over after expiry. If both sides can reach the database but cannot reach each other, the side cut off from the current coordinator waits while it holds the turn. Existing attempts can keep running locally. |
| **Two fleet machines go down at once** | Any remaining machine with database access can coordinate, even if it was asleep and must catch up. If none remain online, work resumes when one returns. If the NAS is one of the losses, the NAS-outage row applies. |

## Shortest path from today

1. **Stages 0–1, done.** One write path with post-commit publication and the
   injected clock ([#2099](https://github.com/1kuna/mycelium/pull/2099)).
2. **Stage 2, done.** Several queue processes over a disposable PostgreSQL
   cluster prove catch-up, lost commit replies, a returning old coordinator,
   handover of a running job and a single survivor on a laptop
   ([shared queue laptop proof](https://github.com/1kuna/mycelium/blob/3d6c3424e3a5e80d8e73accd32b5917a1f1838f9/docs/development.md#shared-queue-laptop-proof)).
   The real NAS qualified for durability and latency under file I/O; results
   are on [#1176](https://github.com/1kuna/mycelium/issues/1176).
3. **Stage 3, switch authority once and prove the upgrade path.** Briefly
   hold old queue writes, settle committed work and import the final
   consistent state. Fence the old writer before enabling the shared mode.
   Keep exact running attempts and custody, then prove normal submit,
   assignment, wait, cancel, checkpoint resume and verified result fetch
   with the original queue host offline. Include a planned handover and a
   coordinator process crash. **Only after this proof can the original
   host go down for the upgrade without serving the queue.** Check any
   unrelated services and jobs that need its hardware separately. For a
   return to single-queue mode, first fence shared writers, then restore
   from the latest shared commit with verified file references. An older
   pre-cutover backup would lose acknowledged work.
4. **Share more planning if it limits starts.** Move candidate placement
   calculation to local queues only if measured coordinator load warrants
   it. Confirm the proposal against current priority, capacity, custody and
   attempt records in the same ordered write. Reads, local staging and
   transfer already spread out in stage 3.

## Accepted limits

New starts may wait briefly while the next machine takes over coordination
and catches up; running jobs keep going. New starts and queue changes wait
while the NAS database is down, even for cached jobs. The shared setup
requires a NAS; fleets without one keep the single queue.

The [r6.77 rehearsal and migration procedure](https://github.com/1kuna/mycelium/blob/3d6c3424e3a5e80d8e73accd32b5917a1f1838f9/docs/design-queue-beyond-one-host.md#shared-queue-cutover-and-rollback) is in Git history.
