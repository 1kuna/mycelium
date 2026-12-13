# Fleet storage that survives a machine going offline

This proposal for [#3244](https://github.com/1kuna/mycelium/issues/3244)
applies the [shared queue's file contract](design-queue-consensus.md#files-stay-outside-raft)
to all fleets. It supersedes the NAS-primary step in [#3001](https://github.com/1kuna/mycelium/issues/3001).

**Keep two complete, verified copies of each accepted file. Put one on
a healthy NAS when available and one near the work.** Without a NAS,
pick two fleet disks. An owner can offer a disk simply by choosing a
folder. Every job still runs from local storage. The queue remembers
who holds the bytes and which version a job may use.

A worker producing a 20 GiB result can seal one copy on its data disk
and stream one to a peer. Either can stage the next job locally. If
the producer disappears, the peer can serve the entire result while
the queue arranges a replacement. The queue disk sees only metadata.

## What counts as two

A **base** is a managed directory with a stable ID, storage pool, host
and serving paths. It keeps accepted bytes until the queue releases them.
An evictable cache contributes zero durable copies.

- Test candidate pairs by removing one machine, disk pool, NAS appliance
  or gateway at a time from the route map. Require a surviving path to a
  complete copy and its key. Two shares on one NAS, two partitions on
  one disk, Windows and its guest, or two mounts behind one indispensable
  gateway fail this test. Group uncertain aliases together. Verify shared
  backing and common risks privately before activation. [#347](https://github.com/1kuna/mycelium/issues/347)
- In shared mode three voters need two durable votes for metadata.
  At least two ordinary trusted members must be able to serve files.
  Give them independent data handlers with bounded resources. A member
  can reach a base without a mount. Losing quorum pauses new decisions.
  Running commands spool locally. Standalone SQLite can protect the same
  bytes but losing its one authority still interrupts access. [MY-40](design-queue-consensus.md#membership-and-access)
- Two available independent bases suffice to publish by default. Three
  with enough spare room permit repair and writes after one goes away.
  With one, read surviving files and run work with verified inputs and
  adequate local spool. Hold dependent publications. With none, report
  unavailable and keep the custody and resume records. Never downgrade
  an acknowledgement. Independent backups cover wider loss and mistakes.

An owner can raise the required count. Apply the same selection, proof
and removal tests to the full set, requiring a receipt per independent
base. A three-copy policy needs three reachable bases for every new write.

Two copies cost 2× unique bytes. A 2+1 erasure code costs 1.5× but needs
three independent destinations to protect a new stripe and two fragments
to read it. While one of three machines sleeps, full copies can still be
written on the other two. A sole NAS authority is simpler until it goes
offline, when even warm workers cannot publish. Use a NAS as a preferred
peer. Folder sync and asynchronous bucket replication cannot certify a
queue offset at commit. Reuse v7's tus and SHA-256 implementation and
the existing queue transaction order. [Erasure coding](https://docs.ceph.com/en/latest/rados/operations/erasure-code/) · [Syncthing](https://docs.syncthing.net/users/untrusted.html) · [S3 replication](https://docs.aws.amazon.com/AmazonS3/latest/userguide/replication.html)

## Keep control disks clear

In the [December disk incident](https://github.com/1kuna/mycelium/issues/3024),
job and store writes shared an ext4 journal with SQLite and starved a
production service. One FULL WAL sync took 899 ms, including 482 ms
waiting for journal updates. A later queue lock wait lasted 4.28 s,
about 3 s in dirty-page throttling. Splitting journals cut the maximum
commit from 4,051 to 1.35 ms in a memory-backed test. Physical
contention and host-wide writeback remain risks.

Mark every standalone, voter, learner and critical-service disk **protected**
before choosing bases or admitting jobs. Include SQLite, WAL, Raft log,
snapshots, recovery space and service roots from inventory and owner
policy. Default an unclassified critical service to host-wide exclusion.
Map writable roots to journals, allocation pools and backing devices
(including APFS containers, stacked disks and virtual disks). Protect
ambiguous overlaps. A new partition, process or rate limit alone cannot
qualify a path. Recheck identity at open and before publication. A changed
mount suspends its grants.

Only an independent data device or another host can take bulk I/O.
Route attempts, temporary directories, logs, builds, caches, downloads,
result spools, verification and migration destinations accordingly.
Constrain writable paths in the launcher and builder. If confinement
cannot be proved, exclude that route. Test even separate devices under
dirty-page pressure. Keep control CPU, memory, sockets and bandwidth
reserved. A stalled mount gets one isolated helper with bounded outstanding
work. A timeout fences its result even when the syscall cannot return.

Choose queue roles and storage together before enabling replication.
Three single-disk machines can run a standalone queue on one and store
on the other two. Making all three voters leaves **zero** eligible data
disks. Keep that cutover closed and show the missing domains. Five
single-disk machines can split three voters and two bases. Three voters
with independent work disks can also compute. A NAS plus one independent
data disk suffices if the access graph passes. Use explicit membership
changes for an existing queue. Never evict a voter to make a file fit.

## Placement without tuning

Use dedicated workers' managed data roots and authorized NAS storage
automatically. Discover capacity through [volume probes](../v7/probe/disk.go).
Unrelated mounts, personal disks and interactive workstations require
an explicit offer. Use an empty private subdirectory, pin a volume ID
and root handle, and verify persistence across reopen. Check share identity,
writability and flush semantics before use. A missing share must never
turn into a local directory. Reuse the [cold-tier checks](../v7/files/cold.go)
and [Windows volume checks](../v7/install/personal_windows.go).

1. Filter by reachability, lending, project policy, durability, path
   independence and room for the entire write. Include outstanding claims.
   For independent bases the upper bound on new unique bytes is the
   smaller of half the total room and all room outside the largest base.
   Starting with 4, 1 and 1 TiB free gives at most 2 TiB, or 1 TiB if
   the largest starts offline. A single file must still fit on two bases.
2. Prefer pairs that stay reachable. Keep seven days of five-minute
   check-in bins, recording Off and missed windows. Compare time with
   neither route, then time with only one. Keep pairs within five
   percentage points of the best at each step. For unknown history
   use the role median or prefer dedicated over part-time. Prefer the
   owner's designated bases within that set, then a healthy NAS.
3. Minimize estimated seconds to publish plus expected staging seconds
   over the next 72 hours. Count queued consumers and recent reads by
   content and recipe, halving historical weight daily. For each miss use
   the path minimizing `latency + (queued + missing bytes) / bottleneck rate`
   over eligible disks and links. Include flush, verification
   and shared-link contention. Measure ordinary transfers after an
   initial 8 MiB probe on eligible roots. Break ties by spare room after
   placement, then stable IDs.
4. Feed those miss times into setup in [the estimator](../v7/learn/learn.go)
   and retain [the scheduler's](../v7/plan/route.go) rank, scarcity and
   completion objective. A cache hit removes transfer time. It never pins
   compute. Coalesce samples on check-in and bind plans to a versioned
   snapshot. Recompute stale plans. Reconsider placement on loss, pressure
   or policy change. Move for locality at most daily and only if predicted
   savings exceed twice the copy cost.

A designated 4 TB Windows HDD can store a full copy while On. With
two steadier peers, use the HDD for local reuse and overflow when a
peer fills. With only one steady peer, publish to both while On. Off
immediately refuses new operations and cancels transfers at the next
record. Fence late writes and leave sealed bytes in place. Never wake
the machine. [MY-72](DECISIONS.md)

## How a write becomes readable

Use the same transitions in standalone and replicated queues. Deduplicate
by `(scope, SHA-256, length)`. Give each generation, replica and attempted
extent a fresh opaque ID. The queue owns ordered extent references, key
wrappers, locations, claims, pins, expiry and receipts. Bases hold bytes.
Page large reference sets under the [queue's work bounds](design-queue-consensus.md#bound-each-decision-by-its-request).

1. **Reserve.** Authorize before revealing presence. Pin a healthy
   generation or join its import or repair. For new content commit
   upload ID, expected hash, size, destinations and space claims. Preflight
   is advisory. Return 507 `file_store_capacity` for a floor refusal and
   retryable 503 for missing routes. Replay accepted requests by receipt.
2. **Stream.** Keep [tus](https://tus.io/protocols/resumable-upload),
   ETag and Range for Go, Python and worker callers. A trusted handler
   hashes plaintext incrementally, seals it once and pipelines identical
   records to both bases. Run it on the producer when storing locally,
   else on the first trusted receiver, which forwards to the second.
   If neither can handle plaintext, a serving member fans out the stream
   in memory. Send payloads directly to handlers over separate connections.
   A restricted sender cannot certify its own digest.
3. **Prove.** Keep [64 MiB progress boundaries](../v7/files/store.go)
   and commit a shorter final extent at PATCH end. Under a checked root
   create exclusive immutable names, sync data and final names including
   parent directories, reopen and compare stored length and ciphertext
   SHA-256 to the handler's expectation. Require stable flush and uncached
   verification on NAS. The base agent (gateway for a passive share)
   signs a receipt binding the plan, volume generation, exact name, range
   and digest. Include the running SHA state in sealed data on both bases
   because it can contain plaintext. Rehash the committed prefix if the
   state format changes.
4. **Commit.** The writer checks all receipts against current policy,
   base epochs, session generation, previous offset and file fence. Advance
   the contiguous prefix and its receipts atomically. At EOF verify the
   whole plaintext SHA-256 and size before publishing, including for an
   empty file. Reject a mismatch and retire the bad session. Bind a
   [wheel](../v7/files/project_wheels.go) to its supplying project in
   the same commit. Reply only after durable commit and apply. Lost reply
   or election means read the committed offset and resume. A competing
   writer can leave only an unreferenced extent.
5. **Accept.** Snapshot and pin dependencies, verify the complete set,
   then recheck attempt, machine session, generation, cancellation,
   file fences and replica coverage in the transaction publishing a
   result or advancing a checkpoint. Apply the same rule to moves and
   reclamation. Network, bulk hashes, scans and payload I/O always run
   outside `q.mu` and the writer. [Current fence](../v7/core/leader_files.go)

A 32 GiB upload normally takes 512 extent commits plus setup, with at most
one uncommitted extent in flight. Stream in 1 MiB records. This bounds
retry cost without buffering the file. Batch small receipts within queue
limits, charge metadata space and yield to check-ins. Whole-file dedup
reuses unchanged members of a checkpoint or model. Changing one large
file costs a full rewrite but avoids a fleet-wide block index.

## What travels

| Data | Path and lifetime |
| --- | --- |
| Queue facts, votes and receipts | Local durable control storage with FULL sync. Workers own their custody journals. |
| Uploads, source, project wheels, results and kept diagnostics | Two bases. `myce result` verifies accepted references. Store bulk logs as immutable batches and commit ordered references with the [byte cursor](design-queue-consensus.md#make-v7-writes-replayable), preserving replay, pruning and installer exclusions. |
| NAS inputs and dependencies | Import declared files and manifest members once via an authorized reader. Verify and replicate before accepting, leaving owner originals alone. Reuse upstream output references directly. |
| Staged inputs, scratch, unpacked trees and pending outputs | Worker data disk only. [Stager](../v7/files/stager.go) coalesces misses by scoped key, verifies before rename, tracks readers and creates private copies or safe clones. Stage every input locally before launch (MY-36). |
| Environments | Build locally by locked recipe, target and isolation. Reuse [verified views](environments.md) within their trust boundary. Share permitted immutable packages. Keep installations and writable views local. |
| Model snapshots | Rebuildable peer cache by repository, revision and selection. Elect one downloader per scoped miss. Verify [hub identities](../v7/files/hub.go) and pin hashes. Check source entitlement for private reuse. Keep hub credentials local. Import irreplaceable weights as durable inputs. |
| Checkpoints | Keep [local_files](../v7/files/publisher.go), worker progress and newest-save coalescing (MY-43). Protect marker and members before advancing the accepted generation. Preserve final-save retry, resume floor and target compatibility. Retire the NAS mirror and single-copy bypass. |

Read verified local content first, then the cheapest permitted replica
or cache peer. Recheck pins at open, authenticate records before release
and verify the whole digest on materialization. Replace size-only cache
hits with immutable identity checks or rehash before use. Resume elsewhere
at a verified boundary. Keep [progress timeouts](../v7/files/transfer.go)
on headers and bodies. Renew grants for long transfers making progress.

## Whose bytes a machine can see

Today's [API](../v7/api/handler.go) and [transfer client](../v7/files/transfer.go)
trust a fleet bearer. Its holders are administrators. Enroll machine
keys and roles via one-use invitations over pinned TLS. Give members,
workers and bases distinct mutual TLS identities. Before admitting
restricted hosts, rotate the old bearer, retire worker bearer delivery
and exclude accounts with inherited credentials or broad mounts. Only
trusted operator endpoints receive the fleet credential. Exclude it
from redirects, peer requests, logs, jobs and payloads.

- Scope data to the project authorized by the operator or committed
  assignment. Keep unbound uploads owner-private until authorized
  attachment. Enforce scope on HEAD, Range, dedup, caches, logs, metadata,
  submit and placement. A project string or digest grants nothing.
  Shared hosts default to zero plaintext projects. Require explicit
  project permission and [native isolation](native-isolation.md) from
  other accounts, jobs and builders. An administrator can see plaintext
  processed on their machine.
- Issue signed internal grants bound to peer keys, operation, generation,
  range, audience and policy epoch. Recheck authority at renewal within
  60 s. Fence revoked identities at commit. Expiry bounds in-flight access.
  Unlink requires a committed retirement of that exact replica. Keep
  grants internal (MY-69).
- Seal records with [Go AES-GCM](https://pkg.go.dev/crypto/cipher#NewGCMWithRandomNonce)
  and derive a key per unique extent from a fresh generation key with
  HKDF. Authenticate scope, generation, extent ID, offset, length and encoding.
  Wrap generation keys under a fleet encryption key provisioned separately
  to trusted queue members and backed up with recovery material. Release
  data keys only to authorized handlers. Rewrap on rotation. A storage-only
  desktop holds opaque names and ciphertext. Sizes and timing remain visible.
  Count only bases trusted for persistence. Other hosts may cache
  ciphertext but cannot attest durability or receive keys.
- Hide base roots and keys from every job. Under `worker_data: ephemeral`,
  forbid local retention of that attempt's data, even as a replica on
  the executing host. Keep the [allowed package caches and deletion receipt](files.md#ephemeral-worker-data).
  Choose another pair or worker before granting.

## One capacity ledger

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
  cores and devices. Compute ordinary placement and victims first with
  the unchanged candidate set. For unrelated work admit that plan only
  if the remainder covers the claims, otherwise wait. Never redirect or
  add a stop. Count the lender until release. Convert a claim to a grant once,
  restore on failed launch and consume on confirmed start. Persist order,
  cancellation and queue-clock expiry. [#3239](https://github.com/1kuna/mycelium/pull/3239)

## Bandwidth and CPU

Extend the [shared copy budget](../v7/files/copy_budget.go) across reads,
writes, retries, verification and migration. The leader divides short
rate leases across flows sharing a bottleneck. Pace both ends, including
NAS readback, in up to 64 KiB increments with 250 ms maximum burst.
Start unknown paths at 4 MiB/s. Add 10% per healthy five seconds up to
70% of measured capacity after control and service reserves. Measure
service time excluding pacing. Cap background work at 10% of capacity.
Share fairly among saves, results and staging. Give single-copy repair
first use of the background share ahead of scrubs and moves.

On interactive hosts run all file I/O and hashing at OS background
priority, one stream and one hash worker initially. Every five seconds
halve rates on doubled baseline latency or owner pressure. Suspend
background work on sustained pressure. A local watchdog stops issuing
bulk work within one second of a missed check-in or queue sync over
100 ms. Resume cautiously after 30 healthy seconds. Keep control traffic
independent. Measure actual service latency and dirty-page stalls.

Hash while reading and verifying, reuse trusted digests on sealed files,
and budget readback. A raw 32 GiB file costs about 64 GiB of writes and
64 GiB of verification reads. At 100 MiB/s one 32 GiB pass takes
5.5 minutes. A base checks ciphertext hashes without decrypting.
Default to raw bytes. Trial
[bounded zstd](https://pkg.go.dev/github.com/klauspost/compress/zstd)
before encryption only on compressible data. Require ≥15% saved on a
256 KiB sample and measured encode plus decode time below saved transfer
time. Skip archives, compressed weights and busy CPUs. Cap decoded size
and window. Reserve raw size plus framing and retain plaintext offsets.

## Loss, repair and expiry

- **Brief absence.** Stop routing on failed progress or a missed heartbeat.
  Retry reads elsewhere immediately. Report degraded bytes. Wait 15
  minutes before bulk repair to avoid copying a sleeping disk. Skip the
  grace period for blocked publications. Rebuild an active upload's
  committed prefix on the replacement before advancing its offset.
- **Long absence.** After grace, or immediately on corruption or explicit
  retirement, reserve another independent base. Pin the surviving
  generation, copy missing extents, verify against committed hashes and
  commit the new location before releasing any old one. Compare the
  placement revision and required surviving count in that transaction.
  Repair active prefixes and resume floors first. Persist progress by
  extent across elections. Transferring 1 TiB at 10 MiB/s takes 29 hours
  before verification. Show bytes at risk, ETA and missing space.
- **Return or permanent loss.** Reconcile IDs, epochs and tombstones
  before serving. Reverify suspect content. Retire a redundant copy
  through the same placement transaction. Explicit removal retires the
  identity permanently. Quarantine checksum failures. Verify on read
  and scrub retained extents over 30 days, reporting overdue bytes.
  If all paths fail, distinguish unreachable from proven loss. Freeze
  affected references, seek a verified cache or independent backup and
  restore the exact digest. Preserve `checkpoint_floor_missing` for an
  unrecoverable save. Never roll progress back silently.
- **Expiry.** Keep [MY-47](files.md#how-long-files-stay) at 72 hours
  from completion, or last accepted activity for unused uploads. Preserve
  retention zero, live dependencies, registered extensions, project wheel
  bindings, pending publications, recovery and same-ID resume holds.
  Age by queue time even after a move. Expired results return
  `result_expired` even if another reference keeps identical bytes.
  Commit condemnation only after the last pin and hold. Unlink exact
  retired names asynchronously, retry offline deletions on return and
  retain deletion evidence until acknowledged or the base retires.
  Reclaim orphan writes only after fencing their plan and reconciling
  outstanding writers. Re-upload after condemnation uses a new generation.
  [Current sweep](../v7/files/retention.go)

## Owner controls

Proposed commands use local folder selection and stable base IDs.
Ordinary submit, resume and result commands need no storage settings.

```text
myce storage
myce storage add PATH --limit 3TiB
myce storage policy --prefer BASE --rate 20MiB/s
myce storage policy --project PROJECT --only BASE1,BASE2,BASE3 --copies 3
myce storage remove BASE
```

The local owner offers a folder and optional limit, also available in
the Windows app. Dedicated enrollment trusts managed storage by default.
An operator approves other offers separately from execution permission.
Enforce allowlists and use preferences to break ties. Reject impossible
policies with the missing domains. Verify relocation before declaring a
removal or policy change complete.

Keep `myce status` quiet when healthy. On change show the affected job,
reason, owner, next automatic action or smallest remedy. For example,
“Waiting for a second copy. One disk needs 6 GiB above its floor.
Reclaiming on two machines.” `myce storage --json` adds domains, paths by
role, placement reasons, online history, room and commitments, dedup and
transfer savings, pressure, repair and verification debt. Restrict detail
by caller. Ship CLI, Python, status and [embedded skill](../skills/mycelium/SKILL.md)
together at each workflow change.

## Moving the live data

1. **Account.** Preserve a [complete recovery generation](operations.md#preserve-one-complete-generation)
   and keys. Today's [cold tier](operations.md#configure-a-v7-queue-cold-tier)
   accepts locally and demotes under pressure. Keep that single authority
   serving during pre-copy. Upgrade through the previous release window,
   drain work on protected paths and reconcile workers. Budget old data,
   both destinations, spools and journal growth. Baseline upload, stage,
   restore and result rates for comparison.
2. **Copy while serving.** Pin a queue snapshot and change journal.
   Record durable dirty intents before filesystem-only mutations and
   reconcile unfinished intents on restart. Independently walk local hot
   files, cold-only and duplicate NAS blobs, legacy mounted stores,
   uploads, [restoration markers](../v7/files/restore_uploads.go), expiry
   markers, wheels, logs, inputs, models, registered artifacts and
   checkpoint generations including mirrors. Derive project bindings
   from references, preserving owner-only unattached uploads. Rehash
   acknowledged prefixes and check saved state, length and offset.
   Match mirrors to accepted manifests. Persist per-generation extent
   receipts for restart. Rebuild cache indexes from verified identities,
   preserving live readers and private spools.
3. **Seal.** Replay additions and removals. A journal gap requires a
   fresh snapshot. Resolve deletions and conflicting copies against queue
   fences and restoration state. Block on unknown roots, ambiguous scope
   or missing data. Pause offers, uploads, expiry, demotion, mirroring and
   every metadata writer, drain requests and seal a final sequence.
   Running workers spool. Compare a fresh independent inventory to the
   [full manifest](design-queue-consensus.md#what-the-seal-covers).
   Verify every required byte with each location absent in turn, through
   another member for shared mode. Fence old writers and restart paths.
   Any mismatch blocks activation. Bind the manifest digest and storage
   epoch to one committed switch. Use the same seal if queue authority
   moves too.
4. **Reopen.** Reconcile pending publications and claims first. Prove
   submit, interrupted upload, restore and fetch with the old store
   offline and compare rates. Before activation resume the source only
   after fencing the target and proving it never served. Treat uncertain
   activation as live. Afterwards recover forward or use a current
   sealed export from surviving authority.
   Retire sources only after verified recovery and reconciliation. Remove
   [local-store wiring](../v7/dev/node.go), pressure demotion, mirror loop,
   old upload restoration and dual reads. Keep one runtime path.

## Build order and acceptance

Use temporary roots, injected time and fake inventory on a laptop.
Label simulated domains in `myce dev`. Keep new writers inactive until
migration. Require independent review of the final head under [MY-77](DECISIONS.md).

1. **Domains and disk isolation.** Replay three through six machines.
   Reject alias pairs, a detached share, a protected temp directory and
   a guest disk on a voter. Pass each single-loss graph test with a NAS,
   without one and with a part-time desktop in both configurations.
2. **Ledger and placement claims.** Race two grants, a repair and
   extraction through restart. Assert 7 MiB pending, reclaim on the
   second host and identical unrelated victims. Pass all [five preparation cases](https://github.com/1kuna/mycelium/issues/3032).
3. **Peer identity and sealed bases.** Exercise enrollment, expiry,
   revocation, key recovery and scope isolation across all API routes.
   An unauthorized desktop can neither decrypt nor enumerate another
   project's files. Reject a changed record and a replayed receipt.
4. **Publish and retrieve.** Crash at each flush, receipt, commit and
   reply. Resume from the exact offset after election. Lose either
   destination and fetch every acknowledged byte. Race cancel, final
   save and duplicate result. Prove one accepted generation.
5. **Repair and retention.** Simulate minutes, days, permanent loss,
   corruption, no spare disk and interrupted repair. Rejoin after expiry
   and re-upload. Delayed cleanup must preserve the new copy.
6. **Locality, budgets and controls.** Use a repeated model, shared
   archive and ephemeral job. Measure one origin fetch, zero warm payload
   bytes, deletion receipts and aggregate caps. Switch Off mid-upload,
   change policy and verify CLI, status and embedded skill examples.
   Gate compression on measured end-to-end benefit.
7. **Migration and qualification.** Interrupt each step with a cold-only
   object and half upload. Omit a wheel, prefix or tombstone to prove
   refusal. Rehearse sealed return after new writes. Pass the [queue load gates](design-queue-consensus.md#proof-required-before-deployment)
   including laptop check-in p99 below 50 ms at 10 workers and 500 queued
   jobs. On isolated hardware exercise all voter pairs under builds,
   uploads and catch-up. Require busy check-ins within one second under
   healthy load and a new decision within 75 s of a stalled leader.
   Verify native flush durability and owner and service latency budgets.

## Open risks

Qualification must establish which NAS and Windows stacks honor durable
publication, how much file traffic a voter can serve within its sync
budget and how long a final verification takes. Measure the seal against
worker spool room and custody deadlines. A failed rehearsal blocks the
switch. Loss of every key copy is as final as loss of every disk.

## Decision for Zach

May dedicated on-demand machines serve files between jobs while already
awake under MY-45? I recommend yes, at background priority. Restricting
service to job windows saves idle I/O but can leave a fleet waiting for
two machines to take work before it can accept the inputs for that work.
