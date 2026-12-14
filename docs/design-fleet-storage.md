# Fleet storage that survives a machine going offline

This proposal for [#3244](https://github.com/1kuna/mycelium/issues/3244)
extends the [shared queue's file contract](design-queue-consensus.md#files-stay-outside-raft)
and supersedes the NAS-primary step in [#3001](https://github.com/1kuna/mycelium/issues/3001).

The 2026-12-14 plan replaced this proposal's replication, repair, cold-tier
and mirror parts with [two kept copies](files.md#two-kept-copies-with-or-without-a-nas),
designed on the issue. The disk layout and capacity sections still apply.

**Keep two verified copies on independent bases.** Prefer a healthy
NAS and a disk near consumers, or two fleet disks. One machine can
start alone with a visible single-copy limit. Owners can offer a disk
by choosing a folder. Jobs always process inputs locally.

A worker producing a 20 GiB result can seal one copy on its data disk
and stream one to a peer. Either can stage the next job locally. If
the producer disappears, the peer can serve the entire result while
the queue arranges a replacement. The queue commits only metadata.

## What an acknowledgement protects

A **base** is a managed directory with a stable ID, storage pool, host
and serving paths. It keeps accepted bytes until the queue releases them.
An evictable cache contributes zero durable copies.

- **Standalone.** At first setup or migration, a fleet with only one
  registered base can publish with one verified copy. Show
  **One copy · no failover** on submit, status and fetch. A disk failure
  can lose the queue and files. A second independent base raises the requirement to
  two for new writes and starts backfill, including upload prefixes.
  Show the remaining single-copy bytes until repaired. Loss of the sole
  queue still interrupts access even with two copies.
- **Shared.** Before activation require two verified copies of every
  retained generation and acknowledged upload prefix, three voters
  and two ordinary trusted members able to serve surviving storage.
  Losing quorum pauses decisions while commands spool locally.
  [MY-40](design-queue-consensus.md#membership-and-access)
- **Independence.** Remove each host, pool, appliance and gateway in turn
  from the route map. Require a surviving path to the bytes and key.
  In standalone assess payload independence separately from authority.
  Two partitions on a disk, two shares on a NAS, a guest and its host
  or two mounts behind the same essential gateway share one fate. Group
  unknown aliases together. Verify backing privately. [#347](https://github.com/1kuna/mycelium/issues/347)
- **No automatic downgrade.** Persist the required count. Owners can
  raise it. Apply placement, receipt and removal checks to the full
  set for each generation and prefix. An outage, removal, full disk or
  election never lowers the count. With one survivor of a pair, serve
  reads and verified work with spool room. Hold publications missing a
  copy. With three bases and enough spare room, two can keep writing
  after a loss under the default policy. Independent backups cover wider loss.

Two copies cost 2× unique bytes. A 2+1 erasure code costs 1.5× but needs
three independent destinations to protect a new stripe and two fragments
to read it. While one of three machines sleeps, full copies can still be
written on the other two. A sole NAS authority is simpler until it goes
offline, when even warm workers cannot publish. Use a NAS as a preferred
peer. Folder sync and asynchronous bucket replication cannot certify a
queue offset at commit. Reuse v7's tus and SHA-256 implementation and
the existing queue transaction order. [Erasure coding](https://docs.ceph.com/en/latest/rados/operations/erasure-code/) · [Syncthing](https://docs.syncthing.net/users/untrusted.html) · [S3 replication](https://docs.aws.amazon.com/AmazonS3/latest/userguide/replication.html)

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

### Four configurations

| Fleet with qualified layouts | Placement and loss |
| --- | --- |
| One single-disk machine | Standalone control volume and one storage base. Submit, compute, save and fetch locally. Adding another machine enables replication. |
| Three steady single-disk machines without a NAS | All three vote, compute and store. Choose a pair near consumers. After any loss the surviving voters can repair onto the remaining free location for each affected file. |
| NAS and five machines | All five can compute, including voters and learners. Use NAS plus a consumer. On NAS loss use two machines. Treat two NAS gateways as one storage location. |
| Three voters and two part-time machines without a NAS | Keep a steady pair on voters when it fits. Both personal machines can be Off together. While On they add compute and offered storage. With a NAS, include it in the same selection. |

**Before a base becomes a learner**, require separate trust for queue
membership. Plan protected roots and reserve peak seed, log and catch-up
space against existing claims. Keep serving compatible replicas and jobs.
Fence conflicting allocations, drain their writers naturally and verify
replacement copies before releasing old names. Rehearse catch-up under
load, then recheck role, custody and placement revisions and coverage at
admission. A failed preflight leaves the old role serving. Monitor real
catch-up and repeat the [voter checks](design-queue-consensus.md#membership-and-access)
before promotion. If a live control path degrades, pause competing I/O,
repair elsewhere and move the role through normal membership changes
before reuse.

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
   the largest starts offline. Check each file against its required set.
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
   records to the required bases. Run it on a trusted producer when
   storing locally, else on a trusted receiver that forwards to the
   other bases. If only a serving member can handle plaintext, it fans
   out the stream in memory. Use separate connections to handlers.
   A restricted sender cannot certify its own digest.
3. **Prove.** Keep [64 MiB progress boundaries](../v7/files/store.go)
   and commit a shorter final extent at PATCH end. Under a checked root
   create exclusive immutable names, sync data and final names including
   parent directories, reopen and compare stored length and ciphertext
   SHA-256 to the handler's expectation. Require stable flush and uncached
   verification on NAS. The base agent (gateway for a passive share)
   signs a receipt binding the plan, volume generation, exact name, range
   and digest. Include the running SHA state in sealed data on each base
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
   outside `q.mu` and the writer. [Current fence](../v7/core/executor_sweep.go)

A 32 GiB upload normally takes 512 extent commits plus setup, with at most
one uncommitted extent in flight. Stream in 1 MiB records. This bounds
retry cost without buffering the file. Batch small receipts within queue
limits, charge metadata space and yield to check-ins. Whole-file dedup
reuses unchanged members of a checkpoint or model. Changing one large
file costs a full rewrite but avoids a fleet-wide block index.

### Keep slow verification alive

A 64 MiB readback at 20 MiB/s takes 3.2 s. The [worker watchdog](../v7/files/transfer.go)
can start at 1 s. Give each PATCH an attempt ID and expose a separate
authenticated progress read from its handler. While body progress is idle,
sample bytes received, flushed and verified per destination and the
committed offset every half window over a separate connection. Advance
the watchdog only on rising counters or a completed phase for this attempt.
Report verification by 1 MiB record. Generic queue pings and repeated
answers earn no time. A silent or stuck handler times out. Resume from
tus HEAD, which exposes only committed offsets. A disconnected sender
can reattach to bounded verification of a received extent. Fence abandoned
writers before retry. Ship this capability in the CLI, [Python client](../clients/python/src/mycelium/transfer.py)
and worker before activation. Check support before accepting an upload.
Respect explicit caller deadlines.

## What travels

| Data | Path and lifetime |
| --- | --- |
| Queue facts, votes and receipts | Local durable control storage with FULL sync. Workers own their custody journals. |
| Uploads, source, project wheels, results and kept diagnostics | Required replicas. `myce result` verifies accepted references. Store bulk logs as immutable batches and commit ordered references with the [byte cursor](design-queue-consensus.md#make-v7-writes-replayable), preserving replay, pruning and installer exclusions. |
| NAS inputs and dependencies | Import declared files and manifest members once via an authorized reader. Verify and replicate before accepting, leaving owner originals alone. Reuse upstream output references directly. |
| Staged inputs, scratch, unpacked trees and pending outputs | Worker data disk only. [Stager](../v7/files/stager.go) coalesces misses by scoped key, verifies before rename, tracks readers and creates private copies or safe clones. Stage every input locally before launch (MY-36). |
| Environments | Build locally by locked recipe, target and isolation. Reuse [verified views](environments.md) within their trust boundary. Share permitted immutable packages. Keep installations and writable views local. |
| Model snapshots | Rebuildable peer cache by repository, revision and selection. Elect one downloader per scoped miss. Verify [hub identities](../v7/files/hub.go) and pin hashes. Check source entitlement for private reuse. Keep hub credentials local. Import irreplaceable weights as durable inputs. |
| Checkpoints | Keep [local_files](../v7/files/publisher.go), worker progress and newest-save coalescing (MY-43). Protect marker and members before advancing the accepted generation. Preserve final-save retry, resume floor and target compatibility. Retire the NAS mirror and bypass. |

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
- **Ephemeral custody follows the attempt.** A separate storage account
  can hold encrypted queue replicas on the same machine. Hide its roots
  and keys from workers and jobs. Stage privately, forbid promotion of
  attempt files into caches or bases and publish through the same verified
  transfer. After acceptance, delete and verify all attempt data and key
  material. Report independent queue retention separately from the
  [worker deletion receipt](files.md#ephemeral-worker-data). If the host
  cannot isolate these roles, relocate the conflicting replica before
  launch or use another worker.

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
  cores and devices. Find ordinary plans and victims with the full
  candidate set. Test unrelated work against the remaining room on each
  host, including pending preparation and shared content. Allow backfill
  that fits. If a claim blocks the winner, try a free peer. Keep the
  original victim set for any preemption. Never redirect or add a stop
  to satisfy a claim. Count lenders until release. Convert
  claims to grants once, restore on failed launch and consume on confirmed
  start. Persist order, cancellation and expiry. [#3239](https://github.com/1kuna/mycelium/pull/3239)

## Bandwidth and CPU

Extend the [shared copy budget](../v7/files/copy_budget.go) across reads,
writes, retries, verification and migration. The leader divides short
rate leases across flows sharing a bottleneck. Pace both ends, including
NAS readback, in up to 64 KiB increments with 250 ms maximum burst.
Start unknown paths at 4 MiB/s. Add 10% per healthy five seconds up to
70% of measured capacity after control and service reserves. Measure
service time excluding pacing. Cap background work at 10% of capacity.
Reserve that share for single-copy repair while degraded, even with
continuous writes. Let idle capacity return to saves, results and staging.
Reserve target space for outstanding repairs before placing unrelated
new data. Scrub and rebalance last.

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
  extent across elections. Report exposed bytes and time at risk as
  grace plus backlog divided by measured **verified** repair goodput.
  Each TiB adds 29.1 hours at 10 MiB/s or 2.9 hours at 100 MiB/s.
  With no spare room or progress, report the blocker and unknown ETA.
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

Summarize protection in `myce storage`. Surface single-copy mode even
when healthy. On change show the affected job,
reason, owner, next automatic action or smallest remedy. For example,
“Waiting for a second copy. One disk needs 6 GiB above its floor.
Reclaiming on two machines.” `myce storage --json` adds domains, paths by
role, placement reasons, online history, room and commitments, dedup and
transfer savings, pressure, repair and verification debt. Restrict detail
by caller. Ship CLI, Python, status and [embedded skill](../skills/mycelium/SKILL.md)
together at each workflow change.

## Online migration

Two reads of 1 TiB at 100 MiB/s take 5.8 hours. Do those reads while
the fleet serves. Apply the [queue seal](design-queue-consensus.md#what-the-seal-covers)
to a continuously verified inventory. At the final sequence prove the
identity and coverage of every pinned generation by its manifest root.
This refines the file verification step in [#1176](https://github.com/1kuna/mycelium/issues/1176).
Keep its authority and worker reconciliation fences.

1. **Capture before enumeration.** Preserve a [recovery generation](operations.md#preserve-one-complete-generation)
   and keys. Measure upload, stage, restore and fetch rates. Keep the
   [local store and pressure demoter](operations.md#configure-a-v7-queue-cold-tier)
   serving. Upgrade and drain legacy writers before snapshot B. Enable
   the bounded journal before B. Commit metadata effects with their
   mutations. For filesystem-only changes persist a sequenced dirty
   intent before touching bytes and a completion after sync. Reconcile
   interrupted intents on restart. Reject untracked mutations and
   unresolved intents at seal.
2. **Pin and prove online.** Walk namespaces independently of the queue
   index. Include hot and cold blobs, unbound uploads, [restoration state](../v7/files/restore_uploads.go),
   expiry markers, wheels, logs, inputs, models, extensions, checkpoint
   generations and mirrors. Match mirrors to accepted manifests and
   resolve duplicate hot and cold names against queue fences. Block on
   ambiguous scope or expiry. Preserve private spools and live cache
   readers, rebuilding indexes from verified identities. Freeze acknowledged
   prefixes by immutable extent and rehash to check length, offset and
   saved state. Pin exact generations against replacement and unlink.
   Journal logical expiry normally. Copy, sync and verify each destination.
   For shared mode, read through another member with each location excluded
   in turn. Persist proofs by generation, physical identity, digest, length,
   storage epoch, policy and route set. Resume at verified extents.
3. **Catch up continuously.** Replay changes after B in order, including
   removals. Advance the journal cursor into durable, bounded staging
   independently of copying bytes. Reverify changed generations or lost
   pins. A gap or uncertain identity invalidates affected evidence.
   Reseed on a missing sequence. Build separate canonical hash trees
   from expected source facts and independently enumerated destination
   bytes and receipts. Compare logical leaves including tombstones,
   scope, offsets and retention. Keep a verified watermark and update
   dirty branches only. Pinning requires exclusive mutation control or a
   stable snapshot. An unchecked directory listing or mtime cannot
   extend a proof.
4. **Admit a bounded pause.** Limit the pause to 10 s or half the shortest
   remaining [custody window](v7/custody-model.md), whichever is shorter.
   Measure from the first gate through resumed service and first
   check-ins. Reconcile launch custody and obtain fresh worker reports.
   Budget drain, dirty-leaf reconciliation, fences and switch from loaded
   rehearsals. For example, with 10 s total, 4 s for fixed work and 2 s
   reserved for safe abort, 20 MiB/s of verified throughput allows at
   most 80 MiB outstanding, including in-flight writes. Reduce that cap
   for additional metadata work. If the tail cannot fit, pace imports
   and keep serving.

   Each worker reserves above floor for its spool, bounded bursts, peak
   enforced log and report rates times the pause and reconnect allowance,
   plus overlapping local saves and outputs. Charge existing bytes once.
   Apply backpressure at the cap and retain pending files. Defer cutover
   for unbounded writers, missing custody or insufficient room. Bound
   pins and journal storage separately. Stop pre-copy before exhausting them.
5. **Seal only the tail.** Gate offers and writers including maintenance,
   drain to committed extent boundaries and seal sequence F. Workers
   continue and spool. Apply and verify the final delta. Independently
   reconcile both manifest roots, counts and coverage through F, including
   pin and epoch invalidations. Unknown roots, absent proofs, mismatches
   or a threatened deadline abort before committing the switch. Fence
   candidates, prove they never served and reopen the source. Resume
   pre-copy online. No namespace walk or unchanged payload read during
   the pause.
6. **Switch once.** Fence old writers and restart paths. Bind F, manifest
   commitment and storage epoch to one durable activation. If queue
   authority moves too, include its seal and time in the same budget.
   Treat uncertain activation as live. Recover forward or use a current
   sealed export from surviving authority. Reconcile workers, publications
   and claims first. Prove interrupted upload, submission, restore and
   fetch with the source offline and compare rates. Retire verified
   sources only after recovery rehearsal. Delete [old store wiring](../v7/dev/node.go),
   demotion, mirror, upload restoration and dual reads.

## Build order and acceptance

Use temporary roots, injected time and fake inventory on a laptop.
Label simulated domains in `myce dev`. Keep new writers inactive until
migration. Require independent review of the final head under [MY-77](DECISIONS.md).

1. **Storage and control roles.** Run submit through fetch and checkpoint
   resume in all four configurations, including single-copy warnings,
   automatic backfill and learner admission on a live base. Lose each
   host, switch both part-time machines Off, detach the NAS, alias two
   shares and fill the control reserve. Prove all qualified voters can
   compute and store with the part-time machines Off. Repeat large
   builds, burst writes, repairs and Raft catch-up through at least 30
   minutes of steady load on native layouts. Require every control sync
   ≤ 100 ms, no missed check-in and healthy service latency. Reject
   unsafe layouts.
2. **Ledger and placement claims.** Race two grants, repair and extraction
   across restart. Assert 7 MiB pending and reclaim on the second host.
   With 10 GiB spare and 6 GiB promised to a borrower, admit a 4 GiB
   backfill but route 5 GiB to another free host. The borrower starts
   on release. Verify identical unrelated victims and all [five preparation cases](https://github.com/1kuna/mycelium/issues/3032).
3. **Identity and custody.** Exercise enrollment, revocation, key
   recovery and project isolation. Reject changed records and replayed
   receipts. Co-locate ephemeral compute and sealed storage. Verify worker
   deletion, inaccessible replica keys and continued authorized fetch.
4. **Publication.** Crash at flush, receipt, commit and reply. Fetch
   every acknowledged byte after either loss. Race cancellation, final
   save and duplicate result. With a 1 s initial watchdog and 64 MiB
   verified at 20 MiB/s, require each client to finish in one PATCH.
   Freeze verification while pings succeed. Require timeout and resume
   at the committed offset.
5. **Repair and expiry.** Simulate minutes, days, permanent loss,
   corruption and full disks. Under sustained competing writes measure
   verified repair rate and hours per TiB. Require a shrinking backlog
   with spare room and an explicit blocker otherwise. Restart repair,
   expire and re-upload. Delayed cleanup must preserve the new copy.
6. **Locality and controls.** Verify one model origin fetch, zero warm
   payload bytes and aggregate caps. Switch Off mid-upload and verify
   policy changes, CLI, status and embedded skill examples.
7. **Migration.** Rehearse a 1 TiB inventory under load with cold-only
   content and partial uploads. Instrument bytes read during the pause.
   Require only changed extents, a bounded spool and measured outage
   within budget. Inject a journal gap, lost pin, omitted wheel, stale
   tombstone, slow tail and near-full spool. Refuse unsafe activation
   and prove the original authority still serves within the abort budget.
   Crash across the switch and rehearse sealed return after new writes.
   Pass the [queue load gates](design-queue-consensus.md#proof-required-before-deployment)
   including laptop check-in p99 below 50 ms at 10 workers and 500 queued
   jobs, busy check-ins within one second under healthy load and a new
   decision within 75 s of a stalled leader for every surviving pair.

## Open risks

Native APFS and Linux writeback, NAS and Windows flush durability,
service deadlines and real tail rates need hardware qualification.
A failed rehearsal blocks the switch. Losing every key copy loses
the data. A crash during activation can extend recovery past the
planned pause. Keep the spool cap and authority fence through recovery.

## Decision for Zach

May already-awake dedicated machines serve, verify and repair fleet files between jobs at background priority, without waking them or preventing sleep?

I recommend yes. It costs idle I/O but lets the fleet accept inputs
before jobs start. Continuous voter availability under MY-45 remains
a separate [queue decision](design-queue-consensus.md#membership-and-access).
