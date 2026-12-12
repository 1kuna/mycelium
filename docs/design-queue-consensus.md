# A queue that survives the loss of one fleet machine

Implementation contract for [MY-40](DECISIONS.md#my-40) and
[#1176](https://github.com/1kuna/mycelium/issues/1176), 2026-12-12.
This is the [v7 P10 design](v7/spec.md#p10-my-40-shared-authority).
Standalone SQLite remains authoritative until the sealed cutover.

## Decision

Run one Raft group inside `myce queue`. Give **every trusted queue member
a complete local SQLite copy**. Three ordinary fleet machines vote. A
decision needs durable log entries on **two of the three**. The elected
leader handles every authoritative read and write. Other members route
requests and catch up independently. All can still run jobs. This fits in
one binary with independent shared storage for payload files.

For example, two voters record an offer to start attempt 7. The leader
dies before the reply arrives. The third voter has only seen attempt 6.
It cannot win the other survivor's vote with its shorter log. The next
leader recovers the offer and can resend 7 to its custodian. A machine
asleep throughout this exchange learns of 7 on rejoin and asks the leader
for current state. Waiting for every copy would let one sleeping machine
stop the queue.

The [disk incident](https://github.com/1kuna/mycelium/issues/3024) showed
that a live process with a blocked disk can miss check-ins across the fleet.
The earlier PostgreSQL design lets a single survivor work while it can
reach the database. All writes still wait for that database's disk. Giving
PostgreSQL synchronous replicas, elections and fencing would require
operating another cluster. Sharding by job would need cross-shard commits
for a single plan that reserves a device, moves another job and charges
usage. At 5–10 machines, keep a single order for those decisions.

**Two voters must be able to communicate and write.** Losing the leader
briefly pauses decisions for an election and client reconnection. With
just one voter available, workers can continue existing commands and
spool reports. New decisions wait. A lone survivor cannot distinguish
a power failure from a partition in which the other two are serving.
Standalone installations have no single-loss guarantee.

## Membership and access

- Choose three ordinary machines with independent local disks. Qualify
  **all three pairs** with the third offline, each survivor leading in
  turn, under concurrent job and storage load. Measure sustained joint
  uptime, link loss, durable writes, elections and reconnects. Include
  common power and network dependencies in the private placement record.
  Machines on Wi-Fi or with disk contention start as learners until they
  pass. Reserve log and snapshot space above the fleet disk floor.
- **MY-45 deployment assumption.** Keep the existing placement of always-on
  project services and on-demand jobs under [MY-45](DECISIONS.md#my-45).
  Turning a worker Off leaves its voting configuration in place. To survive
  one loss, all three queue services normally need to run together, even
  between jobs. Confirm that the owner accepts these background services
  as fleet infrastructure on the two additional machines, including any
  change to sleep policy. Keep standalone authority until the policy and
  measured availability both support the trio.
- Enroll other trusted machines as Raft **learners**. A learner receives the
  same records without voting or leading. An intermittent Mac can catch
  up between sleeps. A personal PC can be a client only. Joining
  as a worker alone grants no access to replica files or peer credentials.
  Protect copies, snapshots and peer keys like the source database, which
  contains private receiver URLs. Authenticate peers with mutual TLS bound
  to a cluster ID and unique, persistent member IDs. Never reuse retired IDs.
- Replace a departing voter by catching up a learner, verifying its state
  and disk, then using Raft `ConfChangeV2` to swap them. Transfer leadership
  first for planned departures. Make one change at a time. During the
  swap, joint consensus requires majorities of both old and new groups.
  The surviving majority can replace a dead voter. A timeout alone never
  edits the voter list. Report degraded redundancy until the third is ready.
- Give workers, CLI, Python clients and services several authenticated
  endpoints before cutover. Learn member addresses and certificate pins
  through the existing pinned connection. Cache them across restarts.
  Discovery supplies hints only. Try another endpoint on a bounded dial or
  progress timeout, even when the local member is stuck. Forward current
  reads and mutations once with the original request identity and deadline.
  Account for direct URL overrides and joining files as well as defaults.

## One transaction from plan to reply

Use [etcd Raft's Go library](https://github.com/etcd-io/raft/tree/v3.6.0)
(`go.etcd.io/raft/v3`, the 3.6 line fits this module's Go version). It owns
elections, log matching, quorum commit, read barriers and membership.
Use `RawNode` with synchronous `Ready` handling. Enable `PreVote`,
`CheckQuorum`, `StepDownOnRemoval` and `DisableProposalForwarding`.
Members forward API requests. Only the leader can turn them into row
changes. Mycelium supplies transport, local storage and application of
committed rows.

### Make v7 writes replayable

[`DB.Write`](../v7/store/store.go) commits locally before notifying
subscribers. Streaming that notification leaves a crash window. Also,
`Change` omits query columns, `Tx.Exec` can record a predicate with an
unordered `LIMIT`, and `Prune` can remove part of a sequence. Replaying
today's `changes` alone cannot reconstruct the database.

Capture a versioned batch **before** local commit. Every batch has a base
and next queue sequence, operation identity, request digest, outcome and
assigned time. A new receipt alone consumes a sequence, including a round
that resends an offer. Reading an existing receipt consumes none.

Use the same representation for migration, replication and snapshots.

- Record the ordered effects of each statement. Include table, key,
  complete row image and every indexed column, or the exact keys removed.
  Encode SQLite storage classes explicitly. Preserve NULL, signed 64-bit
  INTEGER, the bits of REAL, and the lengths and bytes of TEXT and BLOB.
  Keep embedded zeroes, empty values and JSON bytes intact.
- Preserve explicit append IDs and each table's `sqlite_sequence` value
  even after pruning the last row. Preserve source `rowid` where order
  depends on it, including [legacy extensions](../v7/store/records.go)
  and [submission delivery ties](../v7/store/webhooks.go). Include
  schema version, `meta`, settings, migration markers, event cursors,
  session fences and receipt retirement watermarks.
- Include [completion rows](../v7/store/completions.go), submission
  deliveries, retry state and receiver changes in the same batch as their
  cause. Capture writes from health, retention, sweeps and migrations too.
  Apply exact effects once. Followers never rerun selection predicates,
  policy, ID generation, callbacks, migrations or outbound delivery.
- For [worker logs](../v7/worker/logs.go), commit a byte cursor per attempt
  and stream with each append. Send the starting offset and original
  bytes losslessly. Validate the byte count before text conversion.
  Check custody and append only at the committed cursor. On overlap, gap
  or lost reply, return the cursor and rebuild the next chunk from that
  byte in the same append-only spool.
  Rebinding preserves the cursor. Preserve the existing exclusion of
  private installer output. Extra output between retries cannot duplicate
  a prefix or change a previously accepted batch.

### Commit path

1. **Prepare.** One leader writer serializes plans, control requests, ticks
   and changes to placement inputs. First commit and apply Raft's empty
   entry in the new term, including every entry preceding it. Keep
   [the planner](../v7/core/plan.go) and the
   [copy-on-write transaction](../v7/core/queue.go). Snapshot under
   `q.mu`, do file checks, bulk reads and learning outside both the mutex
   and writer, then enter the writer and recheck revisions, custody,
   file generation and plan inputs. Discard stale work. Buffer all memory
   changes privately. A rollback-only SQLite transaction can run existing
   read-your-writes logic and capture the batch. Close it before proposing.
2. **Order.** Submit one batch for the prepared term and base sequence.
   Reject a term change at proposal. Keep one decision in flight until its
   fate is known or leadership ends. Release `q.mu` before persistence,
   network or quorum waits. The Raft loop and apply path must never need
   the writer's lock. Record check-in arrivals independently as today.
   Before deciding loss, consult those arrivals under the existing contact
   lock. Give control requests priority over log ingestion and maintenance.
3. **Persist.** On each member, use local SQLite WAL with full durable sync
   for the Raft log and hard state (term, vote, commit index). For each
   [Ready](https://github.com/etcd-io/raft/blob/v3.6.0/README.md#usage),
   atomically replace any conflicting suffix and persist entries, hard
   state and snapshot installation before sending dependent messages.
   Only Raft decides which entries committed. A received append, local
   write or successful `Propose` alone authorizes nothing.
4. **Apply.** Apply committed entries in index order. Commit each batch's
   rows, operation receipt, queue sequence, event records and applied Raft
   index together in SQLite. For a membership entry, persist the complete
   `ConfState` from `ApplyConfChange` and applied index atomically. Empty
   and membership entries advance only the Raft index. On restart load
   the applied configuration and index from the same generation, including
   both voter sets during a swap. Replay only the committed suffix. A gap,
   wrong base or invalid format stops service on that member. Publish the
   matching memory state under `q.mu`, then wake readers and advance Raft.
   Readers must see matching SQLite and memory versions or retry.
5. **Reply.** Match the applied operation and digest to the caller. On
   leadership loss, drop unproposed work and suppress pending directives.
   A timeout can mean the proposal committed. Check the receipt inside
   the writer before retrying and reject a different digest for the same
   ID. Preserve submission keys, cancellation tombstones and conflict
   checks. Give retryable calls stable IDs or stream offsets. Retain
   receipts through the retry lifetime and reject retired IDs. Surface
   ambiguous outcomes to callers that supplied no replay identity.
   Dispatch webhooks from committed obligations with stable delivery IDs
   and the existing at-least-once semantics.

### Current reads

Only the leader admits authoritative requests, including history, waits,
negative lookups, duplicate receipts and refusals. For a read, obtain a
fresh quorum-backed `ReadIndex` (`ReadOnlySafe`). Give each call, including
each retry, a unique context made from cluster and member IDs, a durable
boot incarnation and a per-boot counter. Match the exact context and term,
then apply through the returned index locally. Use a SQLite snapshot whose
queue sequence matches the published memory image. Retry on mismatch.
Drop timed-out responses. Resume waits by queue sequence,
taking a fresh snapshot if history was pruned. Followers and learners
serve only explicitly stale local diagnostics with their applied position.
They forward current requests or return retryable unavailability.

### Completing a read after step-down

The quorum confirms leadership after the read begins. The returned index
covers every write committed before the call, and those entries stay
committed across elections. A matching snapshot taken after local apply
therefore gives a linearizable answer even if leadership changes before
the reply. The read can finish without checking the term again. Every
new call needs its own quorum confirmation.

## What a start commits

Keep [v7 custody](v7/custody-model.md) and the two existing decisions.

1. The plan reserves room and commits an unsent grant on one machine and
   session. Allocate `max(Attempt, LastGranted) + 1`. Withdrawal of an
   unsent grant cannot reuse its number.
2. [Check-in admission](../v7/core/worker.go) rechecks room, session and
   ledger. In one batch it clears `Unsent`, binds the ledger and settles
   any displaced expired offer, including usage and retry charges. Only
   after majority commit and local apply may the reply carry `start`.
   A resend carries the same `AttemptRef` to the same custodian or its
   reconciled successor on that machine. A peer needs a new attempt.

### Fence every check-in round

Each session sends one inventory at a time with an increasing round.
Retries reuse the exact inventory. A delivery flag outside its digest
marks retries so a leader seeing the round for the first time treats
capacity as stale. Only a fresh round can authorize starts.
Bind replies to cluster, term, machine,
ledger, session and round. Accept a reply only once for the outstanding
round. Finish journaling its starts before taking the next inventory.
Ignore superseded replies and terms older than the latest observed.

The writer checks the bound session and last committed round before
interpreting an omission, updating contact or releasing anything.

| Incoming round | Decision |
| --- | --- |
| Older | Reject as stale. |
| Equal | Reject a different digest. For identical bytes return the stored reconciliation receipt only. Never reconcile twice or replay action directives. The worker takes a fresh inventory for its next round. |
| Newer | Reconcile once. Commit the round, digest, receipt and all resulting custody changes together before replying. **Every start-bearing reply, including a resend of an unchanged offer, requires this commit and local apply.** |

Track first arrival for a prospective new round independently of the
writer so a stall cannot spend the worker's custody window. Validate that
arrival against the session and round fence before using it. Duplicates
cannot extend contact. A successor proves ledger continuity. Commit the
new binding, its first round and retirement of the predecessor together.
Retain retired session fences across restart, expiry and leave. A delayed
predecessor inventory cannot rebind, prove omission or refresh custody.
Durably record the intended successor before sending the rebind so even
a crash after a lost reply leaves enough evidence to reconcile the handoff.

The [worker](../v7/worker/attempt.go) holds its exclusive ledger lock,
records the launch before staging and records supervisor custody before
allowing execution. Replace the current [journal write](../v7/worker/custody.go)
with a synced temporary file, atomic rename and parent directory sync,
or the platform's durable equivalent.
Apply this to session handoff and ledger identity too. Fail closed on
write or sync error. Persist cleanup before reporting release by omission.
On restart adopt a proven tree, deliver a recorded exit or reconcile a
proven pre-start record. Ambiguous execution needs custody resolution.
It cannot authorize a second launch.

Exactly-once start means one committed offer per `AttemptRef` and at
most one launch of its command. `StartedAt` comes from evidence that the
command ran. A crash can leave an authorized attempt that never ran. A
disconnected tree can overlap a later **different** attempt. Only the
current attempt can publish, and external effects must remain repeat-safe.

On every election, apply the term barrier and rebuild reservations,
session ancestry and fences. Start the 75-second reconnect window only
when the new leader can actually reconcile worker check-ins. Count
widespread silence for the existing extra window from that point. Collect
fresh samples before placement. Preserve recorded expiries and the
bounded `custody_pending` window. Live-tree or pending-exit proof can
recover an expired attempt before settlement or a replacement offer.
Cancellation closes publication immediately. Only exact release frees
the old reservation. Keep individual task lease fences inside replicas.
Settle observations, usage, losses and
retry counters once with the outcome. Elections and planned stops spend
zero retries. An expired pre-start offer costs no retry. Production still
gets at most two infrastructure requeues. Other jobs fail on the third
counted loss. Retain the existing failure classifications for preparation
receipts and launch refusals.

## Files stay outside Raft

Use independent NAS backing for shared-mode payloads. Require
at least two ordinary members able to serve that storage so a voter, mount
or gateway loss cannot strand files. Route file traffic directly to healthy
file endpoints with separate capacity and timeouts. Keep share scans out
of admission by tracking reservations against measured available space.
Other members and workers need no mount. The
[current cold tier](operations.md#configure-a-v7-queue-cold-tier)
can leave the only hot copy beside one database. That is insufficient for
an acknowledged shared upload.

- Write immutable, uniquely named data outside the writer and `q.mu`.
  Flush each uploaded chunk on shared storage. Commit its reference and
  new offset only if the session generation and previous offset still match.
  Acknowledge after commit. A retry reads the committed offset.
  Use relative names across mounts. An old writer can leave orphan bytes
  but cannot overwrite another writer's prefix. Preserve project scope
  for [private wheels](../v7/files/project_wheels.go). A wheel upload
  needs durable bytes and a committed project, digest and size binding
  before acknowledgement. All authoritative metadata goes through the leader.
- Verify durable size and SHA-256 before publishing a complete blob.
  Commit only references, locations, generations and receipts. Recheck
  the exact attempt, session, checkpoint generation and file fence after
  verification. Keep pending bytes through acceptance and replay. Commit
  condemnation of an unheld generation before unlinking that exact name.
  Reuse of a digest gets a fresh generation so delayed cleanup is harmless.
  Preserve [retention and resume holds](files.md#how-long-files-stay).
- A storage outage delays transfers and acceptance that require those
  bytes. Unrelated decisions and verified cached work can continue.
  Permanent loss of the payload store needs its own backup. Verify physical
  failure domains privately before cutover as required by
  [#347](https://github.com/1kuna/mycelium/issues/347).

## Failure and recovery

| Event | Required behavior |
| --- | --- |
| Follower disk hangs or a learner sleeps | Bound each peer's send queue, in-flight bytes and snapshot bandwidth independently. The leader and healthy voter keep committing. A slow reader cannot pin the log. |
| Leader dies or its disk hangs | The other two elect and serve without waiting for the disk call to return. Run heartbeats through the synchronous Raft loop so blocked persistence stops them. |
| Leader disk is persistently slow | Transfer leadership to a caught-up healthy voter before repeated misses. If transfer stalls, the progress deadline still applies. |
| Appends stall while heartbeats succeed | Withdraw the leader at the outstanding commit deadline. The healthy pair elects and commits without the former leader. |
| Partition or split brain | Only a majority can elect and commit. An isolated former leader cannot pass a fresh read barrier. Two majorities intersect and Raft's log freshness rule preserves committed entries. On healing, higher terms fence the old leader and conflicting uncommitted suffixes are replaced. Retry uncertain operations by ID. |
| All voters restart or quorum is lost | Recover original IDs, votes, log, configuration and applied position. Wait for a majority, elect, commit the term barrier and replay before serving. Never bootstrap from the reachable subset or promote a learner by itself. Permanent majority loss requires fenced disaster recovery and may lose state beyond the surviving backup. |

### Bound the time a stalled leader can hold the queue

An independent watchdog uses monotonic time. Time local preparation,
persistence and apply while work is outstanding. Separately, arm a
**commit deadline** from proposal admission until the commit index reaches
that proposal, including the new-term barrier and membership changes.
Include peer waits. [Heartbeats can satisfy quorum checks](https://github.com/etcd-io/raft/blob/v3.6.0/raft.go#L1571-L1599)
even when appends fail. Heartbeats, reads, retries, new requests and
client timeouts never reset the oldest outstanding deadline. Idle time
and out-of-band file transfers cannot trip it.

Set finite budgets from the worst healthy loaded pair before activation.
Require detection plus election, replay and client reconnection to fit
inside 75 seconds in rehearsal. On either breach, stop serving and close
peer traffic, including heartbeats and buffered sends, independently of
`q.mu`, the Raft loop and disk. Leave the worker running. Discard the
old leader loop before rejoining from durable state as a follower.
Suppress campaigns until local storage and replication recover. Only a
new election can restore leadership. If the remaining pair cannot commit,
wait for quorum. Expose role, term, outstanding commit age, apply lag,
local sync latency and handover cause.

### Rejoin

For rejoin, replay retained entries or stream a checksummed snapshot plus
the suffix. Build it off-lock from one SQLite read point with cluster and
format IDs, applied index and term, configuration, queue sequence, receipts,
fences and all retained facts. Compact only behind a durable, verified
snapshot. Keep event pruning on complete queue sequences independent of
Raft compaction. Stage and verify incoming snapshots before atomic install.
Keep the recipient's own identity, term and vote. A torn install recovers
one complete generation. A lost disk requires fresh enrollment under a
new ID. Never resurrect an old vote from a backup.

## Moving the live queue

1. **Prepare under the single writer.** Ship replayable batches, endpoint
   support, durable launch records and round fencing first. Check
   previous-release interoperability. Require capable members and workers
   before activation. Gate future format changes on committed member
   capabilities. Rehearse with disposable data and preserve an independent
   [recovery generation](operations.md#preserve-one-complete-generation).
2. **Pre-copy.** Enable the migration journal before taking the backup.
   Every standalone source transaction writes its complete replay batch
   and sequence in the **same SQLite transaction** as its facts. A crash
   leaves both or neither. Pin that journal and referenced generations. Take
   a SQLite online backup at sequence B. Mark three new roots as cluster
   members so a restart cannot open them as standalone writers. Seed them
   from the same verified image and membership manifest. While SQLite alone
   serves, stream complete changes after B and copy and verify payloads.
   Disable scheduling, deliveries, expiry and file cleanup on the seeds.
   Verify logical row digests, append counters, keys, attempts and file
   manifests at matching sequences. A gap requires a new seed. Until the final
   sequence is verified, source loss still requires single-queue recovery.
3. **Reconcile workers before activation.** Freeze offers and finish or
   invalidate outstanding directive rounds. Each upgraded worker reconciles
   its current launch journal with the source. Match ledger, session, last
   round, grants, trees, exits, pending data and exact releases. Establish
   the stream cursors at a verified boundary after the last legacy log
   batches settle. Every worker with possible launch custody must reconcile
   before activation. A missing worker with unresolved custody blocks the
   switch. Require returning idle workers to upgrade and reconcile first.
   Never restore an older ledger under the same identity. Lost custody
   storage requires a fresh identity and independent proof to release
   old reservations.
4. **Seal once.** Pause requests, timers, delivery, retention, uploads,
   demotion and every other writer. Drain in-flight operations and record
   final sequence F. Workers keep running and spool subsequent reports.
   Stop and disable the old service, verify listener and restart fences,
   and persist a retired-authority marker checked at startup. Reconcile
   additions and removals against the final manifest below. Require
   integrity checks and exact matches through F on all three seeds. Verify
   every required file from another member. Any gap keeps admission closed.
5. **Activate.** Bootstrap one cluster from the sealed F snapshot, using
   one cluster ID and identical initial voter configuration. Commit an
   activation record naming F and the manifest digest. Start queue writes
   at F + 1. Admit check-ins first. Reconcile outstanding offers, running
   trees, pending publications, releases and retry budgets. Hold unknown
   reservations under the existing loss rules while other machines resume
   placement. Verify alternate endpoints with the original host offline.
   Lift only holds made for this switch.
6. **Recover forward.** Before activation, the source can resume only after
   positively fencing all seeds and proving they never served. Treat an
   uncertain activation as live. After activation, repair from the quorum.
   A lossless return to one writer requires a surviving quorum. Quiesce
   again, commit a terminal seal, fence every shared writer and export the
   latest applied state and matching files into the current release. Verify
   that generation before serving. Permanent majority loss can make this
   impossible. An older backup can lose acknowledged decisions.

### Migration disk budget

The source permits at most 4,096 commits of replay lag and 64 MiB of
encoded journal batches by default. Both limits are inclusive. `StartJournalWithLimit`
sets a positive byte limit for a new migration. `StartJournal` resumes
the persisted limit, including after a coordinator handoff. A writer
reopening an older active journal accounts for existing batches before
appending. Stop the migration before changing its limit.

The [copy rehearsal](https://github.com/1kuna/mycelium/pull/3198) measured
54.99–59.43 MiB/s copying and 4.18–4.19 MiB/s of encoded journal growth.
The race run copied 70,246,400 bytes in 3.534 seconds, about 19 MiB/s.
Round that slower rate down to 16 MiB/s and growth up to 4.2 MiB/s.
For three sequential 30 MiB images, doubling the estimated retention gives
`3 × 30 / 16 × 4.2 × 2 = 47.25 MiB`. Rounding up to a power of two gives
64 MiB. At 4.2 MiB/s that covers about 15 seconds of unacknowledged
growth. Slower copies can expire. Qualifying the candidate disks at the
intended image size and write rate remains open before activation.

The writer advances the replay floor and expires cursors behind it in
the source transaction. Retired bytes still count until SQLite can reuse
their pages. If the next batch cannot fit, the source commits without a
journal copy and fences every cursor that would need that batch. Expiry
during backup or publication requires a fresh backup.

The coordinator reclaims retired rows at takeover, before a new copy,
after cursor updates and at shutdown. Each transaction releases the
writer after at most 32 rows or 512 KiB. New batches larger than 128 KiB
use multiple rows. An older indivisible BLOB above the step limit gets
its own transaction. A restart resumes from the durable replay floor.

Admission preserves the MY-58 free-space floor. For an encoded budget B,
allow another `max(16 MiB, B/2)` for SQLite pages and indexes and
`max(16 MiB, 2B)` for the source WAL. At the default that reserves
224 MiB above the floor. Before each copy allow twice the current image
plus its potential growth on the destination, one image for staging and
one for rollback. Each image includes B and the SQLite allowance for
growth. Concurrent copies on the same volume share this accounting.

These are admission estimates. The rehearsal sampled WAL growth from
5,092,352 to 9,562,552 bytes. Long readers can delay checkpoints, and
catch-up competes with new writes. Include both in disk qualification.

### What the seal covers

`shared.Seal` records the standalone source's sequence, logical queue
digest, cluster, initial Raft configuration and private inventory in one
SHA-256 commitment. The caller supplies a canonical inventory stream from
the source and independently enumerates each candidate for
`shared.Provision`. The coordinator checks the candidate's inventory,
membership and verified seed against the recorded commitment and compares
the seed with the current source before spending the pin. A retry can
confirm the same seal for that cluster.

The coordinator checks the log destination under its bootstrap lock,
stages and syncs the log, then rechecks the destination before binding.
An occupied name leaves the pin and member ID available. Preserve the
existing log and retry at an unused destination with the assigned ID.

The source issues a fresh random generation for each member. It permanently
records the cluster and member ID and the unique generation in the same
transaction that retires the pin. A crash after that transaction spends
the identity even if the log never appears. Recover the original member
from verified storage. If it is lost, keep activation closed and plan a
new cluster with a new seal. The source keeps this ledger across
journal shutdown. Never issue identities from a restored or copied source.

Bind F to a digest of the complete private manifest. Enumerate durable
namespaces independently of the file index. Include unreferenced retained
uploads and filesystem-only acknowledgements. Refuse an unclassified root.

- SQLite facts, journal tail, counters, markers, delivery obligations,
  receipts, policy, approvals, worker bindings and reconciliation evidence.
- Hot and cold blobs, [project wheels](../v7/files/project_wheels.go)
  under each project scope, checkpoint generations, markers, mirrors,
  resume floors, shared inputs, models and retained logs. Check digest,
  size, scope, generation and retention state.
- Every upload's acknowledged prefix, offset, expected size, saved hash
  state and expiry time. Rehash exactly the acknowledged bytes. Include
  pending upload restorations, restoration markers, tombstones and
  `.expired` markers on both tiers. Populate shared metadata for these
  namespaces before opening admission. A stale pre-copy cannot resurrect
  a removed object.
- Configuration and custom roots, catalogs with relative lock files,
  joining and enrollment identities, credentials, pins, publisher trust,
  service settings and permissions. Preserve current worker identities,
  journals and spools in place. Bind their reconciliation points to F.

## Proof required before deployment

Extend the [scenario harness](../v7/scenario/harness_test.go) with three
voters, two learners, independent temporary roots, fake inventory, injected
queue clocks, controllable Raft ticks and a transport that can drop,
delay, reorder and partition messages. Run a second pass as separate
`myce` processes on loopback with pinned TLS, real SQLite, ordinary CPU
commands, a temporary shared directory and actual CLI and Python clients.
Use process exits and storage barriers at named boundaries. Both passes
must run on a laptop without Docker, a GPU or a NAS.

- Replay into clean databases. Cover all storage classes, legacy ordering,
  pruning to empty then appending, migration markers, receipt-only rounds
  and delivery side effects. Crash through source journal commit. Compare
  logical content, indexed queries and next IDs. Lose a log acknowledgement,
  append more output and restart the worker. Require the exact byte stream.
- Lose the start reply to round 10. Round 11 resends and launches once.
  Elect a new leader, cancel, then deliver the duplicate empty inventory
  from round 11 and the older round 10. Require the reservation to remain
  held until exact cleanup. Repeat across rebind with delayed predecessor
  messages, a lost rebind reply and a conflicting equal round. Simulate
  power loss by dropping unsynced state around each journal write, sync,
  rename, directory sync and supervisor go-ahead. Verify adoption or safe
  pre-start recovery and zero duplicate executions.
- Race submits, cancel-by-key, plans, lost offers, duplicate check-ins,
  worker re-exec, replacement versus recovery, checkpoint versus cancel,
  task leases and completion. Crash before persistence, after one durable copy,
  after majority replication, after apply and before reply. Count actual
  command entries with an independent recorder. Require one custodian and
  at most one execution per attempt, a preceding committed offer for each,
  recovery of every acknowledged change and exact usage, retry and release
  histories. Advance the clock across each loss and recovery deadline.
  Check a returning custodian on both sides of the replacement offer,
  including a lost reply and a retry budget one loss from exhaustion.
- Freeze each voter in turn in local reads, sync and apply with sockets
  open. Require completed new decisions **before unblocking it**. Partition
  the old leader, then isolate all three. Require the minority to reject
  new authoritative reads and offers. Replay delayed replies, swap a
  voter across a crash in joint consensus, then restart the entire group.
  Interrupt snapshot install and rejoin past compaction. Compare canonical
  state digests at equal applied indexes and check recorded operation
  histories against a serial queue respecting real-time completion order.
  Reuse a delayed read response across retry, election and restart. It
  must never satisfy a fresh barrier.
- Drop the leader's append traffic to both peers while delivering heartbeats
  and their replies. Keep the other pair connected. Require a new leader
  and a committed write within budget before healing. Repeat for the term
  barrier. Delay readiness and verify each new leader gives workers the
  full reconnect window from reconciliation readiness.
- Block file verification and snapshot transfers. Prove unrelated check-ins
  and cancellation progress. Exercise different mount roots, lost PATCH
  replies, interrupted uploads, delayed unlink after re-upload and final
  checkpoint replay. Omit a project wheel, alter a prefix, drop an expiry
  marker and present a stale ledger in separate runs. Each must block
  activation. Rehearse each cutover interruption and the sealed
  return with new writes after activation. Prove submit, wait, cancel,
  checkpoint resume and verified fetch through planned handover and crash
  with the source outside the three voters and offline.
- Retain [P1's load gates](v7/spec.md#p1-queue-core-store-and-cutover-import-writer-1).
  Check-in p99 must stay below 50 ms with 10 machines and 500 queued jobs
  on the laptop. Measure commit, apply and failover tails separately. On an
  isolated mixed-machine rehearsal, sustain concurrent job writes,
  uploads and snapshot catch-up through repeated disk stalls. Set heartbeat,
  election and watchdog budgets from healthy loaded measurements. Require
  recovery inside the custody window with no spurious losses or retries,
  bounded log and memory growth, and healthy steady-state check-ins.
  Record the results on [#1176](https://github.com/1kuna/mycelium/issues/1176)
  before any live switch.
