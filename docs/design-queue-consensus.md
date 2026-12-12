# A queue that survives the loss of one fleet machine

Proposal for [MY-40](DECISIONS.md#my-40) and
[#1176](https://github.com/1kuna/mycelium/issues/1176), 2026-12-12.
It would replace the PostgreSQL turn in the
[approved design](design-queue-beyond-one-host.md) and
[P10](v7/spec.md#p10-my-40-shared-authority-later). This requires revising
[v7 §1, item 7](v7/spec.md#1-hard-constraints) to permit peer voting.
Today one SQLite queue still makes every decision.

## Decision

Run one Raft group inside `myce queue`. Give **every trusted queue member
a complete local SQLite copy**. Three ordinary fleet machines vote. A
decision needs durable log entries on **two of the three**. The elected
leader orders writes. Other members serve reads, route requests and catch
up independently. All can still run jobs. This fits in one binary with
the existing shared storage for payload files.

For example, two voters record an offer to start attempt 7. The leader
dies before the reply arrives. The third voter has only seen attempt 6.
It cannot win the other survivor's vote with its shorter log. The next
leader recovers the offer and can resend 7 to its custodian. A machine
asleep throughout this exchange must catch up before answering a current
read. This is how the fleet knows about a start even when some members
are unreachable. Waiting for every copy would let one sleeping machine
stop the queue.

The [disk incident](https://github.com/1kuna/mycelium/issues/3024) showed
that a live process with a blocked disk can miss check-ins across the fleet.
The approved PostgreSQL design lets a single survivor work while it can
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
Qualify three ordinary machines that can normally stay reachable together
before switching. A one-machine
queue remains useful for development and small installations. It has no
single-loss guarantee.

## Membership and access

- Choose the three on independent local disks using observed uptime, link
  latency and durable write latency **under job load**. Reserve space for
  log growth and snapshot replacement above the fleet disk floor. Separate
  worker lending from queue membership. Going Off, sleeping or losing
  Wi-Fi leaves the voting configuration in place.
- Enroll other trusted machines as Raft **learners**. A learner receives the
  same records without voting or leading. An intermittent Mac can serve
  local history between sleeps. A personal PC can be a client only. Joining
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
  progress timeout, even when the local member is stuck. Forward mutations
  to the leader once with the original request identity and deadline.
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

Capture a versioned batch **before** local commit. Include the base and
next queue sequence, operation identity and request digest, outcome,
leader-assigned time, ordered row images with typed index values, exact
append numbers and exact deleted keys. Preserve integer precision, nulls,
registration order and sequence high-water marks. Capture secondary effects
such as completion delivery rows once. Apply raw rows without rerunning
policy, SQL selection, clocks, ID generation or callbacks. Route direct
writes in health, retention, file sweeps and startup migrations through the
same path. Followers opening a database must never schedule, expire work,
send notifications or run data migrations on their own.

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
   index together in SQLite. Configuration entries persist the resulting
   membership from `ApplyConfChange` with that index. Empty and configuration
   entries advance only the Raft index. Skip applied indexes on recovery. A gap,
   wrong base or invalid format stops service on that member. Publish the
   matching memory state under `q.mu`, then wake readers and advance Raft.
   Readers must see matching SQLite and memory versions or retry.
5. **Reply.** Match the applied operation and digest to the caller. On
   leadership loss, discard unproposed requests and suppress pending directives.
   A timeout can mean the proposal committed. Check the receipt inside
   the writer before retrying and reject a different digest for the same
   ID. Preserve submission keys, cancellation tombstones and conflict
   checks. Give retryable calls such as log batches stable IDs. Retain
   receipts through the retry lifetime and reject retired IDs. Surface
   ambiguous outcomes to callers that supplied no replay identity.
   Dispatch webhooks from committed obligations with stable delivery IDs
   and the existing at-least-once semantics.

For current reads, including absence, waits and refusals, obtain a fresh
quorum-backed `ReadIndex` (`ReadOnlySafe`) and apply through it before
reading. A learner can then serve history locally. The leader serves
volatile placement views. Resume waits by queue sequence, taking a fresh
snapshot if the history was pruned. An isolated member may expose explicitly
stale diagnostics with its applied position. It cannot confirm work or
release resources. Wall clocks never establish authority.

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

Bind replies to cluster, term, machine, session and check-in round. Drop
late replies to superseded requests or older terms. Commit a per-session
high-water mark with custody decisions to fence reordered inventories.
Even when a resend changes no rows, require a fresh read barrier and
rebuild directives against current custody. A cached receipt cannot
authorize a start, stop or release.

The [worker](../v7/worker/attempt.go) holds its exclusive ledger lock,
records the launch before staging and records supervisor custody before
allowing execution. Sync the record and its parent directory on replacement.
On restart adopt a proven tree, deliver a recorded exit or reconcile a
proven pre-start record. Ambiguous execution needs custody resolution.
It cannot authorize a second launch.

Exactly-once start means one committed offer per `AttemptRef` and at
most one launch of its command. `StartedAt` comes from evidence that the
command ran. A crash can leave an authorized attempt that never ran. A
disconnected tree can overlap a later **different** attempt. Only the
current attempt can publish, and external effects must remain repeat-safe.

Rebuild reservations, session ancestry and fences before serving. Collect
fresh samples before placing work. Give workers the existing 75-second
reconnect window from listener readiness and the extra window for widespread
silence. Preserve recorded expiries and the bounded `custody_pending`
window. Live-tree or pending-exit proof can recover an expired attempt
before settlement or a replacement offer. Cancellation closes publication
immediately. Only exact release frees the old reservation. Keep individual
task lease fences inside replicas. Settle observations, usage, losses and
retry counters once with the outcome. Elections and planned stops spend
zero retries. An expired pre-start offer costs no retry. Production still
gets at most two infrastructure requeues. Other jobs fail on the third
counted loss. Retain the existing failure classifications for preparation
receipts and launch refusals.

## Files stay outside Raft

Keep the approved independent NAS backing for shared-mode payloads. Require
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
  but cannot overwrite another writer's prefix.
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
| Leader dies or its disk hangs | The other two elect and serve without waiting for the disk call to return. Run heartbeats through the synchronous Raft loop so blocked persistence stops them. Cover stalls outside that loop with the watchdog below. |
| Leader disk is persistently slow | Measure local sync and end-to-end decision latency under load. Transfer leadership to a caught-up healthy voter before repeated misses. If transfer stalls, use the same watchdog. Suppress campaigning while unhealthy. |
| Partition or split brain | Only a majority can elect and commit. An isolated former leader cannot pass a fresh read barrier. Two majorities intersect and Raft's log freshness rule preserves committed entries. On healing, higher terms fence the old leader and conflicting uncommitted suffixes are replaced. Retry uncertain operations by ID. |
| All voters restart or quorum is lost | Recover original IDs, votes, log, configuration and applied position. Wait for a majority, elect, commit the term barrier and replay before serving. Never bootstrap from the reachable subset or promote a learner by itself. Permanent majority loss requires fenced disaster recovery and may lose state beyond the surviving backup. |

**A live network thread can hide a frozen writer.** An independent watchdog
times local preparation, persistence and apply with outstanding work.
Exclude idle periods, peer waits and file transfers. If a local operation
exceeds the measured budget, close admission and peer traffic and discard
queued sends without acquiring `q.mu` or touching disk. Leave the worker
running. Restart only the queue role from durable state after storage has
recovered. Raft still requires a quorum throughout. Expose voter health,
role, term, commit and apply lag, local sync latency and handover cause
so an operator can distinguish an election from a stalled disk.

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
   support and fencing first. Check previous-release interoperability.
   Require every participant to understand the format before activation
   and gate future format changes on committed member capabilities.
   Preserve a verified, independent
   [recovery generation](operations.md#preserve-one-complete-generation),
   including catalogs and relative lock files, trust, policy, approvals,
   pins, private roots, cold files, upload state and worker spools. Rehearse
   with disposable data.
2. **Pre-copy.** Pin the complete journal and referenced generations. Take
   a SQLite online backup at sequence B. Mark three new roots as cluster
   members so a restart cannot open them as standalone writers. Seed them
   from the same verified image and membership manifest. While SQLite alone
   serves, stream complete changes after B and copy and verify payloads.
   Disable shadow scheduling, deliveries, expiry and file cleanup. Verify
   logical row digests, append counters, keys, attempts and file manifests
   at matching sequences. A gap requires a new seed. Until the final
   sequence is verified, source loss still requires single-queue recovery.
3. **Seal once.** Pause new requests, offer delivery, timers, retention,
   uploads and all other writers. Drain in-flight transactions and record
   final sequence F. Workers keep running and spool reports. Stop and
   disable the old service, prove its listeners and restart paths fenced
   and persist a retired-authority marker checked at startup. Quarantine
   the source root against automatic or manual reuse. Reconcile
   final changes, removals, accepted upload prefixes and checkpoint floors.
   Require integrity checks and exact matches through F on all three
   seeds. Verify every required file from another member. Any mismatch
   keeps admission closed.
4. **Activate.** Bootstrap one cluster from the sealed F snapshot, using
   one cluster ID and identical initial voter configuration. Commit an
   activation record naming F and the manifest digest. Start queue writes
   at F + 1. Admit check-ins first. Reconcile outstanding offers, running
   trees, pending publications, releases and retry budgets. Hold unknown
   reservations under the existing loss rules while other machines resume
   placement. Verify alternate endpoints with the original host offline.
   Lift only holds made for this switch.
5. **Recover forward.** Before activation, the source can resume only after
   positively fencing all seeds and proving they never served. Treat an
   uncertain activation as live. After activation, repair from the quorum.
   For a rehearsed return to one writer, quiesce again, commit a terminal
   seal, fence every shared writer and export the latest applied state
   and matching files into the current release. Verify that generation
   before serving. The pre-switch backup cannot contain later decisions.

## Proof required before deployment

Extend the [scenario harness](../v7/scenario/harness_test.go) with three
voters, two learners, independent temporary roots, fake inventory, injected
queue clocks, controllable Raft ticks and a transport that can drop,
delay, reorder and partition messages. Run a second pass as separate
`myce` processes on loopback with pinned TLS, real SQLite, ordinary CPU
commands, a temporary shared directory and actual CLI and Python clients.
Use process exits and storage barriers at named boundaries. Both passes
must run on a laptop without Docker, a GPU or a NAS.

- Replay real store operations into clean databases. Cover typed columns,
  legacy rows, append IDs, bounded deletes, event pruning and delivery
  receipts. Compare full logical content and indexed query results.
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
  the old leader, then isolate all three. Require zero authoritative
  answers or new offers on the minority. Replay delayed replies, swap a
  voter across a crash in joint consensus, then restart the entire group.
  Interrupt snapshot install and rejoin past compaction. Compare canonical
  state digests at equal applied indexes and check recorded operation
  histories against a serial queue respecting real-time completion order.
- Block file verification and snapshot transfers. Prove unrelated check-ins
  and cancellation progress. Exercise different mount roots, lost PATCH
  replies, interrupted uploads, delayed unlink after re-upload and final
  checkpoint replay. Rehearse each cutover interruption and the sealed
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
