# A queue that survives the loss of one fleet machine

Implementation contract for [MY-40](DECISIONS.md#my-40) and
[#1176](https://github.com/1kuna/mycelium/issues/1176), 2026-12-12.
This is the [v7 P10 design](v7/spec.md#p10-my-40-shared-authority).
Standalone SQLite remains authoritative until the sealed cutover.
The [bounded decision design](#bound-each-decision-by-its-request) answers
the [size and liveness question](https://github.com/1kuna/mycelium/issues/1176#issuecomment-7658300347).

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
Give `RawNode` one owner. Enable `PreVote`,
`CheckQuorum`, `StepDownOnRemoval` and `DisableProposalForwarding`.
Members forward API requests. Only the leader admits a command. Each
member applies the same versioned transaction to its own committed base.

### Make v7 writes replayable

[`DB.Write`](../v7/store/store.go) commits locally before notifying
subscribers. Streaming that notification leaves a crash window. Also,
`Change` omits query columns, `Tx.Exec` can record a predicate with an
unordered `LIMIT`, and `Prune` can remove part of a sequence. Replaying
today's `changes` alone cannot reconstruct the database.

The **standalone migration journal** records exact effects before local
commit. The **Raft log** records the inputs that reproduce those effects
and a digest of the result. A **snapshot** contains the complete applied
state, including inputs needed by subsequent commands. All three preserve
the same sequence, operation identity, request digest, outcome and assigned
time. A new receipt alone consumes a sequence, including a round that
resends an offer. Reading an existing receipt consumes none.

- Journal the ordered effects of each source statement. Include table, key,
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
  Seeds install exact effects once. Replicas execute only the specified
  deterministic transitions. The leader alone initiates timers, plans,
  external verification and delivery.
- For [worker logs](../v7/worker/logs.go), commit a byte cursor per attempt
  and stream with each append. Send the starting offset and original
  bytes losslessly. Validate the byte count before text conversion.
  Check custody and append only at the committed cursor. On overlap, gap
  or lost reply, return the cursor and rebuild the next chunk from that
  byte in the same append-only spool.
  Rebinding preserves the cursor. Preserve the existing exclusion of
  private installer output. Extra output between retries cannot duplicate
  a prefix or change a previously accepted batch.

### Bound each decision by its request

**Choose (b), deterministic operations.** A submit carries the original
spec once. A subsequent pause carries the selector and pause arguments.
Every voter already has the children, their inputs and the dependency
graph. A voter can traverse them locally in the same transaction. This
also covers a cancellation with arbitrarily many dependents, a submit
with many subscribed receivers and a prune that spans a large sequence.
The byte bound applies to the complete decision across all its chunks.
Local work and durable output can still grow with the affected state.

The [fan-out case](https://github.com/1kuna/mycelium/pull/3206) turned
803 KiB into about 135 MiB of row data. With 256 pieces and a 32 MiB
manifest, two copies per child alone cost 16 GiB. The multiplication
starts in [pieceFiles](../v7/core/submit.go), before
[capture](../v7/store/effects.go), [history](../v7/store/store.go) and
[batch encoding](../v7/store/batch.go). Raising the cap after encoding
leaves all those allocations in place.

| Approach | Decision bytes and working memory | Determinism and cost to adopt |
| --- | --- | --- |
| (a) Normalize the store and ship rows | A manifest of size M shared by N children costs M plus N references. A pause still ships N rows. A cascade can touch unbounded prior state. Staging, reads and history must all use references to bound memory. | Exact rows freeze the leader's clock, IDs, order and planner choices. Keeps #3152 replay and shrinks standalone storage. Requires migrating rows, history, indexes, readers, journal and seed checksums. |
| (b) Replicate the operation | One input plus fixed overhead. Every member needs bounded parsing, planning and application. Share immutable values locally to avoid writing a manifest per child. | Requires reproducible time, IDs, ordering and planner state. Keeps the source schema, seed proof, Raft ordering and custody rules. Replaces the shared batch codec and leader-only transaction callbacks. |
| (c) Ship patches against the committed base | Reusing unchanged fields helps sparse writes. Each independent edit or delete still needs a selector. A whole-cell dictionary misses nearly identical JSON. Both base and dictionary need paging. | Keeps leader choices and standalone rows. Adds byte comparison, version pinning and a patch interpreter to #3152. Expressing a whole traversal as one patch leads back to deterministic operations. |

All three need the [same priority lanes](#keep-elections-ahead-of-bulk-traffic).
Neither compression nor transport priority bounds capture. The
[shared payload proposal](https://github.com/1kuna/mycelium/pull/3202)
also fails the [durability ruling](https://github.com/1kuna/mycelium/issues/1176#issuecomment-7657781444).
Every acknowledging voter must own all bytes needed for recovery.

#### Count bytes before expansion

Let **R** be the sum of the original body and the variable request fields
outside it, each once. Preserve the [64 MiB body](../v7/api/handler.go)
and allow 2 MiB for route arguments, semantic headers and retry identity.
Copy just those fields, excluding transport credentials. Encode method
and field boundaries in a fixed header. Use the original accepted bytes,
including base64 already on the wire. Re-marshalling a Go value can
expand escaping, defaults and derived recipes. Direct callers supply a
length-delimited input under the same limits before any expansion.
Streamed uploads contribute only their metadata request.

For internal events count only new input, such as a delivery outcome
or a confirmed unlink of a specific generation. A sweep computes its
candidates locally from a cutoff and committed holds. A plan, timer or
prune can use zero body bytes. Selected state, generated rows, outcomes
and planner output never count toward R. A new route must fit this
grammar. Splitting an operation into proposals to evade the bound would
break atomicity. Empty term barriers have no body. Apply the same rule
to activation, version and membership records. Count only the requested
change and derive the resulting configuration from the base.

| Encoded component | Maximum |
| --- | --- |
| One descriptor | 1,024 bytes. Reserve 256 for format, opcode, flags, field boundaries and Raft entry framing, 32 eight-byte slots for sequences, term, clocks and fences, and 16 slots of 32 bytes for nonce and digests. Variable IDs are slices of the input or derived from it. |
| Input | R ≤ 66 MiB, stored once in order. |
| Chunk records | At most 128 bytes each for ordinal, length, integrity and framing. Pack four fragments of at most `1 MiB − 4 KiB` of input per full chunk. Only the tail can be short. |

For `n = ceil(R / (4 × (1 MiB − 4 KiB)))` there are at most 17 chunks.
Each encoded chunk fits 4 MiB with the existing 128-byte Raft reserve.
**D ≤ R + 1,024 + n × 128 ≤ R + 3,200 bytes** for the logical log
record, including a zero-body command. Enforce both the formula for the
actual lengths and the absolute ceiling of 66 MiB + 3,200 bytes. An
803 KiB input needs at most 804 KiB + 128 bytes. Pausing it by a 32-byte
selector with no other input takes at most 1,184 bytes, regardless of
piece count. One transmission needs
`ceil(R / (1 MiB − 4 KiB)) ≤ 67` data frames plus a descriptor per peer.
Allow 4 KiB overhead per frame including chunk headers, with 1 MiB per
serialized frame. Retries, SQLite page overhead and snapshots have
separate budgets.

Check lengths with overflow-safe arithmetic before allocation, on ingress,
proposal, receipt and recovery. Reject gaps, surplus data, invalid widths,
noncanonical fragmentation and unsupported versions. Stream checksums of
each chunk and the complete input. Keep the existing semantic operation
digest separately, including method and excluding the check-in delivery
retry flag. Equal digests alone never authorize substituting stored bytes.

#### Make the same transaction reproducible

Run one versioned function of the committed base, input and leader choices.
The leader runs it privately before proposing. Put a digest of the
ordered typed effects in the descriptor. Hash each new immutable value
once and each reference in order, including deletes, counters, receipts,
replay inputs, events and outbox writes. Every member, including
the leader, verifies that digest during apply before committing. A mismatch
rolls back and withdraws the member. Recovery requires verified state and
a compatible executor. A digest detects a bad implementation after ordering,
so prove agreement before allowing a version to propose.

- **External facts.** The leader chooses the UTC instants, one random seed,
  the accepted generation and verification verdict. Derive IDs by purpose
  and stable ordinal from the seed, preserving existing ID formats. Check
  collisions before proposal. Resolve prefixes, registration ties and
  references against the named base. Keep host-specific checks such as
  local path validation in preflight. Verify files outside the writer and
  recheck all generations and custody before ordering. A single success
  flag covers the complete validated set. A refusal returns before
  proposal unless a separate fenced settlement is due. Replay uses committed
  facts and the recorded verdict. It never consults a mount, callback,
  local clock, random source or live worker.
- **Ordering.** Traverse maps in bytewise key order, including receiver
  selection and ledger appends. Preserve declared piece order. Apply the
  shared files first, then each piece's named overrides. Break every SQL
  tie before `LIMIT` using stable keys or preserved row IDs. Allocate append
  numbers explicitly. Pin decoders, defaults, variant compiler, policy and
  numeric rules to the command version. Use ordered reductions, binary64
  rounding at each operation, portable math functions and checked conversions.
- **Planning.** The leader alone decides when to run a pass. Commit each
  check-in's relevant sample, first arrival, retry status, readiness and
  inventory with its round. Keep term-scoped replay state for measured
  gaps, previous plan, build waits and idle spells. Pin policy, observation
  high-water mark and learning time. Derive estimates and the entire plan
  from that base using the same pure planner on every member. This includes
  immediate replica admission, its stops, reservations, sample IDs and
  start waits in one transaction. Persist the chosen grants and sample
  fences on each member. Sending a vector of choices would make
  a timer grow with the queue. Snapshots include this context for suffix
  replay. Tag samples with their applied term. A new term requires fresh
  ones before new placement and preserves earlier grants and their fences.
- **Loss and retry.** First arrivals still protect custody even during
  a stalled write. Treat each machine's loss deadline as an independent
  timer. The leader checks pending arrivals, round, session, reconnect
  grace and fleet-wide silence under the contact lock. Seal the eligible
  machine's stable row ID, binding revision and cutoff in the timer
  command. This moves loss out of [the fleet tick](../v7/core/tick.go).
  Serialize the final contact check with proposal admission. Expire that
  machine's affected grants together. Drain due timers before planning,
  allowing check-ins between them. Apply the same admission check to
  unrelated session takeover. Other clocked work uses the recorded time.
  Keep retired sessions as indexed facts, append only the
  newly retired binding and derive acknowledgements from the round.
  Duplicate receipts replay reconciliation alone.

The version includes all state that can affect a later decision. Pin
configuration at the seal or change it through ordered commands. Negotiate
support before changing versions and retain every decoder needed by
retained logs and snapshots. A member missing required support stays out
of service. Keep the authority completeness gate through the transition.

#### Bound capture and apply on each member

Use a paged projection in the **replica generation**. Assign immutable
values a local logical key such as sequence, field and ordinal. A parent
owns one shared spec and manifest. Each child names that version and its
piece arguments and file overlay. Recipes reference the bundled lock.
History points to immutable versions, including superseded ones. Pin
values reachable from live rows, history, receipts, snapshots and active
readers. Reclaim only after the last reference goes away. Where content
is interned, compare length and actual bytes before reuse, even on a
digest hit. Keep distinct values on collision.

Budget **all simultaneous work** before admitting input. For P configured
peers, bound live working bytes by
`W + S + A + P × (2C + 2F + 2H + T)`. Use the following initial laptop
qualification limits, totaling 313 MiB with two peers. Measure runtime
overhead and peak RSS separately. Any revised limits require repeating
the load and recovery gates.

- W = 128 MiB in four 32 MiB pools for ingress and validation, preparation
  including planning, apply including replayed planning, and response and
  event buffers. S = 128 MiB for SQLite caches, WAL indexes, temporary
  workspace and the resident queue projection. A = 32 MiB for Raft
  metadata, outstanding reads, waiters, transfer handles and worker stacks.
  Reserve apply and election capacity even at full ingress. Charge bytes
  before use and bound counts, including callers waiting for admission.
- Per direction allow one chunk C = 4 MiB, one frame F = 1 MiB and a
  separate H = 256 KiB control queue. T = 2 MiB for TLS and socket
  buffers per peer. Reserve before enrollment, including learners and
  joint membership. Snapshot traffic shares the bulk allowance. Qualify
  actual process and kernel peaks with allocator headroom on each platform.
- Stream into local staging before decoding. Bound scalar, collection and
  nesting work during parsing, including YAML aliases and escaped strings.
  Page large values, indexes, sort runs, graph worklists, planner candidates
  and observations to disk. Iterate over shared values. Replace eager
  [request copies](../v7/core/leader.go), per-child maps, recursive cascades,
  accumulated `txn` edits, multi-row `RETURNING` and whole `changes` reads
  on this path. Split values into pages of at most 64 KiB. Even a single
  string or SQL parameter must fit via paged access. Slow subscribers
  page events by sequence and ordinal. Bound concurrent readers and
  stream launch data and receipt projections.
- Write immutable pages under a private generation in bounded SQLite
  transactions. Read through a versioned root so readers can pin values
  without pinning the WAL for a long scan. One final transaction publishes
  every changed row by switching the root together with the receipt, event
  cursor, queue sequence and applied position. A crash exposes either
  complete root. Discard unreachable pages after recovery. Dry runs can
  use the same private workspace and discard it before proposal.
- Spill before exhausting a pool. During the dry run compute a conservative
  bound on scratch and changed pages using the version's page sizes and
  write counts. Assume no local deduplication. Include the bound as a
  fixed-width field. Each member reserves space for its layout before
  acknowledging. Cover all unapplied entries, local log, staged input,
  WAL, snapshots and pinned readers. Bound WAL growth with checkpoint
  and reader limits. Apply backpressure before proposal on capacity
  failure. A member that cannot durably finish an accepted entry withdraws
  and resumes from its last atomic position.
  Demonstrate maximum valid inputs under the configured budgets before
  activation. A late size check or a Go heap target alone cannot do this.

### Commit path

1. **Prepare.** One leader writer serializes plans, control requests, ticks
   and changes to placement inputs. First commit and apply Raft's empty
   entry in the new term, including every entry preceding it. Adapt
   [the planner](../v7/core/plan.go) and the
   [copy-on-write transaction](../v7/core/queue.go) to paged inputs. Snapshot
   under `q.mu`, do file checks, bulk reads and learning outside both the mutex
   and writer, then enter the writer and recheck revisions, custody,
   file generation and plan inputs. Discard stale work. Run the private
   transaction with read-your-writes semantics off the Raft owner and
   outside `q.mu`. Close it and recheck the term, base and volatile fences
   before proposing. Only the input and fixed descriptor survive preparation.
2. **Order.** Submit one command for the prepared term and base sequence.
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
4. **Apply.** Apply committed entries in index order. Commit each command's
   root for rows, receipts and events together with the queue sequence
   and applied Raft index and term in SQLite. For a membership entry,
   persist the complete `ConfState` from `ApplyConfChange` and applied
   index atomically. Empty and membership entries advance only the Raft
   index. On restart load the applied configuration and index from the
   same generation, including both voter sets during a swap. Replay only
   the committed suffix. A gap, wrong base or invalid format stops service
   on that member. Publish the
   matching memory state under `q.mu`, then wake readers and report apply.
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

### One complete entry per decision

Keep the atomic protocol from [#3206](https://github.com/1kuna/mycelium/pull/3206).
The Raft entry consists of a descriptor and its ordered chunks. Only the
descriptor goes through `RawNode` and `Storage.Entries`. Extend the member's
[local Raft log](../v7/shared/log.go) with immutable chunk segments under
its pinned log root. Carry the segments with the corresponding `MsgApp`
on the authenticated Raft link. The receiver must never step a descriptor
whose body is incomplete. No independent file service participates.

1. Before `Propose` or `Step`, stage, hash, verify and sync the complete
   local segment and its directory. Bind the transfer to cluster, member
   pair, boot and connection incarnations, sending term, previous index
   and term, entry index and term, length and digest. Recheck on completion.
   A new leader can replicate an older entry under its original entry term.
   Ignore stale tails. Abort gaps, corruption and expired partials. A
   fragment credit returns buffer space only.
2. In the FULL-sync log transaction install the exact segment binding with
   the entry, conflicting suffix replacement and hard state. Release
   dependent messages, including successful append responses and local
   acknowledgements, only after durability. The leader counts only Raft
   matches. A quorum has a complete recoverable prefix on independent
   disks, including both majorities during a swap.
3. On restart verify the prefix from the last installed snapshot through
   the log tip before voting or serving. A missing or corrupt referenced
   segment fences the member for repair. Reclaim unreferenced staging
   after crash recovery. Pin segments through pending appends, apply and
   active sends. Retire a conflicting tail after durable replacement, and
   compact a committed prefix only after verified local snapshot coverage.
   Time out slow readers and resume them from a snapshot.

### Keep elections ahead of bulk traffic

The current [transport interface](../v7/shared/node.go) has only test
links and a rehearsal implementation. Build the
[production transport](https://github.com/1kuna/mycelium/issues/1176#issuecomment-7658075231)
with independent, mutually authenticated connections per peer and lane.

- **Control** carries heartbeats and responses, ReadIndex contexts, votes,
  pre-votes, leadership transfer and append acknowledgements. Give both
  directions dedicated readers, writers, queues, CPU and bandwidth.
  Service due ticks and control before bulk on ingress, on the owner and
  on egress. Reserve space for elections and heartbeats. Coalesce only
  redundant context-free heartbeats of the same term. Preserve distinct
  read barriers. Cap control frames at 4 KiB and validate message type,
  sender and length before admitting them to the reserved queue.
- **Bulk** carries ordered appends with their bodies, full-size recovery
  probes and snapshot blocks. Give appends precedence over snapshot
  catch-up. Keep one active transfer per peer and direction. Queue a
  pinned cursor and stream on receiver credits. Keep same-term append
  probes behind their pending body. A higher term cancels stale traffic
  immediately. Recheck control between fragments. Throttle bulk below
  qualified link capacity, including socket and network backlog.
  A separate socket alone cannot reserve bandwidth on a saturated link.
- Replace fire-and-forget `Send` with bounded nonblocking admission and
  explicit failure. A full lane pauses its producer or reports the peer
  unreachable for Raft retry. Never block the owner or silently drop a
  middle frame. Bound dial, progress, whole transfer and reconnect times.
  Disconnect both lanes and invalidate queued work on withdrawal.
  Isolate per-peer disk work too. Timing out a learner's transfer releases
  its pins without withdrawing a healthy leader.

Move preparation, bulk I/O and apply off the [driver](../v7/shared/driver.go)
owner. Use the [3.6 asynchronous storage protocol](https://github.com/etcd-io/raft/blob/v3.6.0/raft.go#L147-L188)
in place of synchronous `Ready/Advance`. Deliver `MsgStorageAppend` and
`MsgStorageApply` reliably in order to their respective local workers.
Honor the supplied response dependencies. Gate apply on local durable
commit, return its response after durable apply and publication, and keep
all Raft calls on the owner. Reject local storage messages from peers.
While a command is pending, ticks and control still run. Require the
matching publication before admitting a dependent request or read.
Bound outstanding descriptor bytes and counts, including unstable entries
and apply lag. Use one entry per append and account for body bytes outside
Raft's descriptor quotas. Serve synchronous `Storage` calls from a bounded
in-memory index of terms, descriptors and snapshot handles. Rebuild it
before joining. Snapshot and compact before it fills. Reserve space for
term and membership entries. Pause proposals and catch-up at the
high-water mark. Even a metadata query on today's single SQLite
connection could otherwise block heartbeats behind a sync.
The independent [watchdog](#bound-the-time-a-stalled-leader-can-hold-the-queue)
still times the oldest unfinished work across worker handoffs.

On a healthy pair require the heartbeat interval plus worst scheduling
delay and control round trip to stay below half the minimum election
timeout during a maximum append and snapshot. Measure the longest gap
at the receiving owner too. A stalled bulk path can still force withdrawal
on commit timeout. The [driver's eight-to-one preference](../v7/shared/driver.go)
governs waiting client classes only. An admitted write still serializes
later writes. Measure that delay separately from heartbeat latency.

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

Require durable payload storage that survives loss of any one location.
For every acknowledged prefix, wheel, checkpoint and blob, verify two
independent durable copies or equivalent single-location fault tolerance
before committing acceptance. Two gateways to one copy share its fate.
Require at least two ordinary members able to serve surviving storage
so a voter, mount or gateway loss cannot strand files. Route file traffic
directly to healthy endpoints with separate capacity and timeouts. Keep
share scans out of admission by tracking reservations against measured space.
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
  Restore redundancy before accepting further writes that would lack it.
  During moves and tier changes verify the replacement and commit its
  location before retiring any copy needed for redundancy.
  Loss of all payload copies still requires a separate backup.
  Verify physical failure domains privately before cutover as required by
  [#347](https://github.com/1kuna/mycelium/issues/347).

## Failure and recovery

| Event | Required behavior |
| --- | --- |
| Follower disk hangs or a learner sleeps | Bound each peer's send queue, in-flight bytes and snapshot bandwidth independently. The leader and healthy voter keep committing. A slow reader cannot pin the log. |
| Leader dies or its disk hangs | The watchdog cuts off heartbeats on a local stall. The other two elect and serve without waiting for the disk call to return. |
| Leader disk is persistently slow | Transfer leadership to a caught-up healthy voter before repeated misses. If transfer stalls, the progress deadline still applies. |
| Appends stall while heartbeats succeed | Withdraw the leader at the outstanding commit deadline. The healthy pair elects and commits without the former leader. |
| Partition or split brain | Only a majority can elect and commit. An isolated former leader cannot pass a fresh read barrier. Two majorities intersect and Raft's log freshness rule preserves committed entries. On healing, higher terms fence the old leader and conflicting uncommitted suffixes are replaced. Retry uncertain operations by ID. |
| All voters restart or quorum is lost | Recover original IDs, votes, log, configuration and applied position. Wait for a majority, elect, commit the term barrier and replay before serving. Never bootstrap from the reachable subset or promote a learner by itself. Permanent majority loss requires fenced disaster recovery and may lose state beyond the surviving backup. |

### Bound the time a stalled leader can hold the queue

An independent watchdog uses monotonic time. Time local preparation,
persistence, apply and publication while work is outstanding. Include
queueing and storage worker stalls. Separately, arm a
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

Keep the standalone fact schema and existing data readable throughout. Retain
the [source journal](../v7/store/journal.go), replay-only seeds, ownership
checks and [binding proof](../v7/store/replica.go) from #3152–#3205.
The source can contain legacy bytes that a new executor would never
generate. Copy those facts exactly. Never infer past commands from them.

For pre-copy, stream large exact batches into migration-only tables in
the source transaction, including changes and counters. Start at staging
and feed the journal one effect at a time, before the current `Effects`
and `changes` slices would grow. Support existing format-1 journal
records through pin retirement. Use incremental SQLite reads for large
legacy cells and page the touched-key index during verification.
Bound retained bytes alongside the 4,096-commit limit. If a transaction
would exhaust retention, expire affected pins and advance the floor
atomically with the source write. A seed
that missed even one sequence must start again. Budget WAL, temporary
pages and all staged generations separately.

Build the paged representation in private staging alongside each seed.
Track the same base and tail. At the seal verify the original seed against
the source first, then stream the projection back into logical source
order and compare every value, key, row ID, counter and history entry.
Preserve legacy encodings verbatim where reconstruction changes bytes.
Bind both the source digest and projection version and digest into the
manifest. Recheck both opened roots before retiring a pin. Publish only
a complete bound generation. An interrupted conversion can discard its
own staging and retry from a verified seed. On sealed return, materialize
and check a current standalone generation by the same inverse projection.

1. **Prepare under the single writer.** Ship replayable commands, endpoint
   support, durable launch records and round fencing first. Check
   previous-release interoperability. Require capable members and workers
   before activation. Gate future format changes on committed member
   capabilities. Rehearse with disposable data and preserve an independent
   [recovery generation](operations.md#preserve-one-complete-generation).
2. **Pre-copy.** Enable the migration journal before taking the backup.
   Write the complete replay batch and sequence or the explicit expiry
   of all affected pins in the **same SQLite transaction** as the source
   facts. Pin that journal and referenced generations. Take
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
   every required file from another member with each storage location
   unavailable in turn. Any gap keeps admission closed.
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

### What the seal covers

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

## Implementation order and acceptance

Keep replication disabled through these slices. Extend the existing
[activation checklist](https://github.com/1kuna/mycelium/issues/1176#issuecomment-7657137504)
with results for the replacement paths. Earlier tests remain regression
fixtures. The bounds above are design requirements awaiting measurement.

1. **Input format and limits.** Cover every mutation in `queueAuthority`,
   startup, maintenance, membership and the file callbacks with a typed
   input or bounded protocol record. Fail a coverage test on an unknown
   route. Check exact and one-over lengths, integer overflow, forged
   counts, zero bodies, escaped JSON, 1 MiB locks reused across four
   targets and a valid registration padded to 64 MiB through the HTTP
   handler. Exercise the full 66 MiB envelope with route fields.
2. **Paged facts and history.** Prove the working limits with concurrent
   readers, slow subscribers and values larger than a pool. Force a digest
   collision with unequal content. Interrupt staging, root switch and
   reclamation. Verify old snapshots and atomic recovery.
3. **Migration bridge.** Round-trip legacy and new seeds, mixed journal
   encodings, embedded zeroes, row-order ties, empty append tables,
   receipts and history. Exceed byte retention in one transaction.
   Interrupt capture, pin expiry, conversion, binding and export. Require
   equal logical digests, indexed queries and next IDs after restart.
4. **Deterministic executor.** Inject the executor from core into shared
   so the store owns the transaction and applied cursor. Replace shared
   `DB.Prepare` batch capture and `ApplyEntry` batch decode. Start with
   settings, registration, policy and delivery. Vary clocks, random sources,
   map order, SQL query plans, OS and CPU. Compare ordered effects and
   receipts across processes and versions. Corrupt a verdict or effect,
   withhold a decoder and assert rollback or refusal before publication.
5. **Jobs and cascades.** Convert submission, pause, resume, cancellation
   and dependent resolution. Submit 256 pieces with 4,096 shared files,
   then repeat with a 32 MiB shared manifest and unique overlays. Pause
   and cancel by short ID, grow the dependency graph and receiver set,
   and compare the complete result with standalone semantics. Assert D
   for each operation and peak pool use through apply, reload and events.
6. **Worker custody.** Port #3187 and completion from #3195. Retain #3192
   and #3196 handoff and admission tests. Race first contact against loss,
   retry after many session rotations and verify charges, releases,
   log offsets and checkpoint fences across restart.
7. **Planning.** Replay #3195 plans across snapshots and term changes.
   Vary active jobs, devices, capacity spells and observations for the
   same empty trigger. Require identical grants, stops, waits and sample
   fences per base, including atomic admission of a replica set.
8. **Remaining writers.** Convert machine controls, outbox results, sweeps,
   file generations, prune, retirement and startup. Hold input size fixed
   while increasing prior state. Check the formula on every route and
   reject a missing one. Retain #3174 and #3200 read barriers.
9. **Durable chunks.** Extend #3155–#3159. Crash before and after segment sync,
   append response, quorum, apply and publication. Lose each voter in
   turn, remove shared storage, replace an uncommitted suffix, inject
   stale chunks and restart through compaction. Implement snapshot
   creation and install here. Interrupt each during a membership swap.
   Require recovery from local logs and snapshots, one receipt and zero
   partial visibility.
10. **Asynchronous driver.** Repeat #3162–#3168 ordering and publication
    tests with delayed disk completions, cancelled callers and step-down.
    Block prepare, sync and apply separately. Demand progress on the
    other pair and zero premature replies or acknowledgements.
11. **Production peer lanes.** Saturate a TLS bulk link between separate
    machines with maximum commands and snapshot recovery. Block a reader
    and exhaust credits.
    Deliver votes and ReadIndex traffic during the stall. Measure control
    delay and assert stable terms on healthy links, bounded queues,
    reconnect and full delivery. Drop appends while heartbeats pass and
    require withdrawal on the original deadline.
12. **Qualification.** Repeat #3198 with the production transport and the
    crash matrix below. Compare canonical histories after every failure.
    Lose each payload location independently and fetch all acknowledged
    bytes. Measure peak memory, spill, disk and latency on all pairs.
    Rehearse migration and a current sealed return after new writes.
    Record evidence and obtain the separate operational go before cutover.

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
