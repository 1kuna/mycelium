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

Measure internal events **at their origin**, before any helper reads the
queue or builds an argument. Give each producer a typed command. R counts
only new external bytes. Use fixed slots for a cutoff, an existing row's
ordinal and generation, or a success bit. Plans, sweeps and prunes derive
their targets from the base. Empty term barriers have no body. Activation,
version and membership commands carry only the requested change. Never
charge selected state, generated rows, receipts or planner output to R,
or split an atomic operation across proposals.

For example, [health delivery](../v7/api/deliver.go) currently passes the
entire health map through `SetSetting`. Instead a timer reconciles alerts
from the committed view and records pending deliveries with stable IDs.
Only the leader runs the hook. One `HealthResult` carries the delivery
ordinal, revision, phase, attempt and success bit in the descriptor
(R = 0). Apply once against that obligation, deriving removal, retry count
and next due time locally. Ignore stale results, including a close that
crossed a reopen. Import existing pending records and preserve delivery
IDs. Reserve generic setting writes for values supplied by the original
caller. Check this rule at producers as well as at the authority methods.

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
ordered typed effects and the resulting logical root in the descriptor.
Compute the root incrementally over canonical pages. Hash each new
immutable value once and each reference in order, including deletes,
counters, receipts, replay inputs, events and outbox writes.
Require a voting majority to
independently compute and durably stage matching results **before
proposal**. Every member verifies its result before publication. This
costs a preparation round and local disk space. It leaves a verified
result on a survivor even if the proposer dies before publishing.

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
- **Term readiness.** After the empty term barrier applies, restore the
  fences, confirm leadership and make reconciliation available. Sample
  `openedAt` once at that instant. Put it and the originating term in
  every command descriptor for that term. The first such command installs
  the pair atomically with its effects. Later commands in the term must
  agree. Snapshot it. A term with only a barrier needs no timestamp.
  Use that pair and the command clock for [silence](../v7/core/plan.go),
  [leave](../v7/core/control.go), loss and rebind. Never substitute
  follower startup, election or replay time. Replaying an earlier term
  finishes before the successor takes its own readiness sample.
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
  timer. The leader checks transport contact, round, session, reconnect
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

Pin configuration at the seal or change it through ordered commands.
Negotiate support before changing versions. Ship the exact historical
executors, including planners, numeric rules and decoders, until no log,
prepared generation, snapshot or supported recovery path needs them.
Refuse an incompatible upgrade or enrollment. Keep the authority
completeness gate through the transition.

Version retry identity separately. Save the canonicalizer version with
each receipt and round fence, including snapshots and sealed exports.
Look up the stable operation or machine, session and round under the
writer **before** choosing a schema. On a hit, decode the original wire
bytes with the saved version's field set, defaults and encoding rules.
For check-ins retain [additive decoding](../v7/api/handler.go) and
[exclude the retry flag](../v7/core/executor_admin.go). A field ignored
by the accepting release stays ignored on that retry. A changed known
field still conflicts. Stamp existing unversioned receipts with the
source version. Keep the canonicalizer until retirement even across log
compaction. Persist the frozen wire inventory through worker handoff
and forwarding. A new round uses the negotiated current version.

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
  request copies, per-child maps, recursive cascades,
  accumulated `txn` edits, multi-row `RETURNING` and whole `changes` reads
  on this path. Split values into pages of at most 64 KiB. Even a single
  string or SQL parameter must fit via paged access. Slow subscribers
  page events by sequence and ordinal. Bound concurrent readers and
  stream launch data and receipt projections.
- Write immutable pages under a private generation in bounded SQLite
  transactions. Read through a versioned root so readers can pin values
  without pinning the WAL for a long scan. Charge private pages, indexes,
  continuations and retained input to the same disk reservation through
  publication or safe reclamation.
- Spill before exhausting a pool. During preparation compute a conservative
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

#### Resume a private transaction

Use the same interruptible executor for preparation and committed replay.
Identify its workspace by cluster, base index, term and logical root,
next index, entry term, wire format and exact command identity.
Pin the immutable base and input. Traverse a cancellation with a paged
frontier and visited index. Each step consumes a bounded range of edges,
even for one parent with millions of dependents.

Give each step a fixed budget of versioned executor operations and at
most 64 logical page touches of 64 KiB each. Count the same work on a
cache or deduplication hit. Charge comparisons, parsing, hashing,
allocation, index walks, sorting and planner loops. Break work into
resumable primitives. Forbid unbounded SQL scans, recursive calls or
whole-value operations. Qualify the step including sync below the local stall
deadline. In one durable transaction store its private pages, next input
and index cursors, frontier, intermediate planner state, output root,
rolling digest state and monotonically increasing work count. Large
continuations are themselves paged. Count only completed work.

On restart verify the binding and checkpoint, then resume at the next
step. An interrupted step repeats at most one budget. A role change
cannot discard committed progress. At completion seal the private root
with the ordered-effects digest and total work. A matching seal reduces
committed apply to a bounded root check and one transaction switching
the root, receipt, event cursor, queue sequence and applied position.
Only then publish in memory, wake subscribers and allow external effects.
Readers see one complete root even across power loss.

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
   outside `q.mu`. Seal its result and [validate it on peers](#verify-before-ordering).
2. **Order.** Recheck the term, base, exact next index and volatile fences
   after preparation. Submit one command for that term and base sequence.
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
   on that member. Publish the matching memory state under `q.mu`, then
   wake readers and report apply.
   Readers must see matching SQLite and memory versions or retry.
5. **Reply.** Match the applied operation and digest to the caller. On
   leadership loss, cancel admission, retain confirmed roots and suppress
   pending directives.
   A timeout can mean the proposal committed. Check the receipt inside
   the writer before retrying and reject a different digest for the same
   ID. Preserve submission keys, cancellation tombstones and conflict
   checks. Give retryable calls stable IDs or stream offsets. Retain
   receipts through the retry lifetime and reject retired IDs. Surface
   ambiguous outcomes to callers that supplied no replay identity.
   Dispatch webhooks from committed obligations with stable delivery IDs
   and the existing at-least-once semantics.

### Verify before ordering

Reserve the next log position after the applied tip. Serialize membership
changes with this reservation. Stage the descriptor and chunks over the
Raft bulk lane. Each validator checks the same applied base and executes
privately. Its authenticated confirmation binds the exact reservation,
input, leader choices, result digest, logical root and step count to a
synced private generation. Use descriptor slots for both root digests
and the count. Keep confirmations local to the leader. Require the
leader and enough matching voters for a majority of each active
configuration before `Propose`. A dissenting executor cannot
confirm. Without agreement the command never enters the log.

This confirmation grants no vote, Raft match, commit or authority to act.
Use the already staged transfer for the actual append, by its unique
immutable handle on the same connection. Revalidate its binding and
resend missing bytes on reconnect. Only Raft orders the descriptor and
only durable append responses count for commitment. A lagging member can
store a complete log entry and verify its effects later.

Keep each confirmed root even if the validator missed the append, lost
its connection or changed terms. Resolve it against the **committed**
position. Publish on an exact match, release on a committed conflict
or after installing a verified snapshot covering that position. Never
expire it by age. If preparation fails or a final fence changes, resolve
the position with an empty entry before retrying or step down. The
next leader's barrier resolves an abandoned reservation. A member may
confirm only one candidate per position and term. Charge unresolved
pins before admission. No new preparation precedes the term barrier.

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
   segment fences the member for repair. Recover preparation pins before
   reclaiming staging. Pin segments through pending appends, apply and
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
- **Bulk** carries preparation and its confirmations, ordered appends
  with their bodies, full-size recovery probes and snapshot blocks.
  Give appends precedence over new preparation and snapshot catch-up.
  Keep one active transfer per peer and direction. Queue a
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
  its send pins without withdrawing a healthy leader.

Move preparation, bulk I/O and apply off the [driver](../v7/shared/async_driver.go)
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
on commit timeout. The [driver's eight-to-one preference](../v7/shared/async_driver.go)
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

### Stream through the API boundary

Use a cursor and a bounded byte sink all the way from the pinned root
through the authority, forwarder and HTTP encoder. Charge their buffers
and concurrent streams to the response pool. Reserve check-in space
before admitting bulk readers. Keep the existing wire format, including
the empty array. For example, [logs](../v7/core/read.go) can return 1,000
rows of 1 MiB each. Replace the slice on this path with an ordered scan
after the requested sequence. Escape and flush JSON in fragments of at
most 64 KiB, even within one string. A whole-row decoder or a buffered
[HTTP reply](../v7/api/routes.go) would defeat the bound.

Apply the same rule to jobs, history, status, events, receipts, delivery
bodies and client forwarding, including error paths. Provide streaming
consumers for the CLI, SDK and internal callers. Keep collecting helpers
out of the voter. Cap stream lifetime and pinned bytes, propagate
cancellation and release the root on disconnect. On a partial write
abort the stream. Resume after the last complete record with a fresh
barrier, respecting event sequence and ordinal. A partial record or a
partial reconciliation receipt grants no authority.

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

### Pre-stage launch data before the authorizing round

The [worker](../v7/worker/worker.go) allows one period for a check-in.
A 32 MiB manifest needs at least 2.68 s at 100 Mbit/s. Give shared-mode
workers a negotiated 64 KiB serialized control limit **each way**,
including framing, and reserve bandwidth for the one-second busy period.
Keep the existing sample freshness and start deadlines.

1. While the grant is unsent, advertise a versioned immutable launch
   description by fixed-size handle, length and digest. Derive it from
   the committed grant, variant, dependencies, checkpoint and input
   generations. Stream large fields, including recipes and manifests,
   in the background on a separately throttled connection. Verify pages
   into a pinned local file, resume interrupted downloads and keep
   checking in. Page through it during launch and recovery. Downloading
   metadata confers no custody, permission to execute or right to report
   an attempt. A withdrawn grant can discard its cache.
2. In a later **fresh** round report the exact staged version. Recheck
   the grant, cancellation, stop, deadline, variant, input generations,
   checkpoint, room, sample, session and ledger in normal admission.
   Leave missing material unsent, refresh changed versions and withdraw
   invalid grants. Recompute volatile scalars such as the start cutoff
   at admission. Commit the exact authorized set and offer fences before
   replying. Use fixed-width ordinals into the verified staged set for
   multiple grants. Budget the largest possible simultaneous grants and
   urgent stops at machine admission. Never truncate a set to fit.
3. The bounded reply binds each start to the staged version, attempt and
   current round. Check the local pin and freshness before journaling.
   No fetch or authorization round trip remains between receipt and the
   launch journal. Missing, stale or mismatched material cannot launch.
   After a lost reply, revalidate and resend the same offer only on a
   fresh round. Preserve custody until exact reconciliation.

Apply the control limit to the **whole** exchange. Give bulky worker
reports such as inventory updates, cache lists and checkpoint details
their own immutable versions. Commit a version through Raft in advance,
charging all its original bytes to that upload's R. It grants no contact,
release or placement authority. Keep using check-ins during transfer,
flag incomplete evidence and withhold starts until ready. A fresh round
names committed versions and supplies the current sample and complete
attempt inventory by reference plus bounded changes. Only this transaction
can reconcile them. An incomplete inventory cannot prove omission.
Fetch [cache demand](#page-cache-demand-independently-of-custody),
tool lists, recipes and receipt details by version outside the heartbeat.
Retain holds and release records until complete matching evidence arrives.
Use bounded handles for long identities and reserve space for the full
fresh sample, custody changes and control actions. Qualify each supported
inventory and maximum active set against both byte and time limits,
including preparation, commit, publication and local journal access.
Require these capabilities before granting work.

### Page cache demand independently of custody

Seven submissions of 4,096 distinct files already produce 28,672 keys
and over 2 MiB of JSON. Standalone delivers the whole map. In shared
mode give demand its own paged read. Keep it out of worker evidence,
reply details and the custody image, even for a single key.

**Source.** Maintain an immutable index of retention inputs alongside
the queue. Seed it from the same rows as standalone recovery. Publish
changes atomically with each affecting write, including reconciliation
in a check-in. Reference immutable manifests and compiled variants by
their logical keys. Group identical shared ranges with live contributor
counts per class. Keep piece and dependency overlays by reference. During
reduction subtract overrides by name and class from each piece's claims.
The live parent independently protects its entire original manifest.
Standalone check-in retains even a file replaced by every piece and a
completed piece's override, so subtracting either from the parent would
break parity. Custody updates handles and
counts without walking manifests or other jobs. Heartbeats and
unrelated writes leave the demand version stable.

During seed conversion identify shared ranges before writing their
derived pages. Accumulate a bounded page and write it once. Rewriting
every growing prefix leaves temporary objects on disk even when the
final bytes are interned. Preserve the original rows for seal verification
and charge peak scratch space as well as the published index.

**Semantics.** Share the [standalone rules](../v7/core/plan.go) for two
columns per nonempty cache key, ordered by key bytes.

* Live demand covers queued, running and stopping jobs across all
  machines. Apply piece and resolved dependency overrides before deriving
  file, shared input and model keys. Include environment and image keys
  for every variant and sidecar. Exclude private checkpoint data. Keep
  the strongest class (production, interactive, deadline, then the remaining
  classes at equal priority). Keep the lexicographically first label on
  ties so map iteration order cannot change the worker reply.
* Worker `Needed` starts with live demand. Protect the latest registrations,
  live jobs' extension digests and digests used in production **strictly
  after** decision time minus seven days. On [native writes](../v7/core/queue.go)
  and [seed recovery](../v7/store/records.go), take the greatest `EndedAt`
  per nonempty digest among production attempts with both `StartedAt`
  and `EndedAt`. Refused or withdrawn grants with only an end time
  cannot extend protection. For each protected digest include every
  variant's registered environment key and its `RegisteredImageProtection`
  key as production, even without a grant. Removing one contributor
  exposes the strongest remaining claim.

**Version and resume.** Name the result by cluster, rules version,
logical source root and the last expiry reached in an ordered index of
production end times plus seven days. Use the committed decision clock
and an indexed predecessor lookup, including equality. Bind the next
expiry as a freshness deadline. This handles many simultaneous expiries
without a sweep in the writer. Commit the fixed-size post-decision
version in the round receipt. Page availability never affects replay.

Build the derived index outside the writer from that pinned source.
Use the [private step budget](#resume-a-private-transaction) and persist
the binding, source and output cursors, partial reductions and digest
together. Fold each shared range once, merging contributions on disk.
Seal only complete ordered output. Resume verified progress after a
crash or rebuild from the matching source. Reuse unchanged ranges across
versions, bound pins and scratch space and reclaim unused generations.
Keep bulk I/O and network outside `q.mu`. Recheck the binding before
publication.

**Delivery.** A fresh check-in advertises the target version. The worker
keeps checking in while fetching it over the throttled bulk connection.
Use [current reads](#current-reads) by version and ordinal. Finish one
pinned generation within the read budget while newer targets coalesce.
Return pending until sealed and stale if the pin expires. Bind page
count, byte length and ordered content digest to the version in a
manifest, including an explicit empty result. Stream only the worker
column. Verify each framed page (at most 64 KiB, including ordinal
and checksum) before durably
advancing the cursor in a private disk index. Resume only against the
same manifest. Check ordering, uniqueness, lengths and final digest
before atomically installing the index. Use bounded lookups throughout,
including preparation and staging.

Echo the verified version and digest in the next fresh inventory under
the normal round fence. The receipt binds that inventory to the current
post-decision version. Only a match makes the full index current.
Continue custody, stops and releases throughout transfer.

**Eviction.** Always confirm a bounded batch of local candidates with
one fresh leader read. Advance fairly through idle entries even if the
full index is stale or partial. Send each exact key and nonempty
[protection key](../v7/files/sweeper.go) under the latest fresh check-in
binding and a single-use request ID. The leader checks the session and
retention policy and pins the current source and clock at the read
barrier. This is the eviction decision point. Apply the same reducer to
those keys at that snapshot, including registrations since check-in.
Reserve progress for these reads alongside bulk downloads. Finish in
bounded steps within the read lifetime independent of full-map delivery.
Later writes and ordinary check-ins cannot restart an admitted read.

Bind the complete answer to the request, ordered key pairs, applied
index and snapshot version. Only confirmed absence of both claims
permits removal under the worker's retention policy. A missing page or stale map proves
nothing. Reject partial, corrupt, expired or replayed answers and
invalidate on restart, authority or session change or lost contact.
Serialize invalidation with removal and recheck entry identity, newer
known claims and local holds before deletion. Preserve the standalone
no-retained-data policy. Uncertainty protects the entry.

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
| Equal | Compare under the receipt's original canonicalizer. Reject a changed digest. On a match return the stored reconciliation receipt only. Never reconcile twice or replay action directives. The worker takes a fresh inventory for its next round. |
| Newer | Reconcile once. Commit the round, digest, receipt and all resulting custody changes together before replying. **Every start-bearing reply, including a resend of an unchanged offer, requires this commit and local apply.** |

Track first arrival for a prospective new round independently of the
writer so a stall cannot spend the worker's custody window. Validate that
arrival against the session and round fence before using it. A fresh HTTP
delivery can extend transport contact while the worker waits for the latest
round's receipt, without refreshing the frozen inventory. Each sending
process numbers its deliveries outside the report digest. A repeated
delivery or a stale session or round cannot extend contact. A successor
proves ledger continuity. Commit the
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

An independent watchdog uses monotonic time. Time each private step
including queueing and sync. Only a durable advance of its continuation
can renew that step timer. A loop rewriting the same cursor cannot.
Budget the entire preparation, including peer confirmation, from one
fixed start. Abandon an over-budget candidate before proposal. Time
persistence and root publication separately, including worker stalls.
Arm a **commit deadline** from proposal admission until the commit index
reaches that proposal, including the new-term barrier and membership changes.
Include peer waits. [Heartbeats can satisfy quorum checks](https://github.com/etcd-io/raft/blob/v3.6.0/raft.go#L1571-L1599)
even when appends fail. Heartbeats, reads, retries, new requests and
client timeouts never reset the oldest outstanding deadline. Idle time
and out-of-band file transfers cannot trip it.

Set finite budgets from the worst healthy loaded pair before activation.
For each healthy pair require `F + (N₁ + N₂) × T < 75 s` before proposal.
F covers detection, election, outstanding bytes to transfer and verify,
barrier, root switches, reconciliation readiness, reconnect and the first
new write. T is the qualified upper bound per step including sync.
N counts all remaining steps on that member through the candidate.
Budget the full descriptor count until durable progress proves less.
Round an interrupted step up. A confirmed root leaves only publication.
Refuse to execute past the agreed count. Require a matching final digest.

Throttle before exceeding the bound. At seed and state growth admission
reserve capacity for custody and cancellation, including the largest
reachable cascade in the resulting graph. Include preparation time in
that check. An oversized seed blocks activation. A slow or missing voter
puts the group in degraded service. The healthy pair keeps serving.
Catch up and requalify the returning member before counting it as ready.
Exercise actual failover at the limit. The 75 s budget governs admission
and qualification. A healthy replay advances by durable steps even after
a role change.

On a stall or missed deadline, stop serving and close
peer traffic, including heartbeats and buffered sends, independently of
`q.mu`, the Raft loop and disk. Leave the worker running. Discard the
old leader loop before rejoining from durable state as a follower.
Suppress campaigns until local storage and replication recover. Only a
new election can restore leadership. If the remaining pair cannot commit,
wait for quorum. Expose role, term, outstanding commit age, apply lag,
local sync latency and handover cause.

### Recover a verified result without the proposer

Suppose A and B sealed an operation, A and C stored its Raft entry and
A died before announcing commit. B keeps the sealed result even without
the entry. C can lead Raft, replicate the missing prefix to B and commit
the term barrier. B publishes only after learning the commit. In a
separate crash before proposal, the barrier can occupy the reserved
position instead. B then discards its preparation.

On an effects mismatch, fence service and discard the failed computation.
Preserve the verified log, any confirmed root and the last good base.
Retry with the exact historical executor. A member with intact log and
hard state can still vote, append and relay commit while application is
fenced. Transfer leadership to the up-to-date verified survivor as soon
as it has the prefix. Hold membership changes during repair.

Repair from that survivor's checksummed **committed** snapshot. For a
position already committed locally, stop the recipient's owner and
replace only its application generation offline. Check cluster, index,
term, configuration, logical root and digest against the local committed
prefix. Preserve the log, hard state, identity and preparation pins.
[Raft ignores snapshots at or below commit](https://github.com/etcd-io/raft/blob/v3.6.0/raft.go#L1857-L1860).
Restart at the verified applied position and check suffix replay and
executor agreement before serving or confirming preparations again.
Keep each verified result or its verified successor through compaction
and require the same coverage on replacement voters before a swap.

Two survivors rejecting a fresh execution still have at least one
independently verified durable result, or a covering snapshot, by quorum
intersection. If neither can verify even that state, preserve the evidence
and stop for fenced repair. Losing the validating majority's durable
state exceeds the single-loss model. Never skip an entry, rewrite its
digest or substitute a newly computed majority result.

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
Retain the journal limits and atomic pin expiry from
[#3212](https://github.com/1kuna/mycelium/pull/3212). Stream the existing
multipart format without reassembling the whole batch. A seed that
missed even one sequence must start again.
Budget temporary pages and all staged generations alongside the WAL.

Build the paged representation in private staging alongside each seed.
Track the same base and tail. At the seal verify the original seed against
the source first, then stream the projection back into logical source
order and compare every value, key, row ID, counter and history entry.
Preserve legacy encodings verbatim where reconstruction changes bytes.
Bind both the source digest and projection version and digest into the
manifest. Recheck both opened roots before retiring a pin. Publish only
a complete bound generation. An interrupted conversion can discard its
own staging and retry from a verified seed.

**Return to a paged standalone writer.** A [parent's outputs](../v7/core/attempt.go)
can include 256 distinct 4 MiB manifests. That exceeds SQLite's default
1,000,000,000-byte row limit before [JSON encoding](../v7/store/store.go).
Give the current standalone release a versioned paged generation using
the same roots, indexes, reader, writer and journal as the replica
projection. Store parent outputs as indexed piece references. Keep keys,
history, receipts and subsequent writes paged too. Compare logical values
as streams. Never require a single SQL cell, row, parameter or Go value
to hold the aggregate. Keep the legacy opener for existing standalone
roots and fence older writers from the new format.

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
   again. Before the terminal seal, stage the paged standalone generation
   and files at the final applied root. Open it in isolation with the
   target release and verify all logical facts and writer capabilities.
   On failure discard staging and resume the quorum. Bind the terminal
   seal to that exact verified generation, fence every shared writer,
   then verify the seal and installed root before serving. An uncertain
   seal keeps admission closed until resolved. Permanent majority loss
   can make this impossible. An older backup can lose acknowledged decisions.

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

Each database records its own persistent volume ID, file number and
creation time and those of its parent directory. Seed inventory,
cleanup and pending bootstrap claims use the same identity across a
remount. Device numbers serve only to check the live mount. Each
database also records the basename that selects
its SQLite sidecars. The staged seed and log record the destination
directory and basename before publication. Replay and restart check each
database through its opened root using a read-only SQLite connection
that sees committed WAL frames. Even closing a rejected writable connection
could checkpoint an alias's stale WAL into the original file. A directory
rename preserves the binding.
A copy, replacement file or hard link with a different sidecar location
fails closed even with the original configuration. Quarantine the copy
and recover the original storage. Candidate disks must provide stable
identities and creation times across restart. These checks assume trusted
local filesystems and exclude block-level volume clones.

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
Build the new path behind a test constructor. Until the single switch in
slice 10, run the merged shared path and its regressions on every slice.
Exercise new commands in isolation and compare their results on the same
fixtures. Never mix row batches and commands in one Raft history.

1. **Input format and limits.** Cover every mutation in `queueAuthority`,
   startup, maintenance, membership and the file callbacks with a typed
   input or bounded protocol record. Fail a coverage test on an unknown
   route. Check exact and one-over lengths, integer overflow, forged
   counts, zero bodies, escaped JSON, 1 MiB locks reused across four
   targets and a valid registration padded to 64 MiB through the HTTP
   handler. Exercise the full 66 MiB envelope with route fields. Trace R
   from the initiating event through every helper.
2. **Paged facts, streams and snapshots.** Implement the local snapshot
   writer and loader here. Prove the working limits with concurrent
   readers, slow subscribers and values larger than a pool. Force a digest
   collision with unequal content. Interrupt staging, switching roots,
   snapshot creation and reclamation. Stream 1,000 one-MiB logs through
   a forwarding member to a slow client. Break mid-string and resume.
   Check complete bytes, peak memory and release of pins.
3. **Migration bridge.** Round-trip legacy and new seeds, mixed journal
   encodings, embedded zeroes, row-order ties, empty append tables,
   receipts and history. Exceed byte retention in one transaction.
   Interrupt capture, pin expiry, conversion, binding and export. Require
   equal logical digests, indexed queries and next IDs after restart.
   Export 256 successful pieces with distinct 4 MiB outputs each. Open
   the paged standalone generation, read and mutate the parent, append
   history, restart and reseed. Refuse an incompatible writer before sealing.
4. **Deterministic executor.** Stage the executor and resumable transaction
   API separately from the shared driver. Start with settings,
   registration, policy and delivery. Vary clocks, random sources,
   map order, SQL query plans, OS and CPU. Compare ordered effects and
   receipts across processes and versions. Corrupt a verdict or effect,
   withhold a historical executor and require refusal before publication.
5. **Jobs and cascades.** Convert submission, pause, resume, cancellation
   and dependent resolution. Submit 256 pieces with 4,096 shared files,
   then repeat with a 32 MiB shared manifest and unique overlays. Pause
   and cancel by short ID, grow the dependency graph and receiver set,
   and compare the complete result with standalone semantics. Assert D
   for each operation and peak pool use through apply, reload and events.
   Make one short cancellation span many stall intervals. Interrupt
   every checkpoint boundary, resume and verify bounded repeated work,
   one receipt and atomic visibility.
6. **Worker custody.** Port #3187 and completion from #3195. Retain #3192
   and #3196 handoff and admission tests. Race first contact against loss,
   retry after many session rotations and verify charges, releases,
   log offsets and checkpoint fences across restart.
   Lose a committed reply, upgrade and elect a leader that recognizes
   a previously ignored nested field. Replay the frozen inventory after
   compaction and worker restart. Expect only its receipt. Change a known
   field and expect conflict. Check the next round uses the new version.
   At 100 Mbit/s deliver a 32 MiB manifest across one-second rounds,
   interrupt the fetch and lose the first authorization. Require fresh
   check-ins, bounded memory and one launch. Race cancel, rebind, stale
   sample, changed checkpoint and lost cache against authorization.
   Include the [demand projection](#page-cache-demand-independently-of-custody)
   from seed and native writes through worker eviction. Generate identical
   histories on standalone and replicas. Compare every key and class
   with `neededKeys(true)` and both sweeper lookups at the same clock
   after each transition once confirmed. Cover
   1–256 pieces, 0–4,096 files, shared manifests with overrides, repeated
   keys across classes, 7 × 4,096 distinct files and growing submissions.
   Mix dependencies, sidecars, pause, stop, completion, replacement
   registrations without grants and production use just before, at and
   after expiry. On both migrated and native histories, supersede a
   registration and end its last live job. Compare a started and ended
   attempt with refused and withdrawn grants carrying only `EndedAt`.
   Verify neither grant creates protection nor renews an earlier use.
   Size migration fixtures for expanded source rows,
   indexes and snapshots. Measure peak disk through conversion and
   reopen 128- and 256-piece seeds with 4,096 shared files. Require one
   derived copy plus piece references and overlays.
   Interrupt build and fetch at page boundaries, corrupt or reorder
   pages, restart, elect, compact and race a sweep with a new version.
   Keep submitting and completing work faster than a full download,
   changing the version between every page and during confirmation.
   Under disk pressure require reclamation of a formerly protected
   entry within one fair pass after its last claim ends while writes
   continue. Retain exact and registration-protected controls,
   including a registration added
   just before the barrier. Drop a confirmation and prove protection
   until a complete fresh answer arrives.
   Hold inventory fixed and measure custody touches, bytes, memory and
   heartbeat latency as demand grows. Enforce the existing limits while
   transfers stall. Keep replication test-only.
7. **Planning.** Replay #3195 plans across snapshots and term changes.
   Use the live column for planning and prewarm priority. Derive it for
   the exact planning base and clock with resumable steps independent
   of worker downloads. Compare with standalone `neededKeys(false)` and
   prove registration-only protection cannot change placement or preemption.
   Vary active jobs, devices, capacity spells and observations for the
   same empty trigger. Require identical grants, stops, waits and sample
   fences per base, including atomic admission of a replica set.
8. **Remaining writers.** Convert machine controls, outbox results, sweeps,
   file generations, prune, retirement and startup. Hold input size fixed
   while increasing prior state. Check the formula on every route and
   reject a missing one. Grow the health map around one failed hook.
   Require constant decision bytes and exactly one retry update.
   Restart a follower much later and replay leave either side of the
   no-sample silence cutoff. Verify identical inventory and effects.
   Retain #3174, #3200 and #3210 read barriers and #3213 file fences.
9. **Verified preparation and durable chunks.** Extend #3155–#3159 in
   the new harness. Implement Raft snapshot transfer and installation
   using slice 2. Before installation, independently bind the expected
   Raft index, term, queue sequence and logical root to the committed
   snapshot boundary. Reject a same-cluster snapshot with a substituted
   position or root even after its transport checksum is recomputed.
   Interrupt membership changes, segment sync, reservation
   resolution, suffix replacement, append responses and compaction.
   Inject stale chunks. Deny preparation agreement and require zero
   command proposals. Separate the preparing and logging majorities, kill the
   proposer after quorum storage and force fresh executions on both
   survivors to disagree. Recover the retained result and repair the
   other member from a verified snapshot with shared storage offline.
   Require one receipt, zero partial visibility and a new committed write.
10. **Asynchronous driver and switch.** Inject the complete executor into
    shared. Repeat #3162–#3168 ordering and publication tests with delayed
    disk completions, cancelled callers and step-down. Block preparation,
    sync and one private step separately. Require withdrawal on a stalled
    step, progress on the other pair and zero premature replies or
    acknowledgements. Once all callers and regressions pass together,
    switch the shared constructor once. Then
    delete obsolete shared `DB.Prepare` capture, `ApplyEntry` batch replay
    and publication callbacks. Keep source journal and seed decoding.
11. **Production peer lanes.** Saturate a TLS bulk link between separate
    machines with maximum commands and snapshot recovery. Block a reader
    and exhaust credits. Deliver votes and ReadIndex traffic during the
    stall. Measure control delay and assert stable terms on healthy links,
    bounded queues, reconnect and full delivery. Drop appends while
    heartbeats pass and require withdrawal on the original deadline.
12. **Qualification.** Repeat #3198 with the production transport and the
    crash matrix below. Compare canonical histories after every failure.
    Lose each payload location independently and fetch all acknowledged
    bytes. Measure peak memory, spill, disk and latency on all pairs.
    Fail over at maximum replay debt during a cascade. Include loss
    after commit before root publication, cold restart and term change.
    Require readiness and a new decision within 75 s, monotonic replay
    progress and rejection of excess debt before proposal.
    Rehearse migration and a current sealed return after new writes.
    Record evidence and obtain the separate operational go before cutover.

## Required before activation

- **Leader withdrawal (slice 10).** Persistent local staging or apply
  errors must trigger withdrawal on a fixed deadline from first failure,
  even with healthy Raft traffic. Suppress campaigns until a durable
  probe succeeds on the failed path. Inject persistent `SQLITE_FULL` and
  I/O errors separately. Require the healthy pair to commit within 75 s
  while the fault persists.
- **Check-in service (slice 10).** Reserve writer time for reconciliation.
  Stage bulk input outside the writer and bound any remaining delay
  through peer validation, commit and apply. Under sustained maximum-size
  submissions, every busy worker round must succeed within one second,
  regardless of queue depth.
- **Standalone handoff (slice 6, rehearsed in slice 12).** Once the cluster
  is fenced, workers must verify its authenticated terminal seal naming
  the standalone generation. Reject a term below the worker's highest.
  Persist the switch and accept only replies bound to the new generation.
  Reconcile an outstanding round against exported receipts and fences.
  Rehearse with a running attempt and delayed cluster replies. Require
  uninterrupted custody and no duplicate launch.
- **Opaque receipts (slice 1, enforced in slice 8).** Before freezing the
  input format, scope opaque IDs to queue-issued epochs with published
  retry deadlines. Retain receipts through expiry, then commit a retirement
  watermark before pruning. Reject retired epochs after restart and
  snapshot restore. Test retries on both sides of retirement.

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
  Measure local check-in p99 against 50 ms with 10 machines and 500 queued
  jobs on a quiet laptop. Activation requires fleet end-to-end check-in p99
  below one second, monitored live with rollback available. Measure commit,
  apply and failover tails separately. On an
  isolated mixed-machine rehearsal, sustain concurrent job writes,
  uploads and snapshot catch-up through repeated disk stalls. Set heartbeat,
  election and watchdog budgets from healthy loaded measurements. Require
  recovery inside the custody window with no spurious losses or retries,
  bounded log and memory growth, and healthy steady-state check-ins.
  Record the results on [#1176](https://github.com/1kuna/mycelium/issues/1176)
  before any live switch.
