# Queue core: one writer, grouped commits, facts in rows

Design for [plan item 6](plan-magical.md#6-queue-core-facts-in-everything-else-computed)
and [#2469](https://github.com/1kuna/mycelium/issues/2469). **A design, not
a ruling and not code.** It is written against main `cad06715b`
(2026-12-01). Figures marked *estimate* or *starting figure* are this
design's. Everything marked *measured* comes from the item 6 worker's paired
replay recorded on #2469. Machines are named by role.

## Recommendation

Replace the writer turn with **one writer goroutine that applies every
waiting request in memory and commits them together**. A request's turn
holds only the check of its own fences and the edit of its own rows.
Everything else that runs in a turn today moves to one of three places:
before the turn on the request's goroutine, after the turn on the request's
goroutine, or a background loop that reads committed state.

- **One writer, grouped commits.** Requests queue to the writer. It takes
  all that are waiting, applies each to a private overlay, encodes the
  changed rows and commits once. Replies go out after the commit.
- **Readers never lock.** Each commit publishes an immutable view. Status,
  the planner and bookkeeping read the newest view.
- **The plan is computed in the background** from views by
  `planner.Place`. A check-in applies the plan's starts for its machine
  under exact fences, all of them at once.
- **Time-driven changes are timers,** not a fleet scan in every turn.
- **A job row holds facts.** Status computes the rest from the view and
  the plan.
- **Startup reads the root, the machines and the live jobs.** History
  pages from the database.

The tables, the row formats, the routes and the worker protocol don't
change. No storage is added and no shared-queue stage advances.

## What the measurements say

*Measured* on 2026-12-01: a paired mixed replay of a production-state copy
on a shared development Mac, 150 check-ins and 15 submits per leg.

| Measure | Value |
| --- | --- |
| Request lock wait p99, check-in | 992–1,498 ms |
| Request lock wait p99, submit | 1,582–2,117 ms |
| SQLite commit p99 | 6.5–10.8 ms |
| Longest physical lock hold | 182 ms |
| Maintenance inside a turn, p99 | 108–146 ms |
| Transaction tail inside a turn, p99 | 39–105 ms |
| Background snapshot materialization p99 | 57–69 ms |
| Placement p99 | 55–76 ms |
| Check-in wait for a fresh plan p99 (5 of 150 check-ins) | 22–30 ms |
| Last merged build, mixed p99 | 1,175 ms check-in, 1,626 ms submit |
| Same build, run to run | about 220 ms apart |

The wait is the tail. The storage work is under 11 ms and the lock itself is
held for at most 182 ms, yet a request waits a second or more to be let in.

## Why writer turns queue

A writer turn starts at `queueUpdateTiming.lock` in `updateTransactionMode`
(`queue.go`) and ends at `unlockTimedRequest`. `queueWriters.acquire` and
`release` (`queue_mutex.go`) grant one turn at a time. Inside a turn,
`commitOutsideLock` drops the physical mutex for the slow parts and keeps
the turn. That is why the physical hold is short and the wait is long: the
mutex is free, and the turn is still taken.

**Every request pays for the whole fleet.** One check-in turn does all of
this, in order:

| Work in the turn | Function | Does it need the turn? |
| --- | --- | --- |
| Deep-copy the root record for undo | `beginRecords`, `queueBase`, `copyObservationValue` | No. An overlay needs no undo. |
| Copy the model-call and unreported maps | `updateTransactionMode` | No. |
| Usage and fairness accounting | `accountUsage` | No. A timer does it from a view. |
| Fleet-wide time checks: wall time, upgrade, file expiry, host and device maintenance, qualification, worker loss, start deadlines, give-up, reservations, host memory, models | `maintainPass` and the `maintain*` functions it calls | No. Each becomes a timer on the row it concerns. |
| Relation fixpoint over touched jobs | `settleMaintenance` | Only for the rows this request edits. |
| Project every waiting job on every machine, then place | `checkinPlannerOffers`, `projectPlacement`, `planner.Place` | No. Background; the turn checks fences. |
| Build the reply | `prepareReply` in `processCheckinContext` | The decisions, yes. The building, no. |
| Health detection | `detectHealth` | No. |
| Encode the root and every touched record | `persistUsage`, `prepareStateWrite`, `encodeStateRoot`, `writeFields` | Only changed rows. |
| SQLite commit with `synchronous=FULL` | `writeQueue`, `queueSQLiteWriter.apply` | Yes, once for many requests. |
| Publish reads | `publishReadRecordChanges`, `publishReadRuntime`, `publishWaitStates`, `commitRecords` and four cache invalidations | One pointer store. |
| Marshal the reply | the `committed` callback | No. After the turn. |

The root record is rewritten in every turn because `accountUsage` advances
`UsageAt` and each check-in rewrites `ContactEvidence`. *Measured*: 342
commits wrote 9.78 MB of queue state, with a payload p99 near 184 KB.

**Turns serve one request each, so they stack.** With five workers at twice
their cadence, a submit a second and the upkeep loop, a turn of 100 to 250
ms leaves the writer busy most of the time. A check-in waits for the turn
in progress and the check-ins ahead of it. A submit also waits for a whole
check-in group, because `queueWriters.release` runs waiting check-ins
first. That ordering is why submits wait longer than check-ins.

**Why the class order exists.** `TestCheckinWALSyncBacklog`
(`queue_checkin_contention_test.go`) holds one sync, queues eight ordinary
writers and two batch requests, then sends five check-ins, with every WAL
sync costing 250 ms. One commit per request means 14 syncs in a row. First
come, first served puts the check-ins behind 2 s of other writers'
syncs. *Measured*: a plain lock gave 3.78 s of check-in wait across 15
syncs against the test's 3 s ceiling. Writer priority is a workaround for
one sync per request.

**Why five request-path attempts failed** (this design's reading, not a
measurement). Each removed one piece of a turn and kept one request, one
turn and one commit. A piece worth 20 to 70 ms can't show against 220 ms of
run-to-run noise, and the turn stays long enough to stack. The fifth
attempt moved planning to the background and still measured 108–146 ms of
maintenance per turn, with the same number of transactions as its parent.
Per-request planning from committed state paid to decode committed records
first (315 ms on the first check-in), because committed state is kept as
encoded bytes (`readGeneration.inputs` in `read_snapshot.go`).

## The three options

| Option | Fit |
| --- | --- |
| **One writer that commits in groups. Chosen.** | A turn costs the request's own edits. A slow sync delays one group, not a line of requests. One group is one ordered change, which is the shape the shared queue already has. |
| Many writers with a shared commit: each takes a mutex, edits state, then waits for a batched flush | Readers and the planner would see state that isn't durable yet. A failed flush must unwind every request built on it. The same amortized sync for more machinery. |
| Per-row or optimistic transactions | SQLite has one writer. The shared authority assigns one sequence number per change under one coordinator turn (`setSharedQueueCursor`, `sharedQueueAuthority.append`). Placement checks cross rows: a host's memory, a project's cap, fairness. Concurrency per row buys nothing and loses the single order. |

A single-writer actor and group commit are one design here: the actor is how
the group forms.

**Against the WAL-backlog contract.** In the backlog test above, the eight
writers, two batch requests and five check-ins form one group behind the
held sync and commit with one more sync. A check-in waits for the sync in
progress plus one, about 500 ms, with no priority rule. The WAL checkpoint
stays on its own PASSIVE connection with `wal_autocheckpoint(0)` on the
writer, as `queue_wal_checkpoint.go` does today, so a stalled checkpoint
never holds a commit (`TestQueueWALCheckpointDoesNotHoldWriterTurn`).

The test asserts two things that describe the old mechanism: at least 14
syncs, and ordinary writers running after the check-ins. Both become false
because the mechanism is gone. The swap rewrites the test as a scenario
that keeps the promise: with every sync costing 250 ms and writers queued
behind a held sync, every check-in waits under 2 s and its contact is in
SQLite when it is acknowledged.

**Against the shared-queue stages** ([MY-40](DECISIONS.md#my-40),
[design](design-queue-beyond-one-host.md)). The store keeps the existing
`sharedQueueWriter.apply` path: capture the rows SQLite accepted, append
one change under the coordinator turn, then commit the local copy. A group
is one change with one sequence number and one authority round trip, where
today each request is its own. An uncertain or failed append fails the
whole group with the existing retryable turn error and the member steps
down, as now. Replies still wait for the commit, as that design's step 1
requires. Stage 4 of that design confirms a proposed placement against
current records in one ordered write; plan-then-fence is that shape, so
this design leaves room for it without building it.

## The design

A new package `internal/queue`, not imported by the binary until the swap.

### Views

A view is the committed state, immutable: the root record's sections, the
machine rows, the live job rows, each machine's latest report, and four
small indexes (jobs by machine, waiting jobs, pieces by parent, live
submission keys). A view has a sequence number.

Rows are copy-on-write. A commit builds the next view from the last one
and the changed rows, then stores one atomic pointer. At production size
that copies a map of tens of pointers. The balanced tree and the decode
warmer in `read_snapshot.go` go, and so does the per-job snapshot cache.

Rows are held decoded. A reader never decodes committed bytes, which is
what made per-request planning slow.

### The writer

```go
func (q *Queue) Write(ctx context.Context, apply func(*Tx) error) error
```

One goroutine runs this loop:

1. Wait for a request, then take every request already waiting.
2. Read the clock once. Apply the timers that are due (below).
3. For each request, run `apply` on a private overlay. An error or a panic
   drops that overlay and answers that request at once. Success folds the
   overlay into the group's.
4. Encode the rows the group changed and commit them in one transaction.
5. On success, publish the next view and answer every request. On failure,
   drop the group's overlay and answer every request with the retryable
   error. Nothing was published, so nothing is undone.

Rules for `apply`:

- It reads rows through `Tx` and edits a row only through `tx.Edit…`,
  which hands back a private copy. Published rows are never written.
- It touches the rows the request names and rows they point at. It never
  scans the fleet or the waiting set. Work that needs a scan runs before
  the turn on a view and brings its result with the fences to recheck.
- It does no I/O except a point read of one row by primary key from the
  local database (for example a submission key not in memory). No network,
  no file store, no hashing. This is the lock rule in AGENTS.md, kept.
- It never calls `time.Now`. `tx.Now()` is the group's one clock reading.

A request cancelled before its turn is skipped. One cancelled after its
`apply` commits with its group, as today.

There are no writer classes and no priority. Every waiting request is in
the next group, so nothing can be starved. The group has no size cap: its
size is the number of arrivals during one commit, and the replay reports
its distribution.

In test builds each published row carries a checksum that the next publish
verifies. A write to a published row fails the test that did it. The port
onto `Tx` is where that mistake will happen.

### Timers

Each time-driven change registers a due time when the fact that creates it
commits: a stop deadline, a start deadline, a give-up time, a wall-time
limit, a pause that ends, a reservation that expires, and one timer per
machine for worker loss (last contact plus its loss timeout, moved when its
contact or custody changes). At the start of a group the writer applies the
timers at or before the group's clock reading, each as a fenced edit of its
own row.

So a request that arrives after a deadline sees the deadline applied, as
it does today, without a pass over every machine and job. With a fake clock
the result is exact: advance the clock, and the next request or `Tick`
applies what came due. In production a waker nudges the writer at the next
due time. The nudge decides nothing; the injected clock does.

A request that depends on a time fence checks it on its own rows. Launch
authorization checks its own attempt, session and start deadline. It does
not plan (`maintainGate` and `launchPlanningMatters` go). A higher-tier job
that needs the slot arrives as a planner move, like any other stop.

### Bookkeeping

A background loop reads views and writes through `Write` like any client:
usage and fairness accounting once a second, health detection, the idle
ledger, history and log expiry in bounded batches, and file expiry through
the file package. Each pass scans a view off the writer, then submits small
fenced edits. `Tick` runs one pass synchronously, for scenarios.

### The plan and offers

The planner loop wakes when a commit changes a planning input and when a
timer the plan depends on comes due. It builds a `planner.Snapshot` from
the newest view, calls `planner.Place(snapshot, clock)`, and publishes the
plan with the view's sequence number. It coalesces: while one plan is
being computed, any number of commits ask for one more.

A planning input changes when:

- a job enters or leaves the waiting set, or a waiting job's facts change;
- a machine appears, leaves, changes session or releases custody, or its
  report now covers a shortfall the plan recorded for a waiting job on it;
- the clock passes an `Until` the plan recorded.

Each change names the machines it concerns, using the planner's own
hard-fact check, so a submit that can only run on one kind of machine
makes only those machines' plan stale.

A check-in then does this:

1. **Before the turn**, on its own goroutine: decode, normalize and
   validate the report.
2. **In the turn**: check the session fence, record the report and contact,
   reconcile each reported attempt against its job row, and apply the
   plan's starts for this machine if the plan is current for it.
3. **If the plan is stale for this machine** (a planning input that
   concerns it changed after the plan's sequence, including by this
   check-in), the request waits for the plan computed from its own commit
   and takes a second, small turn that applies the starts.
4. **After the turn**: build and encode the reply from the result and the
   view, and load offer files through the file package.

Applying a start rechecks, on current rows, in the turn:

- the job row is unchanged since the plan read it: still waiting, not
  paused or cancelled;
- the machine's session is the one the plan saw, and the machine is not
  suspect, leaving or draining;
- the start still fits the machine after every attempt it holds now and
  every start already applied in this turn. The planner exports this
  check, so there is no second copy of the fit rule;
- hard caps, such as a project's limit.

A start that passes is an assignment: the attempt number rises, custody is
charged and the offer goes in the reply. One that fails stays waiting and
marks the plan stale. `planner.Plan.Starts` holds every start for the
machine, so the check-in hands them all over. That meets "an idle machine
with N fitting jobs starts all N within two check-ins": one check-in when
the plan is current or the request waits for it, two when the starts
arrive at the next one.

Results and progress stay attempt-specific. Every worker request carries
job, attempt and session; `apply` compares them with the row and rejects a
stale execution before any edit. Requests in one group apply in arrival
order, each seeing the ones before it.

**How `Place` is fed.** `projectPlacement` builds placement facts and offer
inputs from one immutable publication and an explicit clock reading. It uses
the same projection as the existing check-in. The background loop keeps
per-job results keyed by the job and machine inventory revisions. The writer
checks row and session fences separately, then calls `planner.Fit` with current
facts and the starts already applied in its turn. The fit check needs the
machine's resource pools, including sibling workers that share host RAM.

### What a job row holds

A field is a fact if it can't be recomputed from the spec, the attempt
records, accepted files, saves, measurements, the submitter's requests,
policy and the current plan.

| Kept in the row (facts) | Fields today |
| --- | --- |
| Identity and request | `ID`, `Spec`, `Queued`, `Front`, the resolved environment lock and recipes, `Extensions` |
| State | `State`, `Reason`, `Attempt`, `Machine`, `Session`, `StopAt`, `FinishedAt`, `StartedAt`, `AssignedAt` |
| Attempt records | `Copies`: machine, session, attempt, start, stop and release times, release confirmation, devices, progress, stop cause, measured memory and CPU |
| Counts that decide retries | `Starts`, `Losses`, `InfrastructureRetries`, `AdmissionRequeues`, `OOMRetries` |
| The submitter's requests | `Pause`, `PauseRevision`, `Control`, `Cancellation`, `CancellationScope`, `CancelledAt` |
| Pieces and dependencies | `Dependency`, `FanOut`, `Batch` |
| Accepted files and saves | `OutputRefs`, `OutputFiles`, `PendingOutputRefs`, `FileCheckpoints`, `ResumeFiles`, `CheckpointMirrors`, `Delivery`, `FilesExpired`, `FileReclamation` |
| Outcomes | `ExecutionCause`, `CleanupCause`, `DiagnosticCode`, `LastStopOutcome`, `WallTime` |
| Avoid-until records | `HostAvoidance` |

| Computed when status asks | Fields today |
| --- | --- |
| Why it waits and what to do | `Hold`, `Finding`, `WaitingSince`, `DeadlineGuidance`, `RequirementReasons` |
| Where it could run | `Placement`, `PlacementIntent`, `PlacementNotice`, `VariantEligibility`, `VariantAdvice`, `EligibleHosts` and its two siblings |
| Copies of a placement decision | `MemoryEnvelope`, `StorageEnvelope`, `LastMemoryAdmission`, `HostMemoryCharge`, `PriorityPolicy`, `ModelLimits`, `QueueOrder` |
| Waiting history and ledgers | `Ledger`, `LedgerEntries`, `AttemptHistory`, and the capped `…Attempts` lists with their `…Dropped` counters |
| Timing | `Timing`, `StagingTimings`, `LaunchTimings`, `PublicationTimings`, `StartLatencySeconds` |

Status reads a view and the plan. A waiting job's reason is the plan's
`Waiting` entry for it, so status and the scheduler can't disagree. The
ledger route answers from attempt records: one entry per attempt
transition, plus the current reason. Reasons a job waited in the past are
not kept. That is an intended difference, named in the swap.

This table sorts families. The [implementation field inventory](queue-core-job-fields.md)
covers the direct fields and the scope of item 1's census. A response field a
consumer reads stays in the response, computed. Dropping one is a separate
change at the route seam.

**On disk.** Rows keep their keys and JSON shape. The new writer omits
computed fields. The new reader ignores them and still expands the
`$refs` form of settled rows (`expandJobRecord`) until those rows age out;
the compressing writer goes. Whether the previous release accepts a row
without a computed field is settled by the previous-release check, field by
field; a field it needs stays one more release, as the plan says.

### Startup and history

Startup reads, in order:

1. the marker and the root record;
2. machine rows, by key range;
3. the planning catalogs, by key range: extensions, work observations,
   external memory, health events, memory evidence;
4. live job rows, by primary key from a **live index**: the list of live
   job IDs, kept in the root record and written in the same commit as any
   change to it.

Then it marks machines unreported, sets the restart timers and serves.
Submission keys and input claims are read by key when a request needs
them. Settled jobs are never loaded: status history and job detail for a
settled job read the database on the request's goroutine. A small index of
settled jobs (ID, project, name, state, finish time) is built in the
background after startup for paging and expiry.

The live index is the design's one addition to an on-disk record. The
previous release ignores the field and drops it the first time it writes
the root, which is its first transaction that changes state. So when the
field is absent, startup scans the job rows once, skips settled rows
without decoding them, and writes the index. A listed job that decodes as
settled is dropped from the list. If the addition is unwanted, the scan is
the fallback every time: no slower than today, since today decodes every
retained job.

Live-only startup shipped in slice 5b of #2469. The root's `live_jobs` list
names the resident jobs: live work, and settled jobs that still owe work or
feed placement (a host release, preparation plan or reservation names them,
an unconfirmed stop, an undelivered completion webhook, a qualification
check). Each commit rewrites the list and drops other settled jobs from
memory. A writer that names a settled job loads its row by key for that
transaction. One background scan after startup lists settled jobs for
history pages and schedules their expiry. Status history, cancellation
scope and checkpoint ownership read the settled rows they need from the
database. The evidence budget, cold records and startup read-ahead are gone.
File references and bundle verification read the `file_references` table,
which each commit maintains. Startup rebuilds it only when its token shows
another writer committed without it: a rollback to the previous release, or
another shared-queue member's turn. The rebuild reads settled rows from the
database.

## Latency budget

*Estimates* built from the measured parts, at replay scale.

| Step | Check-in | Submit |
| --- | --- | --- |
| Before the turn | decode and validate | validate, resolve, file custody check |
| Wait for the writer | at most the commit in progress: 6.5–10.8 ms p99 | same |
| The request's own edits | under 2 ms (*starting figure*, reported by replay) | same |
| Commit, shared by the group | 6.5–10.8 ms p99 | same |
| Fresh plan, when stale for this machine | 22–30 ms p99 measured, plus one more commit | none |
| After the turn | build and encode the reply | encode the receipt |

That puts a check-in near 30 ms and a check-in that waits for a plan under
150 ms, against 250 ms. A submit's turn is the same size; its time is its
own validation, against 1 s.

Restart to first offer is the load, one sweep of check-ins and one plan.
The load reads tens of rows where the deployed build decodes every
retained job.

## Budget

About 8,000 lines, against 14,394 in the files below.

| Part | Lines (*estimate*) |
| --- | ---: |
| Store: schema, open, lock, row codec, startup, history paging, WAL lane | 1,000 |
| Writer, overlay, views, timers | 700 |
| Shared queue: rows, authority, member, snapshot, cutover and rollback | 1,800 |
| Job lifecycle: submit, attempts, loss and retry, pieces, dependencies, cancel | 2,300 |
| API, auth, wait | 1,700 |
| Bookkeeping, policy, maintenance and upgrade orchestration | 500 |
| **Total** | **8,000** |

The shared-queue row is the weakest. Those files are 2,523 lines of
working protocol code that this design moves and trims; it does not
rewrite them. If they can't get under 1,800 the total lands near 8,700,
inside the plan's stop line of a quarter over.

## Deleted at the swap

All in `internal/myce`, with their tests: 35 files, 14,394 lines.

| File | Lines | File | Lines |
| --- | ---: | --- | ---: |
| `queue.go` | 3,364 | `queue_service.go` | 247 |
| `http.go` | 1,402 | `queue_credentials.go` | 227 |
| `read_snapshot.go` | 1,273 | `queue_write.go` | 176 |
| `shared_queue_member.go` | 863 | `queue_persistence_read.go` | 152 |
| `queue_persistence.go` | 845 | `queue_catalog.go` | 140 |
| `queue_checkin.go` | 652 | `queue_wal_checkpoint.go` | 122 |
| `shared_queue_cutover.go` | 503 | `queue_shutdown.go` | 122 |
| `queue_records.go` | 499 | `queue_service_shared.go` | 119 |
| `request_timing.go` | 458 | `queue_cold_records.go` | 108 |
| `queue_mutex.go` | 430 | `state_format.go` | 99 |
| `queue_contact.go` | 418 | `http_scope_response.go` | 98 |
| `shared_queue_postgres.go` | 366 | `queue_sleep.go` | 97 |
| `queue_timing.go` | 360 | `queue_startup_readahead_linux.go` | 87 |
| `shared_queue_snapshot.go` | 341 | `http_scope_projection.go` | 78 |
| `shared_queue_rows.go` | 331 | `queue_debug.go` | 54 |
| `http_scope.go` | 258 | `queue_startup.go`, `queue_devices.go` | 39 each |
| | | `queue_roots.go`, `queue_startup_readahead_other.go` | 22, 5 |

Also deleted, because nothing calls them once those are gone (expected;
the compiler confirms each): `planner_snapshot.go` as the in-turn adapter,
`maintenance_relations.go`, `wait_index.go`, and the compressing half of
`job_record_codec.go`. `request_budget.go`, `request_health.go`,
`request_projection.go` and `request_memory_*.go` bound the cost of stored
derived state and go with it if item 4 has not already removed them.

Outside those files, 1,172 methods hang off `*Queue` today and `q.s.`
appears 1,358 times in 163 files. What is left of them at the swap is
ported from `q.touchJob` and in-place edits to `tx.Edit…`. That count,
taken again after the item 4 and 7a deletion passes, is the size of the
swap.

## Swap gates

The swap is one change and one release. Rollback is the previous release.

1. **Seams are fixed.** Checked mechanically on both builds: the list of
   route patterns is identical; the reply's protocol fields are identical;
   `sqlite_schema` is identical after opening a fresh database and after
   opening the production copy; the shared authority's schema is
   unchanged.
2. **Scenarios pass on the old core first, then on the new.**
   `scenario.Run` already takes a backend. Before the swap, these promises
   are added on the old core: a keyed submit replayed returns the same
   job; a result, start or progress report for a stale attempt or session
   is refused and changes nothing; a lost reply is offered again with the
   same attempt number; a failed commit publishes nothing; an acknowledged
   contact, session and assignment survive a kill; N fitting jobs start
   within two check-ins; a deadline passed on the clock applies at the next
   request without a tick; the sync-backlog promise above; restart keeps
   each running attempt's number, session and start time.
3. **Production-state replay shows no later or missing offer.** The
   replay probe reaches into `q.mu` and `q.s` (`replayWorkerReports`), so
   it first moves to the route seam, in its own change, and then runs
   unchanged on both builds. The mixed leg (150 check-ins, 15 submits) is
   committed to `scripts/gate-release-perf.py` if it isn't there yet. To
   pass, in both of two alternating pairs: no job is offered in a later
   sweep or to no machine; load is no slower than the deployed build;
   check-in p99 is under 250 ms and submit p99 under 1 s. The targets are
   absolute, so 220 ms of noise between runs can't pass a miss.
4. **The previous-release check passes** (`scripts/upgrade-compat.py`):
   previous-release workers against the new queue; the previous binary
   reopening state the new one wrote, with computed fields absent and the
   live index present, and writing to it; the new binary reopening that.

## Order against item 7a

The file cutover merged as [#2563](https://github.com/1kuna/mycelium/pull/2563)
while this was written. Its deletion pass and the legacy checkpoint reader
are still open on [#2470](https://github.com/1kuna/mycelium/issues/2470).

**Can start now,** in `internal/queue`, touching nothing live: the store,
the writer, views, timers, the planner loop, the shared-queue path, the
route shell, the new scenarios on the old core, and the replay probe's move
to the route seam.

**Waits for 7a's deletion pass:**

- Everything in the lifecycle that records files on a job row: accepted
  outputs, saves, resume files, delivery. It is written once against
  `internal/jobfiles`, after the old `FileStore` is gone, not against
  both.
- The check-in's legacy checkpoint read (`mayReadLegacyCheckpoint`,
  `nasProgress`). It goes when first-resume custody is verified on the
  migration release. Until then it would have to be carried as work before
  the turn.
- The file hooks in every transaction: `releaseFileUploadMarkers`,
  `fileReferenceRevision`, the `fileLifecycle` lock, and the file sweeps in
  `TickContext`.
- The swap itself. One swap per release, files first.

## Risks

1. **The port is the swap's real size, and where behaviour can drift.**
   The core is small. The work is moving every remaining `*Queue` method
   from editing shared state in place to editing private copies. A pointer
   read before an edit goes stale where today it sees the edit. The
   published-row checksum, the scenarios and waiting for the item 4 and 7a
   deletions are the answer; none of them makes it small.
2. **Live storage can miss the target by itself.** One recorded live hour
   had 166 commits of a second or more, the longest 9 s. Grouping bounds a
   request's wait to the sync in progress plus one, where today it queues
   behind many. It does not shorten a sync. Facts-only rows and a root
   record written once per group shrink each commit, and how far that
   moves the live tail is **unknown** until measured on the queue host.
   If it isn't enough, the next step is a named change at a seam, not part
   of this swap: answer a check-in that changed only its contact time
   before the sync, and keep every session, assignment, start, result and
   cancellation waiting for it.
3. **A stale plan is paid for in check-in latency.** A check-in that needs
   a plan waits for one computation. At 55–76 ms of placement that fits.
   If the waiting set grows until it doesn't, the fix is in the snapshot
   cache and the planner, where the replay will show it. There is no
   timeout, because a timeout turns a slow plan into a later offer.
