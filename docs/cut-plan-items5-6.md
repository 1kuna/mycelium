# Memory and queue core cuts after the planner swap

[Plan items 5–7](plan-magical.md#5-memory-probes-one-sampler-one-containment-path) · [Memory v2](design-memory-v2.md) · [Queue core](design-queue-core.md) · [#2468](https://github.com/1kuna/mycelium/issues/2468) · [#2469](https://github.com/1kuna/mycelium/issues/2469) · [Parked #2625](https://github.com/1kuna/mycelium/pull/2625#issuecomment-7343874192)

The inventory pins `origin/main` at `0bdfb8f989e59b76d1d0b0ce9961f12a32c3df63`.
It budgets **22,685 old production Go lines to retire or replace**, with
**12,830 replacement lines**, for an estimated **9,855 net production and
265 net test lines deleted**. Old spans are measured. Replacement and test
counts are estimates for the specified work. Code moved into the replacement
counts against its budget. Input, output and checkpoint implementations,
the placement engine, and the broader 7b worker rewrite earn no deletion
credit here.

[#2609](https://github.com/1kuna/mycelium/pull/2609) already installed grouped
writes. [#2674](https://github.com/1kuna/mycelium/pull/2674) already installed
`internal/placement`. [#2739](https://github.com/1kuna/mycelium/pull/2739)
already removed ratio, foreign transfer and feedback calibration. The
surviving `memory_estimator.go` writes exact, family and first observations.
`queue_write.go`, `queue_timing.go`, `request_timing.go`,
`queue_credentials.go`, `http_scope_projection.go`, and
`http_scope_response.go` are absent at the pin. Count each as zero.

## Sequence and ownership

| Slice | Old | Replacement | Net prod. | Net tests | Writer | Can run in parallel with |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| A. Retire admission comparison diagnostics | 598 | 0 | −598 | −85 | **GPT now** | L, V and W after agreeing the deletion sites below. A supplies its patch to the queue swap. |
| L. Job and machine lifecycle | 3,752 | 2,100 | −1,652 | −15 | **Opus after Sunday** | S and R once the transaction and row contracts are settled. File-facing integration follows 7a. |
| S. Rows, codecs and startup | 2,432 | 1,050 | −1,382 | −18 | **Opus after Sunday** | V and R after agreeing row keys and view shape. Live-only startup follows the file and evidence handoffs. |
| V. Committed reads, waits and projections | 1,921 | 750 | −1,171 | −25 | **Opus after Sunday** | S and H once committed view, paging and cancellation semantics are fixed. |
| W. Writer and check-in | 1,395 | 780 | −615 | −38 | **Opus after Sunday** | S, V and R against the agreed transaction seam. Needs L's lifecycle operations and the item 4 placement seam for integration. |
| H. HTTP, service and request bounds | 2,711 | 1,470 | −1,241 | −12 | **Opus after Sunday** | V and R after the HTTP and forwarding contracts are fixed. |
| R. Shared queue | 2,483 | 1,850 | −633 | −12 | **Opus after Sunday** | S and H after the commit, read-through and launch-authority seams are fixed. |
| E. Expected peaks and selected-attempt sizing | 2,448 | 1,300 | −1,148 | −25 | **Opus after Sunday** | P and F can build and compare their fixtures after agreeing the per-attempt measurement contract. Policy integration follows the compatibility and platform proof below. |
| P. Pool room, fixed allowances and launch gate | 2,117 | 1,480 | −637 | −20 | **Opus after Sunday** | E and F. Deletions follow negotiated measured coverage and the 7b launch handoff. |
| F. Worker sampling and memory containment | 2,828 | 2,050 | −778 | −15 | **Opus after Sunday** | E and P can qualify against the same fixture inputs. Production cut is part of 7b. |
| **Total** | **22,685** | **12,830** | **−9,855** | **−265** | | |

A and L–R are file ownership within **one queue swap**, as required by
[item 6](design-queue-core.md#swap-gates). They are neither a series of
merges nor a second runnable core. One writer owns the integrated branch.
Start A now as a scoped patch. The swap owner applies each cross-file
unlink in its owner's files and runs the paired proof on the assembled
tree. A cannot pass the deleted-file build by itself. E, P and F are
ownership within the 7b memory cut. Apply their patches together wherever
an old offer/report contract would otherwise have only one end removed.
The queue swap uses the memory policy already on its base and exposes the
single memory-facts boundary for that later cut.

The production span ledger gives each accounted file one owner. Cross-file
edits go to that file's owner. **L** owns `queue.go`, including A's state,
reset, maintenance and snapshot unlinks. **W** owns `queue_checkin.go` and
`placement_adapter.go`, including removal of the A tap and adaptation of
remaining live facts to the view. **V** owns `status_read.go`,
`status_compact.go`, `status_compact_view.go` and `types.go` for the A
projection and row/view boundaries. **P** owns the diagnostic generation
increment in `host_memory.go` and **F** the two monitor-only methods in
`memory_shadow.go`. Remove those three diagnostics in the A
integration, then subtract the already deleted spans from the E/P/F
release ledger. They are charged once to their file owners here. The F
worker seam owns `attempt_protocol.go`, `worker.go`,
`worker_attempts.go` and `worker_custodian.go` when 7b swaps them. The
consumer schema, skill and gate selectors are assembly work. Budget any
new or moved Go in callers and process adapters inside the owning slice,
including edits to extension, authoring, lifecycle, replay and service
callers outside the measured spans.

For L–R the base is 14,694 lines and the design budget is 8,000. The
10,531-line checkpoint on [#2574](https://github.com/1kuna/mycelium/issues/2469#issuecomment-7309682422)
was already over the 10,000 stop line before its process adapters. Reuse a
piece only if the normal binary builds with the corresponding old slice
deleted. Count the required cross-package adapters and the port off
`q.s` in the final result. Where the old package still supplies
`Queue`, `QueueServiceConfig`, `publishedReadIndex` or contact evidence,
those old lines have earned zero deletion. Rebase this ledger once after
7a and the pending item 4/status work. Retake callers and subtract its
landed spans before allocating implementation work.

## Common parity proof

Use the HTTP backend of `internal/myce.TestScenario` and existing
`TestItem4Replay` fixtures with the same requests, clock steps and
independent local DB copies at the pinned parent and candidate. Record
every check-in before sending another. Normalize generated IDs by
submission key only. Compare ordered offers and stops by attempt, session,
machine, devices, reservation/charge, selected start floor, owner/release
fence, expiry, priority and start/stop cause. Include quiet sweeps, stale
reports, restarts, exact release confirmations, refusal status and the
worker receiving the stop. A replay with zero seeded initial offers proves
no offer parity or restart-to-first-offer result.

The [#2625 parked fixtures](https://github.com/1kuna/mycelium/pull/2625#issuecomment-7343874192)
are one-time paired proof inputs. Run their earlier, paired and supplement
cases on the comparison parent before running the candidate. Keep their
case identities and results in the implementation PR. Move only a
missing regression assertion to a named existing test. Main's current
contract includes #2623's unified solo/share/head reservation, and the
intentional planner differences already accepted under MY-71. A pure cut
matches that current contract. For an explicitly authorized policy cut,
identify the one affected field or outcome and compare everything else.

The parked case matrix below says what a trace must show. Compare exact
launch and release as well as the selected offer.

| Parked result | Existing anchor and observable proof |
| --- | --- |
| Rounds 1–2, stop latency, old worker's share reserve, zero-grace delivery, prospective victim with no footprint and member attribution | `TestXPUForecastRequiresMeasuredOverage`, `TestScenario/Memory` and `TestScenarioWorkerMove`. Feed the same fresh/stale report around a reserve crossing. Compare victim, grace at the worker and exact release. Replay the actual previous worker negotiation and share reserve. The same within-expectation load or unsampled prospective victim survives. |
| Round 2, unreachable head and timed backfill against the final release | `TestUnifiedBackfillKeepsHighestRankedRAMTurn`, `TestMemoryPoolReplayBackfill` and `TestScenario/RankPaths`. Advance the fake clock through each release, compare the ranked head on each host, and check that the lower-ranked job uses genuine spare room. |
| Round 3, restart high-water, cold discrete card and unified launch floor | `TestMemoryExpectedRetryKeepsPriorAttemptPeak`, `TestPlacementXPUCardEvidenceRequiresCoveredInput` and `TestMemoryPoolMixedFleetKeepsRunningEnvelope`. Restart before the next sample, preserve high-water and exact group custody, hold the cold card as main does, and compare the unified attempt's launch floor separately from its exclusive offer charge. |
| Round 3, invalid declared size and Resolve | Use the invalid and normal submission/Resolve cases in the paired replay. Invalid negative inputs still fail validation while the previous-release field is accepted. Compare raw field handling and the typed reason as well as the offer. |
| Round 4, CPU beside protected unified CUDA, resident memory counted twice, and mixed-version XPU group recovery | Extend the existing unified backfill / mixed-fleet rows only where uncovered. Use a second cold CPU offer, then a launch with already resident CUDA bytes, then a recovered multi-card attempt with only a partial report. Check no extra cold CPU offer, one charge for the resident bytes, and custody through the exact per-device release. |
| Earlier fixtures, stale/rejected check-in, live peak after loss, non-resumable stop, one exact launch, same-tier starvation guard and large solitary load | `TestItem4Replay`, `TestScenario/{Custody,Production,RankPaths,Memory}` and `TestMemoryExpectedRetryKeepsPriorAttemptPeak`. Preserve peak and release even without a terminal worker result. Compare the large solitary load with the shared path and compare the pressure outcome at the worker. |

Run quick, targeted and full through the local gate slot. Use
`scripts/upgrade-compat.py` for both worker directions and prior-release
open, write and rollback whenever wire or saved state changes. For item 6
also compare route patterns and response shape subject to the intentional
changes below, compare fresh and restored SQLite schemas and PostgreSQL
schema, and build the normal binary with old paths removed. Exercise
[the four queue swap gates](design-queue-core.md#swap-gates) before
handoff. Compare two alternating seeded mixed replay pairs, 150 check-ins
and 15 submits per leg, with a same-disk restart. Item 6 targets p99 below
250 ms check-in and 1 s submit, unchanged or faster time to first offer,
no later or missing offers, N fitting jobs in two check-ins, and below 5%
never-started among stopped attempts. The last ratio needs sufficient
observations. Historical runs in #2469 missed the targets even when
placement matched. The design audit is local. Live qualification and
replay with a production capture belong to the release owner.

## A. Remove the copied memory comparison

Delete the hourly observer and its week aggregator. Remove the
`shadowObservation` local in check-in, both update sites and the Queue
field. Keep the check-in sample and freshness, ordered reports, stop
settings, pool forecast and all current stop logic.

Remove `MemoryAdmissionSnapshot`, its reservation projection,
`memoryAdmissionCapture`, the two capture calls, `LastMemoryAdmission`
and its requeue reset, and the planner RAM-wait tap and side map. Keep
`HostMemoryLedger` and the live owner enumeration. Delete
`HostAdmissions` and the status read, compact and detail copies. Keep
`jobResources`, `Plan.Waiting` and the existing reasons with need and free.
Clear the removed fields in current generated status/schema and
`skills/mycelium/references/waiting.md` where present. The consumer text
reads “For a queued job, read its current wait reason. Host memory shows
the latest observed room.” Remove `last_memory_admission` and aggregate
`admissions` under MY-69. Preserve the three usage measures in MY-52.
Released workers receive the same offer, report and stop shapes.

Use `TestItem4Replay` and `TestScenario/{Admission,Memory,Production,Custody}`.
Replace capture-specific assertions in `memory_admission_test.go` with
the same fixture's cancelled owner and orphan release assertions at
actual offer and status. Keep the exact stopped attempt's outcome.
Budget 110 old test lines and 25 replacement lines (−85), including
retiring the snapshot-only victim-destination and retained-capture
assertions. This is a mechanical deletion once the cross-file unlinks
above are included. [MY-52 and MY-69](DECISIONS.md#current-rulings)

## L–R. Replace the queue core at the existing service seam

| Slice | Current path and replacement | Existing proof and test budget | Intentional behaviour and consumer text |
| --- | --- | --- | --- |
| L | `queue.go` submit, lifecycle, exact result and leave methods use Tx overlays over named job, attempt, claim and file-reference rows. Timed loss/start/give-up/wall time, sleep, leave and reservation expiry use due facts and the group's injected clock. Keep the current file/download verification and exact release before availability. `maintainPass` policy scans belong to committed-view bookkeeping, and transaction-dependent fan-out and dependency closure stay inline on the rows. | `TestQueueMaintenanceClosureRollbackRestart`, `TestWorkerSleepFencesAttemptsAndResumesAcceptedFiles`, `TestScenario/{Submit,Cancel,Leave,Pipeline,SaveAndMove}`. Remove the one-pass object-identity assertion and reduce repeated direct-state fixture plumbing in the closure test (−15). Retain rollback, restart, dependent failure and sibling cancellation. | A deadline due at request time applies without a whole-fleet scan. `myce wait` reads the same job, attempt and timeout contract. [Item 6 timers](design-queue-core.md#timers) |
| S | The store owns the existing row keys, marker, schema, SQLite commits, root fragments and WAL checkpoint lane. Read only the root, machines, planning catalogs and indexed live jobs to make the first offer. Settled rows and keys are point reads or pages. Persist live membership atomically with the job. Decode old `$refs` records on read and reuse the established previous-release open/write rehearsal. Keep durable measurements as facts and skip computed values only after field-level compatibility proof. | `TestJobRecordSharedValuesKeepReadersAndRollback`, `TestRetainedAnswerTransactionRollback`, `TestQueueSQLiteCustodySurvivesUncleanRestart`, `BenchmarkQueueStartupHistory` family. Retire writer-specific compression expectations in `TestJobRecordSharedValuesEncoding` and use remaining rows for old, ordinary and invalid records (−18). | The first offer and running jobs no longer wait on retained history decoding. No consumer syntax change. Report the startup scope in the operations docs. [Item 6 startup](design-queue-core.md#startup-and-history) |
| V | `publishedReadIndex`, decode warmer, detached Queue, duplicate per-job captures and wait trees become an immutable decoded view, a matching plan reason and cold point/paged reads. Wake from successful publication and due timers. Wait registrations still release on cancellation. Drop stored wait explanation history and generate the ledger from exact dated attempt transitions plus the current reason. Keep raw measurements, scope/privacy, stable cursors and logical expiry. | `TestStatusReadPlanningEquivalence`, `TestWaitIndexCancellation`, `TestJobLedgerRetentionAndExpiry`, `TestReadSnapshotKeyedCompletionClearsLiveReference`, `TestRequestHealthAdaptiveReplay`. Fold the two ledger-before-budgeting read cases into the existing cold receipt/detail table while keeping their distinct route inputs (−25). | “Job detail and the ledger show attempt transitions and the current wait reason.” Remove historical wait explanations under item 6. Keep the existing response fields that a consumer reads and compute them from the committed view. Update the waiting reference and status docs. [MY-52](DECISIONS.md#current-rulings) |
| W | Keep one grouped writer and the current report ordering, fences and contact durability. Replace first-touch undo/restage and physical lock with private member overlays and publish only after durable success. Plan off the write turn from committed facts. On apply, check the exact job revision, machine/session, custody, hard caps and current shared pool room using the planner's fit rule. A report that invalidates this worker's plan waits for or is picked up by the matching new plan as specified in the design. Preserve shadow report data and negotiated worker offers. | `TestWriteGroup{UndoesOnlyTheFailedRequest,FailedCommitPublishesNothing,MemberChecksItsOwnStartDeadline,IsOneSharedChange}`, `TestCheckinWALSyncBacklog`, `TestScenario/{Placement,Custody,Restart}`. Retire `TestQueueMutexHoldObservation` with the instrumented lock and use up to 20 lines to extend existing failed-commit/check-in coverage (−38). | A check-in delivers every fitting planned start for its machine within two check-ins. Offers stay ordered by existing rank and fences, with the actual previous-release shape served where negotiated. [MY-56, MY-70 and MY-71](DECISIONS.md#current-rulings) |
| H | Keep route, auth, request-body and client transport contracts. Route writes to the transaction seam and reads to V. Single and batched attempt-file retention use one committed custody view, without a write turn. Compact/page response bounds remain. Keep rejected-request counter and request latency observability at the route seam. Keep the loopback debug boundary. | `TestAttemptFilesHandlerUsesReadLock`, `TestAttemptFilesBatchUsesReadLock`, `TestQueueShutdownInterruptsSocketIO`, `TestRequestBudgetHostileAndDecodedExpansion` and `TestRequestBudgetBatchAndNegotiatedDeadline`. Fold the cached receipt projection setup into the existing batch/receipt test and drop only the replaced adaptive cost bookkeeping assertions (−12). | The same methods, URLs and responses serve submits, waits, worker reports and results. Attempt-file lookups read committed state without queuing behind a writer. No consumer syntax change. [#2700](https://github.com/1kuna/mycelium/pull/2700) |
| R | Move and trim the current shared authority, member, cursor, row replay and snapshot facilities. Keep database-time lease validation while the coordinator row is locked, monotonic handovers, unambiguous durable acknowledgement, catch-up before grants and exact attempt reconciliation. Preserve verified snapshot, prune floor, cutover/rollback, credential format fence and read-through on freshness-sensitive or negative lookups. Keep network and file verification outside local queue locks. | `TestSharedQueueCutoverAndRollbackRehearsal`, `TestSharedQueueMemberRunningHandover`, `TestSharedQueueRowsReplayLostCommitReply`, `TestSharedQueueMemberDelayedControl`, `TestSharedQueuePostgresCrashBetweenSnapshotAndPrune` and `TestSharedQueueCredentialFormatFenceFromPreviousRelease`. Reuse the existing proof client/migration setup across single, member and rollback legs (−12), keeping every fencing and file-bytes assertion. | The same shared-stage and single-queue operations, authority semantics and credentials. No stage advances. [MY-40](design-queue-beyond-one-host.md#how-a-works) |

**Open questions for Opus after Sunday**

- **L.** Which retained custody and dependency operations can apply to named overlay rows once the file package owns verification and references?
- **S.** Which derived fields must survive in the previous release's saved rows, and how cheaply can live membership be rebuilt after a previous-release write?
- **V.** Which plan generation and clock value can back both compact and per-job reasons, including a time-only change, without reviving fleet-sized reads or projection memory?
- **W.** Which planning invalidation and launch evidence lifetime preserve exact ownership while meeting the warmed and first-offer replay targets?
- **H.** Which decode and response caps still bound actual memory once stored projections go, and which old cost paths can go with them?
- **R.** How much can the shared store and service adapter shrink while preserving all current lost-reply, handover, and snapshot/write-back proofs?

Rolling back a queue replacement must preserve committed attempts, contact
evidence, accepted files and current submission IDs. Compare reopen,
subsequent write and reread on both versions. Follow
[MY-40](design-queue-beyond-one-host.md#shortest-path-from-today) when
checking local PostgreSQL. Replica and coordinator safety checks remain
even when the queue runs on one host. Do not retire any format guard by
guessing that the prior release has aged out.

## E. Expected peaks and the attempt's selected charge

One rule consumes the measured sample stream. Its inputs are the exact
attempt and work identity, platform/pool, complete samples, retained
high-water and raises. Keep a bounded 20-clean-run maximum, explicit
floor, and memory-stop raises per the approved design. Keep per-card input
coverage and comparability, exact pending and released custody, the first
observation's source/quality, and the storage learner. A cold input without
a counter is unknown for stops and exclusive where main's supported policy
requires it. Maintain separate offer commitment and launch floor. Status
for a historical attempt uses the selected facts of that attempt. The
current plan can explain a current wait.

The prior reader still recognizes existing row keys and reads current
evidence/selected-charge fields. Preserve old `ratio`/`feedback` rows
for readers that recognize them, live `projection` rows including owner
holds and GPU sharing, and existing running and requeued memory facts
without reinterpretation. The previous release's authored-input path is
the compatibility boundary. [Single-path item 2](single-path.md) says the
plain declarations are read as a first-run floor for one release and then
ignored. #2625's noop route, tailored findings and additional macOS
serialization were draft proposals. Confirm the actual prior-release
contract before shipping, keep valid compatibility inputs and invalid
input validation during the window, and remove `POST /api/jobs/resize`
outright when the new sizing contract ships. The thin CLI already lacks
the command. Existing accepted hard attempt limits and past resize
outcomes remain facts. Preserve `min_*`, explicit `memory_limit_gb`
and independent per-process/sidecar contracts.

Consumer text in [the skill](../skills/mycelium/SKILL.md),
[its submit reference](../skills/mycelium/references/submit.md),
[job specs](jobs.md) and [scheduling](scheduling.md) reads “Use a reasoned
minimum for memory the job requires. The first run starts at its floor.
Later attempts use measured peaks. Use an explicit memory limit to bound
a job.” Update current schema and client types for the rolled-out shape.
Remove tailored errors or legacy aliases with the retired command.
[MY-59, MY-60, MY-63 and MY-69](DECISIONS.md#current-rulings)

Keep `TestItem4EvidenceUpgrade`, `TestMemoryExpectedRetryKeepsPriorAttemptPeak`,
`TestPlacementXPUCardEvidenceRequiresCoveredInput` and
`TestMemoryPoolUnifiedProductionUsesComparableCompletedPeak`. Simplify
the old evidence/charge comparison assertions in
`TestMemoryPoolMixedFleetKeepsRunningEnvelope` to compare observed and
assigned facts on exact attempts, including one previous-release row
(−25). The paired proof carries the one-time migration matrix.

**Opus after Sunday.** Which exact sizing inputs for unified CPU, grouped
XPU and reloads become measured facts while retaining main's pending,
resident and released custody on every parked fixture?

## P. One physical pool calculation and one launch check

Keep physical free RAM/card readings with age and counter quality, plus
per-attempt resident and high-water amounts. Spend one allowance and one
reserve across siblings. Keep the workstation slice and the owner's
4 GiB unified-CUDA reserve. Count CUDA resident bytes once, only actual
pending growth against free RAM, and exact orphan/release custody until
confirmation. Convert measured gates and future offers to the same planner
pool calculation after verifying plan and launch for the same input. A
missing or stale sample stays unknown. Keep older worker negotiation and
its charge model until a qualified counterpart can issue, launch and
recover the same allowed work. Keep the #2623 cold solo and measured/floored
share contract, production protection, XPU group custody, and exact
priority/head waiting. There is no qualified unified fast-stop record in
#2468. Broader unified co-admission remains gated on it.

Retire per-host fixed admission ceilings, measured-budget rebasing and
the legacy estimate-only launch refusals only after the supported
replacement has measured coverage and the previous-release proof. Keep
physical reserve and the explicit workstation slice as policy. Keep live
owner-peak/lapse facts and the current launch fences. Keep loss/retry,
authorization and launch deadline checks independent of memory. The
operations and status text reads “Memory room is the latest qualified
physical reading, after reserve and committed growth. The workstation's
configured slice still applies.” Drop `rebase-memory` and retired budget
flags, related JSON/schema and status hints in the qualified cut, and
refresh the skill's waiting guidance. [MY-56, MY-60, MY-63 and MY-70](DECISIONS.md#current-rulings)

Use `TestHostMemoryAllowanceCountsResidentAttempt`,
`TestMeasuredHostMemoryZeroIsExhaustedNotUncapped`,
`TestLaunchCapacityExactReleaseAndCallerDeadlines`, and
`TestMeasuredDarwinColdAttemptsKeepExactRAMCustody`. Replace the ledger
implementation-specific assertions in
`TestHostMemoryLedgerMeasuredShiftNeverPauses` with its same release and
stop outcomes and simplify redundant room plumbing (−20). Keep zero-room,
older-worker, no-premature-release and workstation coverage.

**Opus after Sunday.** What qualified sample and launch evidence
makes the last legacy RAM gate and measured-allowance path redundant
without admitting a second cold CPU job or losing grouped release custody?

## F. Worker sampler and containment in item 7b

Use the existing OS readers underneath one sampler that emits a coherent
physical-pool sample and attempt footprints. Linux CPU counts cgroup
`anon + shmem + kernel`. Discrete GPU additionally measures per-card
memory and any driver system memory outside the cgroup, by selected device
identity. Unified CUDA counts distinct cgroup and attributable device
resident bytes once. Darwin uses process-tree physical footprint. Preserve
a missing counter as missing, keep per-device peaks through worker and
queue restart, and keep event/peak evidence for whichever path ends a
run. Remove the worker's two sets of accounting only when one sampling
result reproduces the live offer, launch and stop facts. The legacy shadow
wire name currently carries primary data.

Use item 7b's one exact-attempt worker path for reporting and stopping.
Keep native launch/stop/adopt isolation and the Linux cgroup fail-closed
attach, explicit limits, OOM classification and process-tree receipt.
On an uncontained pool the approved reserve crossing and over-E condition
use MY-59's at-once stop and confirm actual release. Ordinary owner yield,
graceful moves and accepted saves keep their existing checkpoint semantics.
Never turn a zero-grace memory stop into a save grace. Where the fast stop
is unqualified keep the currently shipped policy. Do not enable new
lending off a proxy or a gate elapsed on another platform.

The consumer skill and [native isolation](native-isolation.md) explain
that jobs can be moved or stopped and should save progress. Status
describes the new live footprint and measured room fields after the wire
window. Preserve old negotiated names and offer shape for released
workers through that window. [MY-23, MY-56, MY-59 and MY-60](DECISIONS.md#current-rulings)

Use `TestMemoryCeilingAttachFailureNeverRunsPayload`,
`TestMemoryCeilingLinuxIntegration`, `TestXPUForecastRequiresMeasuredOverage`,
`TestScenarioWorkerMoveOwnerReturn`, `TestScenarioWorkerLaunchRefusalReleases`
and `TestScenarioWorkerRestartAdoptsAttempt`. Reuse the existing launch
setup in `TestMemoryCeilingFinalLiveRAMGate` for the one launch route,
removing old-specific guard setup and assertions while keeping the
shrinking physical headroom row (−15). Existing isolation invariants and
pressure victims remain asserted.

**Opus after Sunday.** Can one coherent per-pool sample and exact worker
stop recover enough memory in time for unified CUDA while preserving the
approved reserve and release semantics?

## Dependencies on 7a and 7b

- **A and L–R can ship before 7b.** Item 6 requires the completed 7a
  deletion pass and the item 4 pure projection and fit seam.
  Live-only startup still has concrete callers of
  `collectDurableFileReferences`, `verifyBundleFiles`,
  `mayReadLegacyCheckpoint`, `noteEvidenceRecord` and
  `loadExpiredLearning`. Rehome file custody in the committed file
  package and replace the history scan with durable evidence rows through
  the existing writer first. Preserve legacy first-resume reads until
  #2470's migration proof. Item 6 can read the same memory facts and keep
  the existing estimator on this boundary.
- **F and the live parts of P require 7b.** Sampling, final physical launch
  checks, PID/cgroup ownership, kill receipt and exact release are
  worker-side. A queue-only swap would remove readers the worker still
  depends on or remove the launch check while the queue still consumes
  its refusals. Initial probes and cases can be designed now, and 7b
  removes worker files only with that one launch/report/move path.
- **E's authoring and policy switch travels with the last affected
  platform's P/F proof.** Removing only syntax before the current charge
  stops influencing offers can change admission. Work identity, clean
  peaks and storage recording can be ported as facts before 7b. Credit
  the old E files when their compatibility callers have gone. Retain
  current default behavior for older workers throughout the supported
  window. Shipping each memory change still needs the per-platform
  qualification in #2468 and the measured-fit/qualified-lending results.
- These counts cover the named item 5 and 6 paths. The full 7b worker port,
  7a custody deletion and item 4 status/fit work are prerequisites with
  distinct budgets. The 2,050 F lines plus the existing physical probe
  facades do not establish the design's roughly 2,500-line sampler and
  containment target. The worker owner measures just that boundary after
  7b rather than removing low-level readers to meet an estimate.

## Production line inventory

The [pinned audit appendix](https://github.com/1kuna/mycelium/blob/76ed28ca9/docs/cut-plan-items5-6.md#production-line-inventory) records the measured spans, type-checked callers and per-platform counts. Check declarations against current main before cutting.

### Boundary callers and surviving probes

| File | File lines | Disposition at the seam |
| --- | ---: | --- |
| `internal/cli/host.go` | 154 | Operator control, then retire old memory actions |
| `attempt_protocol.go` | 216 | Exact worker report or control |
| `attempt_stop.go` | 119 | Exact worker report or control |
| `attempt_stop_observation.go` | 56 | Exact worker report or control |
| `device_groups.go` | 105 | Planner, exact launch and facts |
| `evidence_budget.go` | 515 | Durable evidence |
| `external_memory.go` | 286 | Measured probe or reader |
| `external_memory_probe.go` | 134 | Measured probe or reader |
| `fleet_start.go` | 302 | Planner, exact launch and facts |
| `gpu_host_memory.go` | 187 | Measured probe or reader |
| `gpu_memory.go` | 332 | Measured probe or reader |
| `history_retention.go` | 351 | Durable evidence |
| `host_launch.go` | 506 | Planner, exact launch and facts |
| `host_maintenance.go` | 691 | Operator control, then retire old memory actions |
| `job_ledger.go` | 447 | Committed view |
| `launch_refusal.go` | 98 | Planner, exact launch and facts |
| `placement_adapter.go` | 1,438 | Planner, exact launch and facts |
| `process_memory_darwin.go` | 163 | Measured probe or reader |
| `process_memory_growth.go` | 34 | Measured probe or reader |
| `process_memory_libproc.go` | 18 | Measured probe or reader |
| `process_memory_libproc_darwin.go` | 161 | Measured probe or reader |
| `process_memory_other.go` | 19 | Measured probe or reader |
| `process_memory_owned.go` | 87 | Measured probe or reader |
| `profile_target.go` | 482 | Planner, exact launch and facts |
| `rank_reclaim.go` | 50 | Planner, exact launch and facts |
| `schedule.go` | 78 | Planner, exact launch and facts |
| `shared_host.go` | 260 | Planner, exact launch and facts |
| `status_compact.go` | 601 | Committed view |
| `status_compact_view.go` | 409 | Committed view |
| `status_read.go` | 968 | Committed view |
| `submission_advice.go` | 170 | Committed view |
| `types.go` | 1,058 | Existing caller |
| `worker.go` | 1,890 | Exact worker report or control |
| `worker_attempts.go` | 1,758 | Exact worker report or control |
| `worker_custodian.go` | 962 | Exact worker report or control |
| `xe_memory.go` | 61 | Measured probe or reader |
| `xe_memory_linux.go` | 78 | Measured probe or reader |
| `xe_memory_other.go` | 12 | Measured probe or reader |

### Fields at the cut boundary

| Field, record or consumer | Disposition and owner |
| --- | --- |
| `LastMemoryAdmission`, `MemoryAdmissionCapture` state, `memoryLedgerGeneration`, `Plan.RAMWaits`; `Snapshot.Admissions`, `statusAdmissions` | A removes the producers. L unlinks its Queue fields and calls, W removes check-in and adapter taps, V removes status projections, P drops the generation increment. Keep live ledger calculations. |
| `MemoryShadow`, `MemoryShadowSettings`, `HostRAMGate`, `hostRAMGateSeen` and attempt sampling fields | F/P consume the measured report/attempt path. During the previous-release window keep the exact existing check-in and worker header/age/session negotiation. Diagnostic methods in `memory_shadow.go` have no remaining callers after A and leave at its integration. |
| `MemoryEnvelope`, `MemoryFallback`, `HostMemoryCharge`, `HostMemoryOverrideGB`, `JobLedgerEntry.Resize` | Keep the exact old selected attempt charge, release information and explicit limits as facts. New attempts use the E output. L/H carry the existing resize endpoint until the E release, then delete the route. Historical resize entries remain readable. |
| `ResourceNeeds`, `Spec.SizeHint`, workload/profiles, extension and execution member sizes | E owns authoring retirement and per-caller lowering changes. Remove only the approved sizing inputs after the window. Hard min/limit, other subsystems’ execution constraints and persisted job duties retain their contracts. |
| `state`, `Queue`, `queueRecords`, `publishedReadIndex`, `QueueServiceConfig`, `contactEvidence` | L/S/V/W/H own the old declarations and each port to facts, immutable view, Tx and service. R receives the same persisted row protocol. A compile with all designated old files removed must find no live path back through any of these. |
| File custody, evidence scans and projected Job fields | S/L adopt the [fact and computed field inventory](queue-core-job-fields.md). 7a owns file verification and references. Authoritative memory/evidence rows seed learning without opening historical jobs. Keep the old reader for previous-release rows. |
| `scripts/release-replay*.go.txt`, `scripts/upgrade-compat.py`, clients and schemas | These entry points sit outside ordinary root-package static references. W moves replay to the route seam, H/V check current routes and status shape, S/R prove rollback and persisted record compatibility. Audit the generated job schema and Python/CLI request and response names in the consumer slice. |

### Recheck on the current tree

Check out the pinned commit. Run `go list -compiled -test ./...` for
Darwin arm64 with cgo on and off, and Linux amd64 and arm64 with cgo off.
Repeat for the Darwin and Linux gate builds with `-tags=myce_test`. Load
those root-module packages with `golang.org/x/tools/go/packages` and
`NeedSyntax | NeedTypes | NeedTypesInfo | NeedCompiledGoFiles`, with tests
enabled. Group `TypesInfo.Uses` by the referenced object's declaration file,
line and name. Use `FileSet.Position` for both positions, union the six
sets and de-duplicate reference positions from test variants. A method's
receiver in the table distinguishes its declaration from same-name
methods. For an individual check, run `gopls references` on the declaration
identifier, for example `internal/myce/memory_shadow_queue.go:47:17`
with the corresponding target and build flags. The function line count
is the AST declaration start to end, inclusive. File spans use physical
lines and include surrounding text explicitly listed in the span ledger.

The direct-reference column excludes interface dispatch. These are the
edges to preserve or remove with their old implementations:

- `queue_persistence.go:657` defines `queueRecordRows`. Its loop calls
  `Next`, `Scan`, `Err` and `Close` on the startup reader; S routes the
  same reads through the new store's startup scan and pages.
- API `Handler`, `measureRequests` and `requestMux` dispatch
  `ServeHTTP`, and `requestResponse` wraps `http.ResponseWriter`.
  `sharedQueueMember.ServeHTTP` is the member router through
  `queue_service_shared.go`. H/R retain the handler, unwrapper and
  streaming contracts. Application errors still flow through Go's
  `error` interface, including `HTTPError`, `admissionError` and
  `queueWriteError`.
- The reader's `discardReadJSON` and `readSubmissionJob`
  `UnmarshalJSON` implementations run via `encoding/json`; V replaces
  their retained projection workaround with the decoded view. S keeps
  the old settled-record decoder. The old record deadline heap and
  due rows use `container/heap` methods; L/S replace the former indexes
  with clocked, fenced due facts.
- Lock operations travel through `sync.Locker` and the read-lock
  interfaces in `queue_http_request.go`. The attempt-file read path
  crosses those interfaces. W removes the old lock after all consumers
  are on committed reads or bounded writes. The injected `Clock` also
  dispatches dynamically, including `read_snapshot.go`'s committed read
  clock. The view and transaction clock retain those duties.
- Worker measurements go through OS-specific and injectable interfaces.
  F keeps the physical probe results and exact stop/launch/adopt
  contracts under the one sampler. Protocol and JSON fields have wire
  consumers even when a Go type has few direct callers.

The union covers supported Darwin and Linux builds and this root module's
test variants. The nested queue qualification module, generated script
templates and external consumers are outside that Go package graph.
Their wire/SQL checks belong to the corresponding slice gates above.

### Existing probe evidence

The #2468 notes report Linux CPU cgroup containment and discrete XPU
per-card residency, driver RAM accounting outside the cgroup, and
measured kill/reclaim. #2584 established dedicated macOS cold custody
and the solitary native guard. On unified CUDA, the bounded 1 GiB sample
recovered at least 80% about 114 ms after SIGKILL. The reported 5.2 s
detection path at 8.06 GiB/s would require about 42 GiB before reclaim.
This is enough to retain #2623's measured/floored sharing boundary while
the release owner qualifies representative unified detection and reclaim.
[#2468 measurements and next steps](https://github.com/1kuna/mycelium/issues/2468#issuecomment-7336046533)
