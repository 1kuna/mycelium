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

These are physical lines at the pin, including comments, whitespace and
imports. “All” charges the complete old file. A surviving reader or
transport moved out of it is included in the replacement budget. The
file count for a boundary reader is shown separately with zero gross credit.

### A. Comparison diagnostics

| File | File lines | Old spans | Gross |
| --- | ---: | --- | ---: |
| `memory_shadow_queue.go` | 373 | all | 373 |
| `memory_admission.go` | 243 | 4-5,8,12-39,112-243 | 163 |
| `resource_basis.go` | 145 | 6-7,24-33,111-145 | 47 |
| `reservation.go` | 416 | 323 | 1 |
| `internal/placement/plan.go` | 177 | 16 | 1 |
| `internal/placement/place.go` | 1,086 | 229-237,419,658-660 | 13 |
| **A subtotal** | | | **598** |

### L. Lifecycle and policy operations

| File | File lines | Old spans | Gross |
| --- | ---: | --- | ---: |
| `queue.go` | 2,994 | all | 2,994 |
| `queue_contact.go` | 418 | all | 418 |
| `queue_sleep.go` | 88 | all | 88 |
| `queue_shutdown.go` | 122 | all | 122 |
| `maintenance_relations.go` | 130 | all | 130 |
| **L subtotal** | | | **3,752** |

### S. Rows and startup

| File | File lines | Old spans | Gross |
| --- | ---: | --- | ---: |
| `queue_persistence.go` | 824 | all | 824 |
| `queue_persistence_read.go` | 152 | all | 152 |
| `queue_catalog.go` | 140 | all | 140 |
| `queue_records.go` | 493 | all | 493 |
| `queue_wal_checkpoint.go` | 122 | all | 122 |
| `queue_cold_records.go` | 108 | all | 108 |
| `queue_startup.go` | 39 | all | 39 |
| `queue_startup_readahead_linux.go` | 87 | all | 87 |
| `queue_startup_readahead_other.go` | 5 | all | 5 |
| `queue_roots.go` | 18 | all | 18 |
| `state_format.go` | 99 | all | 99 |
| `job_record_codec.go` | 345 | all | 345 |
| **S subtotal** | | | **2,432** |

### V. Committed reads and projections

| File | File lines | Old spans | Gross |
| --- | ---: | --- | ---: |
| `read_snapshot.go` | 1,272 | all | 1,272 |
| `wait_index.go` | 304 | all | 304 |
| `request_projection.go` | 142 | all | 142 |
| `request_health.go` | 203 | all | 203 |
| **V subtotal** | | | **1,921** |

### W. Writer and check-in

| File | File lines | Old spans | Gross |
| --- | ---: | --- | ---: |
| `queue_checkin.go` | 570 | all | 570 |
| `queue_writer.go` | 513 | all | 513 |
| `queue_mutex.go` | 212 | all | 212 |
| `planner_snapshot.go` | 61 | all | 61 |
| `queue_devices.go` | 39 | all | 39 |
| **W subtotal** | | | **1,395** |

### H. API and service

| File | File lines | Old spans | Gross |
| --- | ---: | --- | ---: |
| `http.go` | 1,424 | all | 1,424 |
| `http_scope.go` | 29 | all | 29 |
| `queue_http_request.go` | 258 | all | 258 |
| `queue_debug.go` | 54 | all | 54 |
| `queue_service.go` | 237 | all | 237 |
| `request_budget.go` | 577 | all | 577 |
| `request_memory_linux.go` | 127 | all | 127 |
| `request_memory_other.go` | 5 | all | 5 |
| **H subtotal** | | | **2,711** |

### R. Shared queue

| File | File lines | Old spans | Gross |
| --- | ---: | --- | ---: |
| `shared_queue_cutover.go` | 503 | all | 503 |
| `shared_queue_member.go` | 791 | all | 791 |
| `shared_queue_postgres.go` | 366 | all | 366 |
| `shared_queue_rows.go` | 331 | all | 331 |
| `shared_queue_snapshot.go` | 341 | all | 341 |
| `shared_queue_credential_format.go` | 32 | all | 32 |
| `queue_service_shared.go` | 119 | all | 119 |
| **R subtotal** | | | **2,483** |

### E. Sizing and evidence

| File | File lines | Old spans | Gross |
| --- | ---: | --- | ---: |
| `memory_envelope.go` | 413 | all | 413 |
| `memory_estimator.go` | 148 | all | 148 |
| `memory_evidence.go` | 360 | all | 360 |
| `memory_expected.go` | 486 | all | 486 |
| `memory_learning.go` | 109 | all | 109 |
| `memory_observation_identity.go` | 18 | all | 18 |
| `memory_planning.go` | 52 | all | 52 |
| `memory_pools.go` | 702 | all | 702 |
| `memory_pressure.go` | 63 | all | 63 |
| `job_resize.go` | 97 | all | 97 |
| **E subtotal** | | | **2,448** |

### P. Physical pools and launch

| File | File lines | Old spans | Gross |
| --- | ---: | --- | ---: |
| `host_memory.go` | 386 | all | 386 |
| `host_memory_budget.go` | 79 | all | 79 |
| `host_memory_rebase.go` | 217 | all | 217 |
| `host_ram_gate_wire.go` | 71 | all | 71 |
| `idle_admission.go` | 53 | all | 53 |
| `launch_capacity.go` | 169 | all | 169 |
| `measured_host_memory.go` | 128 | all | 128 |
| `measured_ram.go` | 148 | all | 148 |
| `measured_card.go` | 103 | all | 103 |
| `memory_owners.go` | 261 | all | 261 |
| `memory_room.go` | 195 | all | 195 |
| `production_admission.go` | 258 | all | 258 |
| `unified_cuda_admission.go` | 49 | all | 49 |
| **P subtotal** | | | **2,117** |

### F. Sampling and containment

| File | File lines | Old spans | Gross |
| --- | ---: | --- | ---: |
| `attempt_memory.go` | 913 | all | 913 |
| `memory_ceiling.go` | 792 | all | 792 |
| `memory_shadow.go` | 239 | all | 239 |
| `memory_shadow_worker.go` | 363 | all | 363 |
| `memory_stop.go` | 14 | all | 14 |
| `memory_stop_worker.go` | 229 | all | 229 |
| `worker_memory_refusal.go` | 150 | all | 150 |
| `device_memory_sampling.go` | 77 | all | 77 |
| `dev_memory_guard.go` | 51 | all | 51 |
| **F subtotal** | | | **2,828** |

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

### Go declaration references

Each row gives the original declaration line and its inclusive Go AST span,
then every typed production reference to that object, including calls in the
same file and method values. A single dot denotes that file. Bare filenames
are in `internal/myce`. Test references are deduplicated to file names.
A dash means zero direct references in the build union. Each rightmost cell
gives the replacement for that row’s callers, elaborated in the owning
slice; internal calls below a deleted function disappear with their caller.
The ledger also includes the important type declarations where they establish
a row, protocol or state boundary. Interface dispatch is described after the
tables. Platform primitives and boundary declarations receive zero cut credit
unless a production span above assigns it.

<details>
<summary>internal/cli/host.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `14 CLI.host` | 131 | `internal/cli/main.go:138` | — | Operator control, then retire old memory actions |
| `149 hostStatusError` | 6 | `.:138` | — | Operator control, then retire old memory actions |

</details>

<details>
<summary>attempt_memory.go (F)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `17 attemptMemorySamplePeriod` | 1 | `.:393,398,413,432,452,463,825`, `attempt_resources.go:298,390`, `cpu_demand.go:144,216`, `gpu_host_memory.go:149,154,167`, `gpu_telemetry_broker.go:18`, `memory_shadow_worker.go:197`, `memory_stop_worker.go:30,65,69,76,93,105,115,117,159,173`, `payload_disk_pressure.go:113`, `process_memory_darwin.go:32`, `process_memory_libproc_darwin.go:77`, `xe_activity_linux.go:79` | — | Measured attempt facts |
| `19 *memoryAttempt.peak` | 52 | `.:391,406,450,639`, `native_group.go:816`, `worker.go:991` | — | Measured attempt facts |
| `72 *memoryAttempt.hostAvailable` | 8 | `.:63`, `worker.go:979` | — | Measured attempt facts |
| `81 memoryCounters` | 10 | `.:39,56`, `attempt_resources.go:146`, `gpu_host_memory.go:102`, `memory_ceiling.go:334` | `memory_ceiling_test.go` | Measured attempt facts |
| `94 sampledMemoryPeak` | 45 | `.:299,427,450,456,459,722,760,773,784`, `memory_envelope.go:144` | — | Measured attempt facts |
| `140 *memoryAttempt.processIDs` | 28 | `.:161,441`, `fault_evidence.go:173` | — | Measured attempt facts |
| `170 processMemoryProbe` | 12 | `process_group_resident.go:6`, `process_memory_darwin.go:15,16`, `process_memory_other.go:14`, `process_memory_owned.go:81,85`, `worker.go:120`, `worker_probes.go:23,41,42`, `worker_probes_fake.go:60,61` | `hermetic_probes_test.go` | Measured attempt facts |
| `183 processGroupResident` | 20 | `process_memory_darwin.go:42` | — | Measured attempt facts |
| `209 attemptMemorySampleSink` | 1 | `.:211,358,663` | — | Measured attempt facts |
| `211 Worker.observeProcessMemoryWith` | 117 | `.:362` | — | Measured attempt facts |
| `333 withExitMaxRSS` | 13 | `worker.go:1443` | — | Measured attempt facts |
| `350 Worker.observeAttemptMemory` | 3 | `native_group.go:365`, `worker.go:1403` | — | Measured attempt facts |
| `354 Worker.observeAttemptMemoryEvery` | 3 | `.:351` | — | Measured attempt facts |
| `358 Worker.observeAttemptMemoryWith` | 114 | `.:355` | — | Measured attempt facts |
| `474 errAttemptMemoryPending` | 1 | `.:558,600,770,813,887` | — | Measured attempt facts |
| `475 errAttemptMemoryUnsupported` | 1 | `.:502,507,515,520,527,541,603,801,810,860,867`, `gpu_host_memory.go:146,159,168` | — | Measured attempt facts |
| `476 errDeviceMemoryNotReported` | 1 | `.:556,606,752,754,763` | — | Measured attempt facts |
| `477 errAttemptDRMRead` | 1 | `.:752,878,883` | — | Measured attempt facts |
| `481 deviceMemoryNoSample` | 1 | `.:671,683,776,777`, `memory_envelope.go:319` | — | Measured attempt facts |
| `482 deviceMemoryUnsupported` | 1 | `.:771,772,773`, `memory_envelope.go:319` | — | Measured attempt facts |
| `483 deviceMemoryInventory` | 1 | `.:720,721,722`, `memory_envelope.go:319` | — | Measured attempt facts |
| `484 deviceMemoryDRMRead` | 1 | `.:753`, `memory_envelope.go:319` | — | Measured attempt facts |
| `485 deviceMemoryDRMCounter` | 1 | `.:755`, `memory_envelope.go:319` | — | Measured attempt facts |
| `486 deviceMemoryTimeout` | 1 | `.:459`, `memory_envelope.go:319` | — | Measured attempt facts |
| `487 deviceMemoryNoCgroup` | 1 | `.:365`, `memory_envelope.go:319` | — | Measured attempt facts |
| `488 deviceMemoryNotReported` | 1 | `.:765,766`, `memory_envelope.go:319` | — | Measured attempt facts |
| `489 deviceMemoryShared` | 1 | `memory_envelope.go:319` | — | Measured attempt facts |
| `493 deviceHostDeltaSource` | 1 | `memory_envelope.go:285` | — | Measured attempt facts |
| `495 deviceFootprintSource` | 1 | `.:334`, `memory_envelope.go:285` | — | Measured attempt facts |
| `496 ownedFootprintSource` | 1 | `.:294,334`, `memory_envelope.go:298,299`, `memory_evidence.go:73` | — | Measured attempt facts |
| `500 Worker.attemptDeviceMemoryReading` | 9 | `.:743` | — | Measured attempt facts |
| `512 cudaAttemptMemoryReading` | 54 | `.:815` | — | Measured attempt facts |
| `567 drmClientMemory` | 43 | `.:885` | — | Measured attempt facts |
| `611 drmMemoryGB` | 22 | `.:586,591` | — | Measured attempt facts |
| `638 *memoryAttempt.currentHostMemory` | 16 | `worker_attempts.go:800`, `worker_custodian.go:774,776` | — | Measured attempt facts |
| `655 deviceMemoryResult` | 5 | `.:437,663,664,686` | — | Measured attempt facts |
| `663 Worker.observeDeviceMemoryWith` | 131 | `.:439` | — | Measured attempt facts |
| `795 cudaAttemptDeviceMemory` | 22 | `accelerator_backend.go:63` | — | Measured attempt facts |
| `818 queryCUDAAttemptMemory` | 10 | `.:805` | — | Measured attempt facts |
| `828 xpuAttemptDeviceMemory` | 7 | `accelerator_backend.go:74` | — | Measured attempt facts |
| `836 xpuDeviceSample` | 4 | `.:733,857,863,870,873` | — | Measured attempt facts |
| `841 xpuAttemptDeviceSample` | 13 | `.:829` | — | Measured attempt facts |
| `857 xpuAttemptCardSamples` | 54 | `.:734,842` | — | Measured attempt facts |
| `912 deviceUnifiedResidentSource` | 1 | `memory_envelope.go:285` | — | Measured attempt facts |
| `913 deviceUnifiedUncertain` | 1 | `memory_envelope.go:319` | — | Measured attempt facts |

</details>

<details>
<summary>attempt_protocol.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `15 normalizeAttemptCheckin` | 17 | `queue_checkin.go:63` | — | Exact worker report or control |
| `33 Worker.checkin` | 129 | `worker_attempts.go:1515` | `checkin_fixture_test.go`, `device_groups_test.go` | Exact worker report or control |
| `164 workerAttemptReply` | 40 | `.:123` | `attempt_protocol_test.go` | Exact worker report or control |
| `214 attemptOffer` | 3 | `machine_placement.go:400`, `placement_adapter.go:1288`, `queue_checkin.go:498` | — | Exact worker report or control |

</details>

<details>
<summary>attempt_stop.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `19 commandStopTimeline` | 18 | `native_group.go:496`, `worker.go:1511` | — | Exact worker report or control |
| `38 stopTimeline` | 20 | `attempt_history.go:59`, `queue.go:1819,1922` | — | Exact worker report or control |
| `61 mergeStopTimeline` | 22 | `attempt_history.go:106`, `.:91` | — | Exact worker report or control |
| `84 retainAttemptStopTimeline` | 12 | `queue.go:1863,1922` | — | Exact worker report or control |
| `98 stopTimelineWireInput` | 22 | `.:102,112`, `http.go:929,932` | — | Exact worker report or control |

</details>

<details>
<summary>attempt_stop_observation.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `19 *Queue.attemptStopObservation` | 38 | `attempt_history.go:96` | — | Exact worker report or control |

</details>

<details>
<summary>dev_memory_guard.go (F)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `14 devMemoryGuardPath` | 1 | `dev.go:163`, `worker_attempts.go:118` | — | Qualified stop and containment |
| `16 lockDevMemory` | 36 | `dev.go:163`, `worker_attempts.go:134` | — | Measured attempt facts |

</details>

<details>
<summary>device_groups.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `16 localStaleDeviceGroups` | 8 | `.:85` | — | Planner, exact launch and facts |
| `27 staleDeviceGroups` | 39 | `.:22` | `device_groups_test.go` | Planner, exact launch and facts |
| `67 deviceGroupAccount` | 11 | `.:32` | — | Planner, exact launch and facts |
| `79 Worker.reportDeviceGroups` | 14 | `attempt_protocol.go:34` | — | Planner, exact launch and facts |
| `94 deviceGroupFinding` | 12 | `host_maintenance.go:338` | — | Planner, exact launch and facts |

</details>

<details>
<summary>device_memory_sampling.go (F)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `9 DeviceMemorySampling` | 16 | `.:27,64`, `memory_envelope.go:25` | — | Measured attempt facts |
| `26 deviceSampling` | 6 | `attempt_memory.go:675`, `.:33,40,64` | — | Measured attempt facts |
| `33 *deviceSampling.fail` | 6 | `attempt_memory.go:683,720,757,765,771,776`, `.:45,51,71,73` | — | Measured attempt facts |
| `40 *deviceSampling.observe` | 23 | `attempt_memory.go:782` | — | Measured attempt facts |
| `64 deviceSampling.finish` | 14 | `attempt_memory.go:685` | — | Measured attempt facts |

</details>

<details>
<summary>evidence_budget.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `112 SetQueueHostMemorySource` | 3 | — | `cmd/myce/host_testmain_test.go` | Durable evidence |
| `137 evidenceBudget` | 6 | `diagnostic_budget.go:55`, `.:202,436` | — | Durable evidence |
| `146 *Queue.enqueueEvidence` | 9 | `.:161,267,361,369`, `queue_records.go:114`, `usage.go:222` | — | Durable evidence |
| `155 *Queue.noteEvidenceRecord` | 9 | `queue_persistence.go:424`, `usage.go:225` | — | Durable evidence |
| `165 *Queue.replaceEvidenceBytes` | 4 | `.:159`, `queue_persistence.go:196`, `usage.go:220` | — | Durable evidence |
| `169 *Queue.evidencePressure` | 8 | `.:184,214`, `idle_storage.go:112` | — | Durable evidence |
| `178 *Queue.maintainEvidence` | 229 | `queue.go:1598` | `queue_fixtures_test.go`, `queue_writer_test.go` | Durable evidence |
| `411 compactRedundantAttemptEvidence` | 14 | `.:306` | — | Durable evidence |
| `442 compactExternalEvidence` | 21 | `.:330` | — | Durable evidence |
| `465 mergeExternalMemoryBucket` | 48 | `.:456,474,480` | — | Durable evidence |

</details>

<details>
<summary>external_memory.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `65 ExternalMemoryWindow.Summary` | 6 | — | — | Measured probe or reader |
| `82 externalBinUpper` | 6 | `evidence_budget.go:497`, `.:206` | — | Measured probe or reader |
| `88 *Queue.recordExternalMemory` | 79 | `queue_checkin.go:351` | `measured_host_memory_test.go`, `memory_room_test.go`, `shared_host_test.go` | Measured probe or reader |
| `169 *externalMemoryBucket.observeIdle` | 19 | `.:162`, `host_memory_rebase.go:181` | — | Measured probe or reader |
| `188 *externalMemoryRing.window` | 58 | `.:252,262`, `host_memory.go:74` | — | Measured probe or reader |
| `246 *Queue.externalMemoryStatus` | 20 | `host_maintenance.go:270`, `measured_host_memory.go:68`, `shared_host.go:165`, `status_view.go:494` | — | Measured probe or reader |
| `267 *externalMemoryRing.quiescentRing` | 9 | `.:260`, `host_memory.go:73` | — | Measured probe or reader |
| `279 externalBucketSpan` | 3 | `evidence_budget.go:448`, `.:125,284` | — | Measured probe or reader |
| `283 externalBucketIndex` | 4 | `evidence_budget.go:455`, `.:127`, `host_memory_rebase.go:193` | — | Measured probe or reader |

</details>

<details>
<summary>external_memory_probe.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `17 workerTreeRSS` | 4 | `.:90`, `host_telemetry_capture.go:214` | — | Measured probe or reader |
| `23 ownedTreeRSS` | 56 | `.:18`, `process_memory_owned.go:77` | — | Measured probe or reader |
| `82 currentWorkerRSS` | 10 | `.:80` | — | Measured probe or reader |
| `93 Worker.hostMemoryObservation` | 28 | `worker_attempts.go:145` | — | Measured probe or reader |
| `124 Worker.sampleHostMemory` | 11 | `engine.go:125`, `shared_host.go:241`, `worker.go:1886`, `worker_attempts.go:136` | — | Measured probe or reader |

</details>

<details>
<summary>fleet_start.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `267 *Queue.fleetStartAdmissionReason` | 36 | `.:107,174,184` | — | Planner, exact launch and facts |

</details>

<details>
<summary>gpu_host_memory.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `36 *AttemptMemoryPeak.gpuHostPeakGB` | 13 | `memory_envelope.go:279,376` | — | Measured probe or reader |
| `60 memoryPSITotal` | 14 | `.:116` | — | Measured probe or reader |
| `75 readGPUHostState` | 47 | `process_memory_owned.go:86` | — | Measured probe or reader |
| `123 validateGPUTelemetryHelper` | 6 | `.:145` | — | Measured probe or reader |
| `144 readGPUTelemetrySnapshot` | 20 | `device_telemetry.go:91` | — | Measured probe or reader |
| `165 decodeGPUTelemetrySnapshot` | 7 | `.:162` | — | Measured probe or reader |

</details>

<details>
<summary>gpu_memory.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `24 NewMemorySource` | 3 | `worker.go:1748` | — | Measured probe or reader |
| `31 NewMemorySourceWithMode` | 7 | `.:25` | — | Measured probe or reader |
| `39 newMemorySource` | 65 | `.:32,224` | — | Measured probe or reader |
| `107 hostAvailableMemory` | 21 | `.:89,284`, `request_budget.go:60` | — | Measured probe or reader |
| `129 parseMemAvailable` | 17 | `attempt_memory.go:77`, `gpu_host_memory.go:80`, `.:117`, `host_telemetry_capture.go:294`, `queue_startup_readahead_linux.go:36` | — | Measured probe or reader |
| `151 parseVMStat` | 37 | `.:123`, `process_memory_darwin.go:63` | — | Measured probe or reader |
| `189 validMemoryValue` | 3 | `adaptive_probe.go:22,23,24`, `application_progress.go:46`, `attempt_liveness.go:55`, `attempt_liveness_worker.go:108`, `attempt_memory.go:114,540`, `attempt_resources.go:102,528,534,543,557`, `availability.go:207,383`, `cpu_demand.go:106,152`, `device_recovery.go:151`, `device_telemetry.go:25,26,61,144,156`, `engine.go:210,243`, `evidence_budget.go:122`, `execution.go:80,86,317`, `extension_composition.go:71`, `extension_files.go:283`, `extensions.go:98,163,214`, `external_memory_probe.go:98,103`, `fairness.go:125`, `gpu_host_memory.go:37,40,44`, `.:40,208,278`, `host_cpu.go:40,46,73`, `host_health_delivery.go:48`, `host_hygiene.go:535`, `host_hygiene_pressure.go:30`, `host_hygiene_source.go:168`, `host_launch.go:136,140`, `host_maintenance.go:535`, `host_memory.go:117,223,227,241,247,254,262,267`, `host_telemetry_capture.go:252,282`, `inventory_observation.go:25`, `machine_install.go:29,52`, `measured_card.go:82`, `memory_ceiling.go:201,723,732`, `memory_envelope.go:130,283,290,337,370,373`, `memory_evidence.go:95`, `memory_expected.go:229,324,436,444,454`, `memory_owners.go:108,110,120`, `memory_pools.go:480`, `memory_shadow.go:58`, `memory_shadow_worker.go:28,132`, `memory_stop_worker.go:140`, `process_memory_growth.go:21`, `program_usage.go:39`, `queue_checkin.go:180,189`, `rss_guard.go:252,261`, `service_flags.go:185`, `shared_host.go:186,245`, `shared_host_environment.go:23`, `shared_host_pressure.go:54,55,56,240`, `shared_host_yield.go:69`, `types.go:352,355`, `worker.go:755,763,1680,1759,1887`, `worker_attempts.go:141,147,1324`, `worker_custodian_gate.go:107`, `worker_inventory.go:71,586`, `worker_memory_refusal.go:65,101,105,108,115,130,139` | — | Measured probe or reader |
| `193 parseCUDAFreeMemory` | 20 | `device_detection.go:75`, `.:314,331` | — | Measured probe or reader |
| `216 NewDeviceMemorySource` | 6 | `memory_stop_worker.go:209`, `worker_inventory.go:401,438`, `worker_startup.go:76` | — | Measured probe or reader |
| `223 newDeviceMemorySource` | 8 | `.:217`, `worker_inventory.go:576` | — | Measured probe or reader |
| `234 ResolveCUDADevice` | 6 | `accelerator_backend.go:63` | — | Measured probe or reader |
| `240 resolveCUDADevice` | 16 | `.:235` | — | Measured probe or reader |
| `258 NewHostMemorySource` | 19 | `evidence_budget.go:107`, `worker_probes.go:10` | — | Measured probe or reader |
| `277 newHostMemorySource` | 14 | `.:259` | — | Measured probe or reader |
| `293 MachineProbe.DetectUnifiedMemory` | 27 | `worker_startup.go:47` | — | Measured probe or reader |
| `321 guardedHardwareReadFile` | 4 | `capability.go:47`, `.:32,217,259` | — | Measured probe or reader |
| `326 cudaFreeMemory` | 7 | `accelerator_backend.go:66` | — | Measured probe or reader |

</details>

<details>
<summary>history_retention.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `101 *Queue.pruneJobHistory` | 131 | `file_retention.go:460` | `checkpoint_restart_test.go`, `queue_writer_test.go` | Durable evidence |
| `271 *Queue.loadExpiredLearning` | 47 | `queue_persistence.go:430` | — | Durable evidence |

</details>

<details>
<summary>host_launch.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `54 Worker.reserveInitialNativeLaunch` | 11 | `native_group.go:596`, `worker.go:1202` | — | Planner, exact launch and facts |
| `66 launchAttempt` | 6 | `environments.go:1541,1567,1621`, `.:485` | — | Planner, exact launch and facts |
| `72 *Queue.issuePreparationFor` | 21 | `environments.go:561` | `host_launch_test.go`, `planner_swap_review_test.go` | Planner, exact launch and facts |
| `93 *Queue.hostLaunchAllowed` | 3 | `environments.go:530`, `extension_qualification.go:300,369`, `.:205`, `profile_target.go:221` | `fleet_normal_test.go` | Planner, exact launch and facts |
| `99 *Queue.hostSessionLaunchAllowed` | 3 | `.:94,214` | — | Planner, exact launch and facts |
| `106 *Queue.workerAwaitingLaunchCheckin` | 4 | `.:199`, `job_ledger.go:278`, `queue.go:2620` | — | Planner, exact launch and facts |
| `111 *Queue.hostSessionOpen` | 3 | `.:100,123`, `native_isolation_retry.go:68` | — | Planner, exact launch and facts |
| `122 *Queue.assignedLaunchAllowed` | 12 | `.:212`, `job_ledger.go:282`, `queue.go:2628` | — | Planner, exact launch and facts |
| `135 assignedHeadroomSufficient` | 11 | `.:130` | — | Planner, exact launch and facts |
| `146 *Queue.AuthorizeLaunch` | 3 | — | `fleet_normal_test.go`, `job_pause_test.go`, `off_limits_start_test.go`, `planner_swap_review_test.go`, `preparation_preemption_test.go`, `shared_queue_fencing_test.go` | Planner, exact launch and facts |
| `150 *Queue.authorizeLaunchContext` | 3 | `.:147` | — | Planner, exact launch and facts |
| `154 *Queue.authorizeLaunchWithCustody` | 201 | `.:151`, `http.go:503` | — | Planner, exact launch and facts |
| `359 *Queue.launchPlanningMatters` | 9 | `.:175` | — | Planner, exact launch and facts |
| `371 HostLaunch.acceleratorSetup` | 6 | `.:315`, `placement_adapter.go:186`, `priority_preemption.go:94` | — | Planner, exact launch and facts |
| `378 *Queue.reconcilePreparationPlans` | 29 | `queue_checkin.go:371` | — | Planner, exact launch and facts |
| `407 Worker.authorizeLaunch` | 3 | `native_group.go:576,835,981`, `worker.go:771` | `queue_service_policy_test.go` | Planner, exact launch and facts |
| `411 Worker.authorizeLaunchContext` | 3 | `extension_local.go:705`, `.:408`, `native_environment.go:55`, `worker.go:880,1707,1855` | — | Planner, exact launch and facts |
| `415 Worker.authorizeLaunchWithCustody` | 35 | `.:55,412`, `native_group.go:598,986` | — | Planner, exact launch and facts |
| `451 Worker.checkLocalBatchAdmission` | 7 | `.:441`, `native_group.go:827`, `worker.go:773`, `worker_start_deadline.go:192` | — | Planner, exact launch and facts |
| `461 withLaunchGate` | 3 | `environments.go:1550`, `extension_local.go:704`, `native_environment.go:54`, `worker.go:879` | — | Planner, exact launch and facts |
| `468 launchGateFrom` | 6 | `.:479` | — | Planner, exact launch and facts |
| `475 checkLaunchGate` | 6 | `command_process.go:93`, `environments.go:1199,1311,1437,1483,1585`, `extension_prepare.go:113` | — | Planner, exact launch and facts |
| `482 *Queue.cancelUnofferedPreparations` | 11 | `queue_checkin.go:423,429,439` | — | Planner, exact launch and facts |
| `494 *Queue.untrackedPreparations` | 13 | `efficiency_utilization.go:41`, `host_maintenance.go:307`, `host_obligations.go:91` | — | Planner, exact launch and facts |

</details>

<details>
<summary>host_maintenance.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `154 *Queue.registerMaintenanceHost` | 37 | `queue_checkin.go:260` | — | Operator control, then retire old memory actions |
| `194 *Queue.ChangeHostMaintenance` | 18 | `.:402` | `attempt_move_test.go`, `dev_probes_test.go`, `host_maintenance_test.go`, `maintenance_helpers_test.go`, `off_limits_start_test.go`, `planner_swap_review_test.go`, `production_drain_test.go`, `shared_host_pressure_test.go`, `shared_host_test.go` | Operator control, then retire old memory actions |
| `213 *Queue.HostMaintenanceStatus` | 18 | `.:394` | `container_refusal_linux_test.go`, `control_clock_test.go`, `dev_probes_test.go`, `device_groups_test.go`, `internal/placement/differential_test.go`, `memory_room_test.go`, `off_limits_start_test.go`, `queue_records_test.go`, `shared_host_test.go`, `worker_custodian_linux_test.go` | Operator control, then retire old memory actions |
| `231 *Queue.hostMaintenanceStatus` | 3 | `component_exclusion.go:115`, `device_maintenance.go:108`, `enrollment.go:66`, `fleet_critical.go:23`, `fleet_upgrade.go:485`, `.:206,225,543`, `queue.go:2287`, `status_compact.go:85` | — | Operator control, then retire old memory actions |
| `387 API.registerHostMaintenance` | 19 | `http.go:117` | — | Operator control, then retire old memory actions |
| `409 *Queue.maintainHostMaintenance` | 10 | `queue.go:1425` | — | Operator control, then retire old memory actions |
| `461 *Queue.changeHostMaintenance` | 201 | `component_exclusion.go:194,202`, `fleet_start.go:82`, `fleet_upgrade.go:469,592,626,797,985`, `.:202` | — | Operator control, then retire old memory actions |

</details>

<details>
<summary>host_memory.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `9 hostID` | 6 | `availability.go:292,294,313,323`, `cache_references.go:85`, `checkpoint_files.go:93`, `component_exclusion.go:222,226`, `device_fault.go:573,593`, `device_maintenance.go:88,123`, `device_use.go:31,33`, `disk_headroom.go:370,377,505`, `disk_sweep.go:202`, `enrollment.go:66`, `environment_failure.go:118`, `environments.go:438,530`, `extension_check.go:98`, `extension_prepare.go:270,319,355`, `extension_qualification.go:288,730`, `external_memory.go:93`, `fairness.go:149`, `fleet_adoption.go:94`, `fleet_handover.go:45,58`, `fleet_runtime.go:354`, `fleet_upgrade.go:216,218,311,484,1120,1128`, `gpu_sharing.go:24`, `health_alerts.go:414,456,605`, `health_incidents.go:66,85`, `health_remaining.go:35,54,58,67,76,78,159`, `history_retention.go:68`, `host_avoidance.go:23,53,61`, `host_cpu.go:101,105,107,139,145,159`, `host_hygiene.go:522`, `host_hygiene_queue.go:66,83,87,90,117`, `host_interruptions.go:35`, `host_launch.go:100,112,220,274`, `host_maintenance.go:158,188,279`, `.:68`, `host_memory_rebase.go:94`, `host_obligations.go:23,91`, `idle_slots.go:41,105`, `launch_capacity.go:51`, `machine_placement.go:397`, `measured_host_memory.go:50,54,67`, `measured_ram.go:19,104`, `memory_admission.go:84,90,181`, `memory_owners.go:24,154`, `memory_pools.go:230,274,527`, `memory_room.go:12,20,52,147,171`, `memory_shadow_queue.go:48`, `native_isolation_retry.go:37,67`, `payload_disk_pressure.go:159`, `placement_adapter.go:128,401,578,1001,1045,1098,1208`, `placement_status.go:217`, `placement_support.go:46`, `planner_snapshot.go:44,51`, `portability.go:326`, `privacy.go:150,165`, `production_admission.go:63,158`, `production_hold.go:171,172,178,272,305,317,318,334`, `profile_target.go:450`, `project_parity.go:151,314,343,344,625,626`, `queue.go:2155,2252,2270,2962`, `queue_checkin.go:165,255,263,265,269,273,388,391,400,401,493`, `release_slot_recovery.go:47`, `reservation.go:64,67,305`, `resource_basis.go:120`, `scarce_host_yield.go:129,130`, `shared_host.go:135,155,165`, `shared_host_pressure.go:62,163`, `shared_host_yield.go:22,101,104,106,114,124,127,135`, `shared_input_capacity.go:239`, `start_deadline.go:112,327`, `status_compact.go:78,363`, `status_view.go:494,505,506`, `variant_status.go:169`, `work_history.go:287`, `worker_disk.go:187`, `worker_removal.go:38,69,110` | `attempt_move_test.go`, `container_refusal_linux_test.go`, `control_clock_test.go`, `device_groups_test.go`, `off_limits_start_test.go`, `preparation_preemption_test.go`, `queue_records_test.go`, `queue_sleep_test.go`, `status_view_test.go`, `worker_custodian_linux_test.go` | Measured host facts |
| `19 minimumHostMemoryGB` | 1 | `.:29`, `measured_ram.go:39,41`, `memory_pools.go:33,56,285,657`, `memory_shadow_worker.go:330`, `placement_adapter.go:1406` | `measured_ram_test.go`, `memory_stop_test.go` | Physical room and launch |
| `23 hostNeed` | 10 | `engine.go:174`, `fleet_start.go:295`, `host_launch.go:143`, `.:117,385`, `host_memory_budget.go:68,69`, `measured_ram.go:41,66`, `memory_pools.go:112,539`, `memory_shadow_worker.go:219,308`, `placement_adapter.go:782`, `production_hold.go:172,178`, `profile_target.go:146,408`, `worker_attempts.go:981` | — | Physical room and launch |
| `33 hostFits` | 3 | `schedule.go:7` | `measured_host_memory_test.go` | Physical room and launch |
| `37 hostFitFailure` | 17 | `fleet_start.go:294`, `.:34`, `profile_target.go:238,406` | — | Physical room and launch |
| `54 *Queue.refreshHostMemory` | 58 | `fleet_start.go:271`, `host_launch.go:176`, `host_maintenance.go:224`, `queue.go:1532,2626,2990`, `queue_checkin.go:370`, `queue_records.go:446` | `measured_host_memory_test.go`, `queue_records_test.go`, `shared_host_test.go`, `status_read_test.go` | Physical room and launch |
| `116 hostMemoryAvailableFits` | 3 | `.:49` | — | Physical room and launch |
| `123 CurrentHostMemory` | 35 | `attempt_memory.go:638,644`, `.:162`, `rss_guard.go:296,305`, `types.go:925`, `worker_attempts.go:97,780`, `worker_custodian.go:120` | `machine_placement_test.go`, `memory_room_test.go` | Physical room and launch |
| `162 *CurrentHostMemory.aged` | 28 | `worker_attempts.go:110,122`, `worker_custodian.go:779` | — | Physical room and launch |
| `193 hostMemorySampleFreshFor` | 1 | `.:319` | `memory_room_test.go` | Physical room and launch |
| `196 deviceMemorySamplePeriod` | 1 | `attempt_memory.go:351`, `host_inventory_observer.go:137,176`, `.:197`, `measured_card.go:89`, `memory_shadow_worker.go:34,202,239`, `memory_stop_worker.go:30,65,69,76,117,154,173` | `inventory_pacing_test.go` | Physical room and launch |
| `197 deviceMemorySampleFreshFor` | 1 | `attempt_memory.go:648`, `device_telemetry.go:72,80`, `.:262`, `measured_card.go:99`, `memory_shadow_worker.go:35`, `placement_adapter.go:757` | `inventory_pacing_test.go` | Physical room and launch |
| `199 hostMemorySample` | 22 | `attempt_memory.go:786`, `engine.go:60`, `.:155,222,230,231,235,243,315,322,329`, `measured_card.go:85`, `measured_ram.go:44,58,66`, `memory_ceiling.go:66`, `memory_pools.go:321,331,539`, `memory_room.go:107`, `memory_shadow_worker.go:23`, `queue.go:149,177`, `queue_checkin.go:365`, `read_snapshot.go:401`, `status_compact.go:425`, `status_read.go:413`, `worker.go:45` | — | Physical room and launch |
| `222 hostMemorySample.hostGrowth` | 7 | `.:333`, `memory_room.go:108` | — | Physical room and launch |
| `230 updateHostMemorySamples` | 81 | `queue_checkin.go:368`, `worker_attempts.go:1477` | — | Physical room and launch |
| `315 hostMemorySample.freshFor` | 6 | `.:223` | — | Physical room and launch |
| `322 hostMemorySample.hostForecast` | 6 | `.:336` | — | Physical room and launch |
| `329 hostMemorySample.identifiedHostForecast` | 9 | `.:300` | — | Physical room and launch |
| `342 AttemptHostMemoryCharge` | 7 | `types.go:595` | — | Physical room and launch |
| `350 retainedHostCharge` | 6 | `memory_pools.go:338`, `production_hold.go:186` | — | Physical room and launch |
| `357 *Queue.retainHostMemoryCharges` | 17 | `.:59`, `queue_checkin.go:367,369` | — | Physical room and launch |
| `377 *Queue.hostJobCharge` | 4 | `launch_capacity.go:57`, `memory_room.go:186`, `production_hold.go:186` | — | Physical room and launch |
| `382 *Queue.hostJobChargeGrowth` | 5 | `.:378`, `memory_admission.go:85`, `placement_adapter.go:761` | — | Physical room and launch |

</details>

<details>
<summary>host_memory_budget.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `12 HostMemoryBudget` | 7 | `host_maintenance.go:27`, `.:55,58,61,63`, `measured_host_memory.go:63,71`, `memory_ceiling.go:493,544`, `types.go:893` | `measured_host_memory_test.go`, `memory_room_test.go` | Physical room and launch |
| `22 *Queue.migrateDedicatedMemoryBudgets` | 14 | `queue.go:612` | — | Retire after compatibility |
| `38 HostMemoryDerivation` | 16 | `measured_host_memory.go:63,71,72`, `types.go:747` | — | Physical room and launch |
| `55 hostMemoryAllowance` | 10 | `host_maintenance.go:163,176,556,620`, `.:29`, `measured_host_memory.go:125`, `memory_room.go:31` | `shared_host_test.go` | Retire after compatibility |
| `66 Worker.checkHostMemoryBudget` | 7 | — | `measured_host_memory_test.go` | Retire after compatibility |
| `74 Machine.HostMemoryBudgetStatus` | 6 | `queue_checkin.go:400` | `production_pause_test.go` | Retire after compatibility |

</details>

<details>
<summary>host_memory_rebase.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `12 hostMemoryRebaseDuration` | 1 | `.:182` | — | Retire after compatibility |
| `14 hostMemoryRebase` | 11 | `external_memory.go:44`, `.:45,63,68` | — | Retire after compatibility |
| `26 HostMemoryRebaseProgress` | 7 | `external_memory.go:76`, `.:45,46` | — | Retire after compatibility |
| `34 HostMemoryRebaseEvent` | 10 | `.:22,23,30,31,109,110` | — | Retire after compatibility |
| `45 *hostMemoryRebase.progress` | 8 | `external_memory.go:255` | — | Retire after compatibility |
| `54 *Queue.requestHostMemoryRebase` | 13 | `host_maintenance.go:527` | — | Retire after compatibility |
| `68 *Queue.setHostMemoryRebase` | 15 | `.:63,86,119,138,150,184` | — | Retire after compatibility |
| `84 *Queue.cancelHostMemoryRebase` | 5 | `host_maintenance.go:520,642` | — | Retire after compatibility |
| `93 *Queue.observeHostMemoryRebase` | 125 | `queue_checkin.go:359` | — | Retire after compatibility |

</details>

<details>
<summary>host_ram_gate_wire.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `3 hostRAMGateHeader` | 1 | `http.go:632,1203` | — | Retire after compatibility |
| `4 hostRAMGateProtocol` | 1 | `http.go:632,1203` | — | Retire after compatibility |
| `9 hostRAMGateWireInput` | 63 | `.:13,17,21,25,35`, `http.go:927,952` | — | Retire after compatibility |

</details>

<details>
<summary>http.go (H)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `23 API` | 4 | `cache_references.go:27`, `checkpoint_direct.go:30`, `checkpoint_files.go:111,249`, `component_exclusion.go:240`, `dev.go:192`, `dev_clock.go:56`, `device_maintenance.go:146`, `enrollment.go:46`, `enrollment_release.go:131`, `enrollment_ticket.go:78,96`, `events.go:37`, `file_checkpoint.go:88`, `files.go:346,390,437`, `fleet_http.go:30,119`, `host_maintenance.go:387`, `.:28,30,32,36`, `notify_receivers.go:157`, `priority_policy.go:316`, `project_parity.go:649`, `queue_service.go:200`, `scratch_retention.go:37`, `shared_input_recovery.go:19`, `shared_queue_member.go:417`, `wait_index.go:277` | `attempt_protocol_release_test.go`, `attempt_protocol_test.go`, `attempt_release_test.go`, `checkpoint_local_test.go`, `checkpoint_restart_test.go`, `cmd/myce/removed_credential_test.go`, `cmd/myce/status_test.go`, `completion_webhook_test.go`, `consumer_contract_test.go`, `control_clock_test.go`, `current_protocol_test.go`, `dev_clock_test.go`, `dev_probes_test.go`, `device_groups_test.go`, `disk_demand_floor_test.go`, `disk_sweep_review2_test.go`, `enrollment_release_test.go`, `enrollment_test.go`, `file_retention_test.go`, `file_transfer_test.go`, `file_upload_test.go`, `files_test.go`, `fleet_http_request_timing_test.go`, `host_launch_test.go`, `host_maintenance_test.go`, `http_test.go`, `internal/cli/submit_test.go`, `internal/placement/differential_test.go`, `internal/submission/receipt_test.go`, `item4_evidence_upgrade_test.go`, `job_pause_test.go`, `job_record_codec_test.go`, `memory_admission_test.go`, `native_group_test.go`, `output_delivery_test.go`, `privacy_recovery_test.go`, `queue_checkin_contention_test.go`, `queue_cutover_test.go`, `queue_debug_test.go`, `queue_persistence_test.go`, `queue_shutdown_test.go`, `queue_status_read_test.go`, `queue_test.go`, `queue_write_test.go`, `queue_writer_test.go`, `read_mutex_test.go`, `read_snapshot_test.go`, `rejected_requests_test.go`, `request_budget_review_test.go`, `request_budget_test.go`, `request_health_test.go`, `request_timing_test.go`, `scenario_backend_test.go`, `scratch_retention_test.go`, `shared_queue_cutover_test.go`, `stale_replay_release_test.go`, `status_options_test.go`, `status_view_test.go`, `wait_index_test.go`, `worker_test.go` | API and service |
| `28 API.Handler` | 1 | `dev.go:192`, `queue_service.go:213`, `shared_queue_member.go:417` | `attempt_protocol_release_test.go`, `attempt_protocol_test.go`, `attempt_release_test.go`, `checkpoint_local_test.go`, `checkpoint_restart_test.go`, `cmd/myce/removed_credential_test.go`, `cmd/myce/status_test.go`, `completion_webhook_test.go`, `consumer_contract_test.go`, `control_clock_test.go`, `current_protocol_test.go`, `dev_clock_test.go`, `dev_probes_test.go`, `device_groups_test.go`, `disk_demand_floor_test.go`, `disk_sweep_review2_test.go`, `enrollment_release_test.go`, `enrollment_test.go`, `file_retention_test.go`, `file_transfer_test.go`, `file_upload_test.go`, `files_test.go`, `fleet_http_request_timing_test.go`, `host_launch_test.go`, `host_maintenance_test.go`, `http_test.go`, `internal/cli/submit_test.go`, `internal/placement/differential_test.go`, `internal/submission/receipt_test.go`, `item4_evidence_upgrade_test.go`, `job_pause_test.go`, `job_record_codec_test.go`, `memory_admission_test.go`, `native_group_test.go`, `output_delivery_test.go`, `privacy_recovery_test.go`, `queue_checkin_contention_test.go`, `queue_cutover_test.go`, `queue_debug_test.go`, `queue_persistence_test.go`, `queue_shutdown_test.go`, `queue_status_read_test.go`, `queue_test.go`, `queue_write_test.go`, `read_mutex_test.go`, `read_snapshot_test.go`, `rejected_requests_test.go`, `request_budget_review_test.go`, `request_budget_test.go`, `request_timing_test.go`, `scenario_backend_test.go`, `scratch_retention_test.go`, `shared_queue_cutover_test.go`, `stale_replay_release_test.go`, `status_options_test.go`, `status_view_test.go`, `worker_test.go` | API and service |
| `30 API.HandlerWithJoiningIdentity` | 1 | `queue_service.go:202` | `enrollment_test.go`, `queue_debug_test.go` | API and service |
| `32 API.handler` | 3 | `.:28,30` | `queue_writer_test.go`, `request_health_test.go`, `wait_index_test.go` | API and service |
| `36 API.serveMux` | 638 | `.:33` | — | API and service |
| `674 decode` | 22 | `cache_references.go:31,45`, `checkpoint_direct.go:32`, `checkpoint_files.go:113`, `component_exclusion.go:250`, `dev_clock.go:68`, `device_maintenance.go:149`, `enrollment_release.go:134`, `enrollment_ticket.go:86,103`, `file_checkpoint.go:90`, `files.go:360,376`, `fleet_http.go:33,109`, `host_maintenance.go:399`, `.:65,94,102,130,331,366,376,384,399,430,493,500,507,514,522,530,544,551,558,567,576,584`, `notify_receivers.go:161`, `priority_policy.go:323`, `project_parity.go:656,664`, `scratch_retention.go:40,62`, `wait_index.go:283` | — | API and service |
| `701 publicErrorCode` | 11 | `client_error_cause.go:25`, `files.go:759,767`, `.:762,1214` | — | API and service |
| `717 knownServerRefusal` | 3 | `.:762` | — | API and service |
| `721 respond` | 102 | `cache_references.go:41,50,54,58,61`, `checkpoint_files.go:252,257,284`, `checkpoint_store_read.go:18,27,32`, `dev_clock.go:62,96`, `enrollment_release.go:151,164,167`, `enrollment_ticket.go:82,99,107,117`, `events.go:117,124`, `files.go:348,364,367,372,396,401,443,448,889`, `fleet_http.go:37,44,62,79,105,112,138,153,158,163`, `host_maintenance.go:391`, `.:55,58,74,78,83,86,125,137,143,147,190,199,336,340,404,418,610,621,650,679,684,691,1423`, `observation_limit.go:119`, `priority_policy.go:317,327,335`, `project_parity.go:652,668`, `queue_http_request.go:220,223`, `queue_shutdown.go:41,72`, `shared_input_recovery.go:23,27`, `shared_queue_member.go:641,657,665,673,690,702,708,726,736,747,786,790`, `status_history.go:21,28,40,90,96,105,110`, `wait_index.go:288,293,298` | `wire_schema_test.go` | API and service |
| `824 errorField` | 13 | `.:746` | — | API and service |
| `837 *Queue.Run` | 34 | `dev.go:213`, `queue_service.go:223`, `shared_queue_member.go:429` | `dev_probes_test.go`, `internal/cli/submit_test.go`, `shared_queue_cutover_test.go` | API and service |
| `876 Client` | 33 | `internal/authoring/portability.go:13`, `internal/authoring/resolve.go:287`, `internal/cli/cli.go:20,48`, `internal/cli/dev_clock.go:36`, `internal/cli/extension.go:63,76`, `internal/cli/host_device.go:11`, `internal/cli/logs.go:28`, `internal/cli/result.go:31`, `internal/cli/run_wait.go:44`, `cache_references.go:297`, `cancellation.go:293,298`, `checkpoint_direct.go:174,176`, `checkpoint_files.go:243`, `checkpoint_legacy_compat.go:213,220`, `checkpoint_transfer.go:23`, `client_adaptive.go:131,137,156,170,185,315,357,430,437,443,447,455`, `client_authority.go:17,28,42,47,67,81,89,107,116,121,125,143,151,154,156,161,163,167,171,178,182,192`, `client_controls.go:15,54,65`, `client_endpoints.go:34,54,56,63,68,79,85`, `client_helpers.go:22,35,71,77,88,92,113,119,175,299,318,340`, `client_host_maintenance.go:13,48,56,60`, `client_local_files.go:10,19`, `client_logs.go:15,42,46,69,89`, `client_result_files.go:36,37,44,46,55,60`, `client_run_outputs.go:114`, `client_submit_files.go:13`, `client_wait_batch.go:17,54`, `client_wait_jobs.go:29,191`, `dev.go:57,176,299`, `dev_clock.go:114`, `enrollment.go:267`, `enrollment_ticket.go:122`, `enrollment_upgrade.go:53,82,196,202`, `enrollment_workflow.go:84,95`, `environments.go:1712`, `extension_check.go:28,310,333`, `extension_local_workflow.go:16,52,146`, `failure_artifacts.go:446`, `file_cache.go:16`, `file_import_client.go:36,45`, `files.go:433,501,534,569,576,590,613,620,635,640,646,657,671,724,728,736`, `fleet_install.go:68,89,93,104,108,111,114,186,190,214,512,570`, `fleet_runtime.go:178,243,393,523`, `.:910,1021,1027`, `input_transfer.go:35`, `job_ledger.go:202`, `jobfiles_bundle.go:176`, `jobfiles_worker.go:22,42,47,148,156,164,187`, `joining.go:107,109,112,131,139,143,145,150,166,173,208,210,224,226,260,285,296,310,331,344,377`, `joining_worker_state.go:28`, `nas_input_transfer.go:29,55`, `node_runtime.go:94,107`, `notify_receivers.go:169`, `output_upload.go:8`, `priority_policy.go:344`, `release_slot_recovery.go:114`, `shared_input_cache.go:23`, `shared_input_recovery.go:93`, `uninstall.go:36,121,125,137,143`, `worker.go:167`, `worker_data.go:194`, `worker_joining_retry.go:9,12,21`, `worker_startup.go:94` | `attempt_protocol_release_test.go`, `attempt_protocol_test.go`, `attempt_release_test.go`, `checkpoint_local_test.go`, `checkpoint_restart_test.go`, `client_helpers_test.go`, `client_result_files_test.go`, `client_submit_files_test.go`, `client_wait_batch_test.go`, `cmd/myce/dev_pause_yield_test.go`, `cmd/myce/dev_probes_test.go`, `completion_webhook_test.go`, `control_clock_test.go`, `current_protocol_test.go`, `device_groups_test.go`, `disk_demand_floor_test.go`, `disk_sweep_review2_test.go`, `disk_sweep_review_test.go`, `download_symlink_test.go`, `enrollment_release_test.go`, `enrollment_test.go`, `file_retention_test.go`, `file_transfer_test.go`, `files_test.go`, `host_launch_test.go`, `host_maintenance_test.go`, `http_test.go`, `internal/authoring/adapter_lowering_test.go`, `internal/cli/submit_test.go`, `internal/submission/receipt_test.go`, `job_pause_test.go`, `machine_worker_test.go`, `memory_admission_test.go`, `native_group_test.go`, `output_delivery_test.go`, `output_publication_test.go`, `output_upload_test.go`, `queue_checkin_contention_test.go`, `queue_cutover_test.go`, `queue_service_policy_test.go`, `queue_shutdown_test.go`, `queue_write_test.go`, `shared_queue_cutover_test.go`, `shared_queue_fencing_test.go`, `shared_queue_member_test.go`, `shared_queue_service_test.go`, `stale_replay_release_test.go`, `worker_recovery_test.go`, `worker_test.go` | API and service |
| `910 Client.Call` | 64 | `internal/authoring/portability.go:59`, `internal/authoring/resolve.go:292`, `internal/cli/client.go:12`, `internal/cli/dev_clock.go:37`, `internal/cli/host_device.go:15,33`, `internal/cli/policy.go:48`, `internal/cli/release.go:102`, `internal/cli/status.go:106,109`, `attempt_protocol.go:72,77,84,95,102,111,155`, `cache_references.go:257,301`, `cancellation.go:295,300`, `checkpoint_direct.go:178`, `checkpoint_legacy_compat.go:221`, `client_controls.go:60,85`, `client_helpers.go:95`, `client_host_maintenance.go:31,69`, `client_logs.go:48`, `client_wait_batch.go:28`, `dev_clock.go:120`, `disk_sweep.go:206,274`, `enrollment.go:298`, `enrollment_ticket.go:133`, `enrollment_upgrade.go:59,97,126,146,191,209,213`, `environments.go:1741`, `events.go:151`, `extension_check.go:73,107,252`, `extension_local_workflow.go:23`, `extension_prepare.go:117`, `extension_qualification.go:556`, `files.go:434,677`, `fleet_install.go:201,221`, `fleet_runtime.go:249,450,532`, `invite_creation.go:47,59`, `job_ledger.go:208`, `jobfiles_worker.go:150,188`, `log_retention.go:97`, `notify_receivers.go:171`, `priority_policy.go:359`, `release_slot.go:119,168`, `release_slot_recovery.go:137`, `scratch_retention.go:284,298`, `shared_input_recovery.go:183`, `uninstall.go:59,81`, `worker.go:1595,1597`, `worker_attempts.go:181,604,695,777,1707`, `worker_data.go:381,405,411,439,449`, `worker_restart.go:132`, `worker_sleep.go:125`, `worker_start_deadline.go:94`, `internal/submission/run.go:203` | `attempt_protocol_release_test.go`, `attempt_protocol_test.go`, `checkpoint_direct_test.go`, `checkpoint_files_test.go`, `checkpoint_migration_test.go`, `checkpoint_slow_queue_dev_test.go`, `checkpoint_stop_dev_test.go`, `cmd/myce/dev_pause_yield_test.go`, `cmd/myce/dev_probes_test.go`, `completion_webhook_test.go`, `control_clock_test.go`, `current_protocol_test.go`, `dev_probes_test.go`, `disk_sweep_dev_test.go`, `disk_sweep_review2_test.go`, `disk_sweep_review_test.go`, `enrollment_release_test.go`, `enrollment_test.go`, `host_launch_test.go`, `host_maintenance_test.go`, `http_test.go`, `internal/submission/receipt_test.go`, `job_pause_test.go`, `owner_freeze_test.go`, `queue_checkin_contention_test.go`, `queue_cutover_test.go`, `queue_shutdown_test.go`, `queue_write_test.go`, `rank_reclaim_dev_test.go`, `shared_queue_cutover_test.go`, `shared_queue_fencing_test.go`, `shared_queue_member_test.go`, `shared_queue_service_test.go`, `worker_move_scenario_test.go` | API and service |
| `975 retryCall` | 23 | `.:961` | — | API and service |
| `999 requestDecodeRefused` | 4 | `attempt_protocol.go:73,79`, `.:931,935` | — | API and service |
| `1004 idempotentRead` | 13 | `files.go:572,606`, `.:986,1152` | — | API and service |
| `1021 Client.callOnce` | 3 | `client_adaptive.go:327,338,378`, `client_helpers.go:46` | — | API and service |
| `1027 Client.callOnceShared` | 277 | `.:1022,1171,1254,1279` | `shared_queue_fencing_test.go`, `shared_queue_member_test.go` | API and service |
| `1306 streamedReplyError` | 1 | `.:982,1308,1327` | — | API and service |
| `1308 *streamedReplyError.Unwrap` | 1 | — | — | API and service |
| `1310 streamDestination` | 4 | `.:1315,1324` | — | API and service |
| `1315 *streamDestination.Write` | 5 | — | — | API and service |
| `1323 copyJSONDocument` | 14 | `.:1287` | `http_test.go` | API and service |
| `1338 readJSONDocument` | 40 | `.:1335`, `status_advice.go:70` | — | API and service |
| `1379 HTTPError` | 12 | `internal/authoring/resolve.go:293`, `attempt_protocol.go:86,117`, `cache_references.go:292`, `cancellation.go:72`, `checkpoint_direct.go:143`, `checkpoint_files.go:123`, `checkpoint_local.go:31`, `checkpoint_store_read.go:18,32`, `client_adaptive.go:40,97,252,344,386,511,531`, `client_authority.go:163,167,171`, `client_endpoints.go:42`, `client_error_cause.go:22`, `client_helpers.go:51,94,171,259,309,312,364,421,430`, `client_result_files.go:63`, `client_wait_batch.go:48,56`, `completion.go:47,64`, `current_protocol.go:24`, `diagnostics.go:273`, `enrollment.go:301`, `enrollment_release.go:113,139,149,164`, `enrollment_ticket.go:75`, `events.go:154`, `extensions.go:626`, `failure_artifacts.go:443,457`, `file_retention.go:179,180,184`, `files.go:281,291,625,749,757,760,768,770,871`, `finalization.go:144`, `fleet_failure.go:93,150,208`, `fleet_runtime.go:233,486`, `fleet_upgrade.go:133,164,200,238,1108,1134`, `history_retention.go:342,350`, `host_maintenance.go:512`, `.:78,232,287,317,348,621,682,726,760,992,1000,1206,1392,1406,1418`, `http_scope.go:20,21`, `invite_creation.go:43`, `job_ledger.go:118,144,152,256`, `job_pause.go:42,62,66,69,75,78,85,118,121,124,126`, `job_resize.go:36,47,50,53,56,59`, `jobfiles_worker.go:171`, `joining.go:273,395,399`, `launch_refusal.go:79`, `machine_install.go:70,82,89`, `machine_placement.go:443`, `model_snapshots.go:200`, `notify_receivers.go:75,78,82`, `observation_limit.go:157`, `output_delivery_patterns.go:112`, `priority_policy.go:335`, `project_parity.go:444,460,516,530,603`, `queue.go:845,848,967,974,987,1030,1151,1166`, `queue_checkin.go:166`, `queue_http_request.go:220,223`, `queue_shutdown.go:80,86`, `release_slot.go:35`, `request_budget.go:178,211,219,224,502,533,540`, `request_projection.go:29`, `resolve.go:101`, `resolve_native.go:18,24`, `shared_input_capacity.go:260`, `shared_queue_member.go:615,620,665`, `staging_cause.go:104,168`, `staging_phases.go:94`, `submission.go:15,65,67,69`, `submit_verification.go:50,64,71`, `tool_inventory.go:42`, `wait_index.go:224,231,298`, `worker.go:1599`, `worker_attempts.go:1723`, `worker_start_deadline.go:113`, `internal/submission/import.go:44`, `internal/submission/run.go:212` | `attempt_protocol_release_test.go`, `attempt_protocol_test.go`, `checkpoint_direct_test.go`, `checkpoint_files_test.go`, `checkpoint_restart_test.go`, `client_helpers_test.go`, `cmd/myce/dev_probes_test.go`, `completion_webhook_test.go`, `current_protocol_test.go`, `dev_probes_test.go`, `disk_sweep_review2_test.go`, `file_transfer_test.go`, `file_upload_test.go`, `host_launch_test.go`, `http_test.go`, `internal/submission/receipt_test.go`, `job_pause_test.go`, `production_drain_test.go`, `profile_target_test.go`, `queue_shutdown_test.go`, `queue_write_test.go`, `request_budget_regression_test.go`, `request_budget_test.go`, `shared_queue_fencing_test.go`, `shared_queue_member_test.go`, `shared_queue_service_test.go`, `wire_schema_test.go` | API and service |
| `1392 *HTTPError.Error` | 13 | — | — | API and service |
| `1405 stale` | 4 | `attempt_protocol.go:155`, `file_checkpoint.go:171,198`, `worker_attempts.go:628,699,756`, `worker_data.go:398,405` | `attempt_protocol_test.go`, `checkpoint_direct_test.go`, `checkpoint_local_test.go`, `checkpoint_stop_dev_test.go`, `queue_sleep_test.go` | API and service |
| `1412 workerProtocolEndpoint` | 3 | `.:613,624,1134,1180,1202`, `observation_limit.go:50` | — | API and service |
| `1416 respondOperation` | 9 | `checkpoint_direct.go:36`, `checkpoint_files.go:120`, `component_exclusion.go:242,246,254`, `device_maintenance.go:153`, `enrollment.go:50`, `enrollment_ticket.go:93,111`, `file_checkpoint.go:93`, `files.go:379`, `host_maintenance.go:395,403`, `.:68,90,98,109,134,141,151,252,258,278,308,317,324,348,358,370,380,388,392,408,422,437,452,488,496,503,510,518,526,540,547,554,561,570,580,588`, `notify_receivers.go:165`, `priority_policy.go:338`, `project_parity.go:660,672`, `scratch_retention.go:44,50,55,66,70`, `wait_index.go:302` | `attempt_release_test.go`, `stale_replay_release_test.go` | API and service |

</details>

<details>
<summary>http_scope.go (H)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `9 fleetQueueAuthorized` | 10 | `.:25` | — | API and service |
| `20 queueAuthenticationRequired` | 3 | `.:28` | — | API and service |
| `24 authenticateQueueRequest` | 6 | `http.go:605`, `shared_queue_member.go:639` | — | API and service |

</details>

<details>
<summary>idle_admission.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `3 AdmissionOutcome` | 1 | `idle_history.go:77` | — | Planner reason |
| `4 AdmissionStage` | 1 | `idle_history.go:78` | — | Planner reason |
| `5 AdmissionPredicate` | 1 | `checkpoint_input_expiry.go:16`, `.:9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52`, `idle_history.go:23,29,42,79,95,353`, `idle_slots.go:53,129,135,165,166,167,168,169,170,173`, `idle_storage.go:154`, `shared_host.go:54` | — | Planner reason |
| `9 predicateExtensionCandidates` | 1 | `idle_slots.go:196` | — | Planner reason |
| `10 predicateCPUFallback` | 1 | `idle_slots.go:195` | — | Planner reason |
| `11 predicateAllowedMachine` | 1 | `idle_slots.go:195` | — | Planner reason |
| `12 predicateAttemptReports` | 1 | `idle_slots.go:191` | — | Planner reason |
| `13 predicateAvailability` | 1 | `idle_slots.go:193` | — | Planner reason |
| `14 predicateBatchSlot` | 1 | `idle_slots.go:200` | — | Planner reason |
| `15 predicateCPUCeiling` | 1 | `idle_slots.go:182` | — | Planner reason |
| `16 predicateCardGroup` | 1 | `idle_slots.go:195` | — | Planner reason |
| `17 predicateCheckpoint` | 1 | `idle_slots.go:188` | — | Planner reason |
| `18 predicateCheckpointTarget` | 1 | `idle_slots.go:195` | — | Planner reason |
| `19 predicateCleanup` | 1 | `idle_slots.go:191` | — | Planner reason |
| `20 predicateDeviceAdmission` | 1 | `idle_slots.go:104,193` | — | Planner reason |
| `21 predicateDiskHeadroom` | 1 | `idle_slots.go:184` | — | Planner reason |
| `22 predicateEnvironment` | 1 | `idle_slots.go:196` | — | Planner reason |
| `23 predicateEnvironmentFailure` | 1 | `idle_slots.go:190` | — | Planner reason |
| `24 predicateExistingAssignment` | 1 | `idle_slots.go:200` | — | Planner reason |
| `25 predicateHostBackfill` | 1 | `idle_slots.go:200` | — | Planner reason |
| `26 predicateLaunchCapacity` | 1 | `idle_slots.go:177` | — | Planner reason |
| `27 predicateLeaving` | 1 | `idle_slots.go:102,193` | — | Planner reason |
| `28 predicateMachineCapacity` | 1 | `idle_slots.go:200` | — | Planner reason |
| `29 predicateMaintenance` | 1 | `idle_slots.go:106,193` | — | Planner reason |
| `30 predicateTargetMismatch` | 1 | `idle_slots.go:196` | — | Planner reason |
| `31 predicateModelFence` | 1 | `idle_slots.go:197` | — | Planner reason |
| `32 predicateModelProject` | 1 | `idle_slots.go:197` | — | Planner reason |
| `33 predicateNativeNetwork` | 1 | `idle_slots.go:197` | — | Planner reason |
| `34 predicatePlacementElsewhere` | 1 | `idle_slots.go:201` | — | Planner reason |
| `35 predicatePreemptionPlacement` | 1 | `idle_slots.go:201` | — | Planner reason |
| `36 predicatePreparationActive` | 1 | `idle_slots.go:190` | — | Planner reason |
| `37 predicatePreparationStopping` | 1 | `idle_slots.go:190` | — | Planner reason |
| `38 predicateProductionAdmission` | 1 | `idle_slots.go:201` | — | Planner reason |
| `39 predicateProjectCapacity` | 1 | `idle_slots.go:201` | — | Planner reason |
| `40 predicateRecovering` | 1 | `idle_slots.go:191` | — | Planner reason |
| `41 predicateReleasePending` | 1 | `idle_slots.go:191` | — | Planner reason |
| `42 predicateReservation` | 1 | `idle_slots.go:202` | — | Planner reason |
| `43 predicateSelectionOrder` | 1 | `idle_slots.go:202` | — | Planner reason |
| `44 predicateHostCooldown` | 1 | `idle_slots.go:202` | — | Planner reason |
| `45 predicateWorkerMemoryContract` | 1 | `idle_slots.go:177` | — | Planner reason |
| `46 predicateSharedHostProfile` | 1 | `idle_slots.go:198`, `shared_host.go:59` | — | Planner reason |
| `47 predicateSharedHostPressure` | 1 | `idle_slots.go:193`, `portability.go:458`, `shared_host.go:57` | — | Planner reason |
| `48 predicateStartupRelease` | 1 | `idle_slots.go:191` | — | Planner reason |
| `49 predicateStorageRoot` | 1 | `idle_slots.go:188`, `start_deadline.go:402` | — | Planner reason |
| `50 predicateTools` | 1 | `idle_slots.go:197` | — | Planner reason |
| `51 predicateVariantParity` | 1 | `idle_slots.go:198` | — | Planner reason |
| `52 predicateYieldPlacement` | 1 | `idle_slots.go:202` | — | Planner reason |

</details>

<details>
<summary>job_ledger.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `51 *Queue.appendJobLedger` | 33 | `attempt_history.go:138`, `cancellation.go:343,346`, `.:377,446`, `job_resize.go:75`, `queue.go:2568,2989`, `start_refusal.go:16,126` | `queue_cold_records_test.go` | Committed view |
| `87 ledgerShowsLaunch` | 8 | `cancellation.go:380`, `.:101` | — | Committed view |
| `100 unheldNeverLaunched` | 3 | `cancellation.go:325`, `queue.go:1843` | — | Committed view |
| `104 ledgerAttempt` | 3 | `.:359,444`, `job_resize.go:73`, `queue.go:2568,2987`, `start_refusal.go:16,126` | `queue_cold_records_test.go` | Committed view |
| `110 *Queue.JobLedger` | 91 | `http.go:323` | `queue_cold_records_test.go`, `queue_records_ledger_test.go` | Committed view |
| `202 Client.JobLedger` | 9 | `extension_check.go:341` | — | Committed view |
| `255 invalidNativeCustody` | 3 | `host_launch.go:157`, `.:261`, `queue.go:2601` | — | Committed view |
| `259 *Queue.NativeCustody` | 41 | `http.go:510` | `job_ledger_test.go` | Committed view |
| `345 *Queue.recordNativeCustody` | 35 | `.:292,342` | — | Committed view |
| `381 Worker.reportNativeCustody` | 29 | `native_group.go:600,650,784`, `worker.go:1204,1270` | — | Committed view |
| `439 *Queue.recordWorkLearning` | 9 | `cpu_demand.go:189`, `work_history.go:395` | — | Committed view |

</details>

<details>
<summary>job_record_codec.go (S)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `43 spanJSON` | 65 | `.:130` | — | Retire compression writer |
| `109 skipJSONString` | 14 | `.:66,87,285,326` | — | Compatibility reader |
| `126 slimJobRecord` | 105 | `queue_persistence.go:759` | `job_record_codec_test.go` | Retire compression writer |
| `236 expandJobRecord` | 84 | `evidence_budget.go:297`, `queue_persistence.go:56`, `read_snapshot.go:148,1248`, `shared_queue_member.go:779` | `job_record_codec_test.go`, `queue_persistence_test.go`, `queue_records_audit_test.go`, `queue_state_fixture_test.go` | Compatibility reader |
| `321 skipJSONValue` | 25 | `.:246`, `queue_persistence.go:536` | — | Compatibility reader |

</details>

<details>
<summary>job_resize.go (E)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `10 ResizeJobsRequest` | 7 | `http.go:383`, `.:32` | — | Retire resize |
| `18 ResizeJobsReceipt` | 4 | `.:32,33,90` | — | Retire resize |
| `23 JobResizeAudit` | 6 | `job_ledger.go:20`, `.:71` | — | Retire resize |
| `32 *Queue.ResizeJobs` | 62 | `http.go:387` | — | Retire resize |
| `95 recoveryText` | 3 | `.:35` | — | Existing caller |

</details>

<details>
<summary>launch_capacity.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `11 LaunchCapacityWait` | 10 | `.:84,88`, `types.go:482` | — | Physical room and launch |
| `22 launchCapacityWaitReason` | 1 | `attempt_move.go:297`, `.:119`, `queue.go:1265,1286` | — | Physical room and launch |
| `24 launchCapacityRefusal` | 10 | `queue.go:1649,1792,2018,2037` | — | Physical room and launch |
| `38 *Queue.launchCapacityEvidence` | 26 | `.:95,151,156` | — | Physical room and launch |
| `65 *Queue.recordLaunchCapacityWait` | 35 | `.:102`, `queue.go:1794` | — | Physical room and launch |
| `101 *Queue.waitLaunchCapacity` | 9 | `queue.go:2038` | — | Physical room and launch |
| `111 *Queue.requeueLaunchCapacity` | 10 | `.:103` | — | Physical room and launch |
| `122 *Queue.launchCapacityBlocked` | 36 | `placement_adapter.go:1074` | — | Physical room and launch |
| `159 *Queue.launchCapacityPending` | 11 | `attempt_move.go:290`, `device_fault.go:596`, `queue.go:1477,2909`, `start_deadline.go:105` | — | Physical room and launch |

</details>

<details>
<summary>launch_refusal.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `40 *launchConflict.Error` | 1 | `http.go:752` | — | Planner, exact launch and facts |
| `41 *launchConflict.Unwrap` | 1 | — | — | Planner, exact launch and facts |
| `45 newLaunchConflict` | 17 | `host_launch.go:347` | — | Planner, exact launch and facts |
| `63 *launchConflict.attribution` | 3 | `.:40,68`, `queue_http_request.go:190` | — | Planner, exact launch and facts |
| `67 *launchConflict.log` | 3 | `host_launch.go:352` | — | Planner, exact launch and facts |
| `75 *launchRPCError.Unwrap` | 1 | — | — | Planner, exact launch and facts |
| `77 launchRefusalBoundary` | 22 | `attempt_outcome.go:156` | — | Planner, exact launch and facts |

</details>

<details>
<summary>maintenance_relations.go (L)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `14 relationVersion` | 7 | `.:87,96` | — | Lifecycle transaction |
| `34 *Queue.beginMaintenance` | 11 | `queue.go:1418` | — | Lifecycle transaction |
| `45 *Queue.maintenanceJob` | 12 | `.:42`, `queue_records.go:264` | — | Lifecycle transaction |
| `57 *Queue.enqueueMaintenance` | 13 | `.:55,101,107,111,115,125,128`, `queue_records.go:233` | — | Lifecycle transaction |
| `70 *Queue.settleMaintenance` | 49 | `job_pause.go:106`, `queue.go:1411,1517,1519,1529,1531,1534,1545,1586`, `queue_checkin.go:460,509`, `queue_writer.go:280,324` | — | Lifecycle transaction |
| `120 *Queue.maintenanceRemoved` | 11 | `queue_records.go:274` | — | Lifecycle transaction |

</details>

<details>
<summary>measured_card.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `10 measuredXPUCardCapability` | 1 | `.:24`, `worker_attempts.go:1439` | `inventory_pacing_test.go` | Physical room and launch |
| `11 measuredXPUGroupCapability` | 1 | `.:19`, `placement_adapter.go:131`, `worker_attempts.go:1439` | — | Physical room and launch |
| `14 measuredXPUCard` | 3 | `machine_placement.go:35`, `.:19`, `measured_ram.go:34`, `memory_shadow_worker.go:148` | — | Physical room and launch |
| `18 measuredXPUGroup` | 3 | `machine_placement.go:237`, `measured_ram.go:34` | — | Physical room and launch |
| `22 hasMeasuredXPU` | 4 | `host_inventory_observer.go:105`, `.:15`, `memory_stop_worker.go:64`, `placement_adapter.go:223` | — | Physical room and launch |
| `27 measuredCardOffer` | 3 | `machine_placement.go:221,269`, `memory_pools.go:217,617`, `memory_stop_worker.go:202`, `worker.go:741` | — | Physical room and launch |
| `31 Worker.boundCards` | 9 | `attempt_memory.go:381,858`, `worker.go:742` | — | Physical room and launch |
| `43 *Queue.applyMeasuredCardRoom` | 30 | `machine_placement.go:45` | — | Physical room and launch |
| `74 Worker.checkMeasuredCard` | 10 | `memory_pools.go:635`, `worker.go:747` | — | Physical room and launch |
| `85 sampledCardCommitment` | 19 | `memory_pools.go:622` | — | Physical room and launch |

</details>

<details>
<summary>measured_host_memory.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `5 idleMemoryBurst` | 7 | `host_memory.go:74`, `.:113` | `measured_ram_test.go` | Measured host facts |
| `16 *Queue.hostMemoryQuiescent` | 3 | `memory_owners.go:178` | — | Measured host facts |
| `20 hostMemoryQuiescence` | 1 | `external_memory.go:88`, `host_memory_rebase.go:93`, `.:23,24,25,26,27,28,29,32` | — | Measured host facts |
| `23 memoryIdle` | 1 | `external_memory.go:123`, `host_memory_rebase.go:143`, `.:17,58` | — | Physical room and launch |
| `24 memoryUnavailable` | 1 | `external_memory.go:91`, `host_memory_rebase.go:123`, `.:36,49` | — | Physical room and launch |
| `25 memoryDevWorkload` | 1 | `external_memory.go:103`, `host_memory_rebase.go:131`, `.:38` | — | Physical room and launch |
| `26 memoryWorkerBusy` | 1 | `host_memory_rebase.go:131`, `.:40,47`, `queue_checkin.go:357` | — | Physical room and launch |
| `27 memoryWorkerLeaving` | 1 | `host_memory_rebase.go:123`, `.:45`, `queue_checkin.go:356` | — | Physical room and launch |
| `28 memoryHostBusy` | 1 | `host_memory_rebase.go:127,131`, `.:51` | — | Physical room and launch |
| `29 memorySibling` | 1 | `.:55` | — | Physical room and launch |
| `32 *Queue.hostMemoryQuiescence` | 28 | `external_memory.go:122`, `.:17` | — | Measured host facts |
| `63 *Queue.measuredHostMemoryBudget` | 7 | `memory_room.go:15`, `queue_checkin.go:391` | `measured_host_memory_test.go` | Retire after compatibility |
| `71 deriveMeasuredHostMemoryBudget` | 58 | `.:68` | — | Retire after compatibility |

</details>

<details>
<summary>measured_ram.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `8 measuredDarwinMemoryCapability` | 1 | `.:14`, `worker_attempts.go:1433` | `measured_ram_test.go` | Physical room and launch |
| `9 measuredLinuxRAMCapability` | 1 | `http.go:635,1200`, `.:25`, `worker_attempts.go:1437` | `inventory_pacing_test.go` | Physical room and launch |
| `10 measuredLinuxRAMHeader` | 1 | `http.go:635,1200` | — | Physical room and launch |
| `12 measuredDarwinMemory` | 4 | `host_memory.go:359`, `.:18,29,33`, `memory_pools.go:238,297`, `placement_adapter.go:311,776`, `queue_checkin.go:209,353`, `start_deadline.go:359` | `pool_custody_wording_test.go` | Physical room and launch |
| `17 *Queue.dedicatedDarwinMemory` | 4 | `memory_pools.go:239` | — | Physical room and launch |
| `22 measuredLinuxRAM` | 5 | `measured_card.go:23`, `.:29,33,102`, `memory_pools.go:246`, `memory_room.go:181`, `memory_shadow_queue.go:52`, `memory_shadow_worker.go:113` | — | Physical room and launch |
| `28 usesMeasuredRAM` | 3 | `host_memory.go:80`, `memory_room.go:128,174`, `placement_adapter.go:354,754`, `queue_checkin.go:206` | — | Physical room and launch |
| `32 measuredRAMOffer` | 4 | `launch_capacity.go:137` | — | Physical room and launch |
| `37 expectedRAM` | 6 | `.:51,117`, `memory_room.go:184` | — | Physical room and launch |
| `44 measuredRAMCommitment` | 13 | `.:60` | — | Physical room and launch |
| `58 attemptRAMCommitment` | 6 | `engine.go:174`, `host_memory.go:385`, `.:66`, `memory_pools.go:590`, `memory_shadow_worker.go:219` | — | Physical room and launch |
| `65 *Queue.unsampledRAMCommitment` | 4 | `.:115`, `memory_room.go:182` | — | Physical room and launch |
| `70 sampledPoolAttempt` | 13 | `measured_card.go:56,66`, `.:109`, `memory_room.go:178` | — | Physical room and launch |
| `84 *Queue.freshMemoryPools` | 5 | `measured_card.go:46`, `.:94`, `placement_adapter.go:132,415` | — | Physical room and launch |
| `90 *Queue.applyMeasuredRAMRoom` | 59 | `host_memory.go:81` | — | Physical room and launch |

</details>

<details>
<summary>memory_admission.go (A)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `14 MemoryAdmissionSnapshot` | 15 | `.:113,181,185`, `types.go:612` | `memory_admission_test.go` | Delete |
| `30 MemoryAdmissionReservation` | 9 | `.:27,120,134,135,156,191,205` | — | Delete |
| `40 HostMemoryLedger` | 20 | `host_memory.go:64,65`, `.:26,75,76`, `queue.go:178` | `memory_admission_test.go` | Measured custody |
| `61 HostMemoryOwner` | 11 | `.:58,76,77,86,97,99` | — | Measured custody |
| `75 *Queue.hostMemoryLedger` | 36 | `host_memory.go:86`, `placement_adapter.go:391` | `memory_admission_test.go` | Measured custody |
| `112 memoryAdmissionDecision` | 5 | `.:118,127,206` | `memory_admission_test.go` | Delete |
| `117 memoryAdmissionCapture` | 5 | `.:127`, `queue.go:180` | `memory_admission_test.go` | Delete |
| `123 *Queue.captureMemoryAdmissions` | 10 | `queue.go:1421`, `queue_checkin.go:386` | — | Delete |
| `134 memoryAdmissionReservation` | 18 | `.:158,196,199` | — | Delete |
| `153 *Queue.observeReservationPending` | 11 | `reservation.go:323` | — | Delete |
| `165 *Queue.observeMemoryAdmission` | 43 | `placement_adapter.go:1131` | — | Delete |
| `209 *Queue.retainMemoryAdmissions` | 30 | `.:129` | `memory_admission_test.go` | Delete |
| `240 memoryOvercommitCause` | 1 | — | — | Delete |

</details>

<details>
<summary>memory_ceiling.go (F)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `21 memoryFS` | 8 | `accelerator_backend.go:22`, `attempt_memory.go:500,663,795,828,841,857`, `gpu_host_memory.go:75`, `.:50,59,98,446`, `native_group.go:1363,1496,1538`, `worker_attempts.go:341,793,815`, `worker_recovery.go:642,653,777,818,828,1217,1224` | — | Measured attempt facts |
| `29 osMemoryFS` | 1 | `attempt_liveness_worker.go:187`, `.:31,32,33,34,35,36,158,498`, `native_group.go:1538`, `native_reconcile.go:179`, `process_memory_owned.go:86`, `worker_attempts.go:341,793,815`, `worker_recovery.go:777,828,1224` | `d5_cgroup_test.go`, `memory_ceiling_test.go` | Measured attempt facts |
| `31 osMemoryFS.ReadDir` | 1 | — | — | Measured attempt facts |
| `32 osMemoryFS.ReadFile` | 1 | — | `memory_ceiling_test.go` | Measured attempt facts |
| `33 osMemoryFS.WriteFile` | 1 | — | `memory_ceiling_test.go` | Measured attempt facts |
| `34 osMemoryFS.Mkdir` | 1 | — | — | Measured attempt facts |
| `35 osMemoryFS.Remove` | 1 | — | — | Measured attempt facts |
| `36 osMemoryFS.setOOMScore` | 6 | — | — | Qualified stop and containment |
| `43 memoryCeilings` | 12 | `engine.go:69`, `.:98,132,220,224,372,392,544`, `shared_host_cpu.go:16,43,46`, `worker.go:115,116`, `worker_attempts.go:1060,1372` | `memory_ceiling_test.go` | Qualified stop and containment |
| `55 memoryAttempt` | 13 | `attempt_liveness_worker.go:187,223`, `attempt_memory.go:19,72,140,161,350,354,358,638,663`, `attempt_resources.go:138,381`, `.:220,224,243,265,297,326,341,361,372,413,436,591,598,609,614,650,660,678`, `native_group.go:42,63,64,65,303,1323,1419,1532,1542`, `native_reconcile.go:179`, `worker.go:207`, `worker_attempts.go:786,797`, `worker_recovery.go:767,781,832,1218,1228,1300,1301` | `d5_cgroup_test.go`, `memory_ceiling_test.go` | Measured attempt facts |
| `69 cgroupMemoryEnforcement` | 1 | — | `entry_coverage_test.go`, `learned_memory_test.go`, `scarce_host_yield_test.go` | Measured attempt facts |
| `71 jointMemoryCapability` | 1 | `.:161`, `memory_pools.go:92` | — | Measured attempt facts |
| `75 MemoryContainment` | 5 | `.:81,82,85,531`, `privacy.go:82`, `status_compact_view.go:52`, `types.go:754` | `inventory_pacing_test.go`, `memory_pools_test.go`, `worker_unit_migration_fixture_test.go` | Measured attempt facts |
| `81 unmigratedMemoryContainment` | 3 | `.:512`, `privacy.go:80` | — | Measured attempt facts |
| `85 MemoryContainment.String` | 10 | `status_compact_view.go:391` | — | Measured attempt facts |
| `96 ErrMemoryCeilingsRequired` | 1 | `internal/cli/exit.go:13`, `.:187,192,195`, `worker_attempts.go:1563` | — | Qualified stop and containment |
| `98 delegateMemory` | 36 | `.:158` | `d5_cgroup_test.go`, `memory_ceiling_test.go` | Measured attempt facts |
| `134 *Worker.initMemoryCeilings` | 48 | `worker.go:1683`, `worker_custodian.go:698` | — | Qualified stop and containment |
| `182 Worker.requireMemoryCeilings` | 17 | `worker.go:1684`, `worker_custodian.go:699` | — | Qualified stop and containment |
| `200 memoryBytes` | 6 | `job_resize.go:34`, `.:545,735`, `native_group.go:1331`, `rss_guard.go:279,282`, `types.go:230` | — | Measured attempt facts |
| `210 pageAlignedMemory` | 10 | `.:235,239,554,558` | — | Measured attempt facts |
| `220 *memoryCeilings.create` | 3 | `.:190`, `shared_host_environment.go:48` | `d5_cgroup_test.go`, `memory_ceiling_test.go` | Measured attempt facts |
| `224 *memoryCeilings.createAttempt` | 41 | `.:221`, `native_group.go:1319,1340`, `worker.go:970` | — | Measured attempt facts |
| `265 *memoryAttempt.attach` | 23 | `native_group.go:654,973`, `shared_host_environment.go:74`, `worker.go:1244` | `d5_cgroup_test.go`, `memory_ceiling_test.go` | Measured attempt facts |
| `289 memoryCeilingExceeded` | 1 | `attempt_outcome.go:170`, `.:293,316`, `shared_host_environment.go:103`, `worker.go:989,1447` | — | Qualified stop and containment |
| `291 errMemoryPoolExhausted` | 1 | `.:314`, `native_group.go:459`, `worker.go:1449,1466` | — | Measured attempt facts |
| `293 *memoryCeilingExceeded.Error` | 3 | `attempt_outcome.go:202` | — | Measured attempt facts |
| `297 *memoryAttempt.failure` | 26 | `.:338`, `native_group.go:1355`, `shared_host_environment.go:52`, `worker.go:1446` | `d5_cgroup_test.go`, `memory_ceiling_test.go` | Measured attempt facts |
| `326 *memoryAttempt.localLimitFailure` | 14 | `native_group.go:1350,1357,1419`, `worker.go:990,1448` | `memory_ceiling_test.go` | Measured attempt facts |
| `341 *memoryAttempt.setOOMGroup` | 18 | `.:380`, `native_group.go:1316` | — | Qualified stop and containment |
| `361 *memoryAttempt.cleanup` | 9 | `.:253,258`, `native_group.go:438`, `shared_host_environment.go:52`, `worker.go:993,1451`, `worker_recovery.go:807,809,832` | `d5_cgroup_test.go`, `memory_ceiling_test.go` | Measured attempt facts |
| `372 *memoryAttempt.children` | 22 | `native_group.go:1307` | `d5_cgroup_test.go`, `memory_ceiling_test.go` | Measured attempt facts |
| `398 productionOOMScore` | 1 | `.:405,408` | — | Qualified stop and containment |
| `400 attemptOOMScore` | 12 | `worker.go:977` | `memory_ceiling_test.go` | Qualified stop and containment |
| `413 *memoryAttempt.updateOOMScore` | 32 | `.:437` | `memory_ceiling_test.go` | Qualified stop and containment |
| `446 setAttemptOOMScore` | 39 | `.:40` | — | Qualified stop and containment |
| `486 oomPriorityUnavailable` | 1 | `diagnostics.go:353`, `.:448,718,719` | — | Measured attempt facts |
| `493 *Worker.syncJointMemoryCeiling` | 41 | `worker_attempts.go:1562` | — | Qualified stop and containment |
| `535 jointMemoryRoot` | 8 | `install_manager.go:542`, `.:508` | `worker_unit_migration_fixture_test.go` | Measured attempt facts |
| `544 *memoryCeilings.setJointMemoryLimit` | 44 | `.:528` | — | Measured attempt facts |
| `591 *memoryAttempt.removeEmptyTree` | 15 | `.:368,599` | — | Measured attempt facts |
| `609 *memoryAttempt.termOutsideGroups` | 4 | `native_group.go:191,711,1470,1583`, `worker_recovery.go:1274,1320` | — | Measured attempt facts |
| `614 *memoryAttempt.outsideGroups` | 45 | `.:610,650`, `native_group.go:722,1475`, `worker.go:471`, `worker_recovery.go:1335` | — | Measured attempt facts |
| `660 *memoryAttempt.populated` | 16 | `native_group.go:1590`, `native_reconcile.go:179`, `worker_recovery.go:1281` | — | Measured attempt facts |
| `678 *memoryAttempt.stop` | 34 | `.:362`, `native_group.go:756,1601` | — | Qualified stop and containment |
| `714 ceilingDiagnostic` | 15 | `attempt_resource.go:16`, `native_group.go:1423`, `privacy.go:229`, `queue.go:1980`, `worker.go:1464,1519` | — | Qualified stop and containment |
| `731 MemoryCeilingConfig` | 10 | `host_memory_budget.go:56,67`, `queue_checkin.go:177`, `service_flags.go:194`, `worker.go:1770`, `worker_startup.go:83` | — | Qualified stop and containment |
| `743 WorkerMemoryDelegationStatus` | 32 | `install_workflow.go:226` | — | Measured attempt facts |
| `776 memoryEnforcementDiagnostic` | 17 | `privacy.go:87` | — | Measured attempt facts |

</details>

<details>
<summary>memory_envelope.go (E)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `16 AttemptMemoryPeak` | 26 | `attempt_memory.go:19,23,94,108,113,209,211,221,276,292,316,333,350,354,358,365,367,430,445,459,656,671,706,721,722,758,766,772,773,777,781,784`, `attempt_outcome.go:171`, `cpu_demand.go:192`, `gpu_host_memory.go:36`, `.:82,104,270,274,278,368`, `memory_evidence.go:46,70`, `memory_expected.go:219`, `memory_pools.go:424`, `memory_shadow_worker.go:343`, `types.go:972`, `work_history.go:58,78` | `container_refusal_linux_test.go`, `entry_coverage_test.go`, `item4_evidence_upgrade_test.go`, `memory_expected_test.go`, `memory_pools_test.go`, `queue_catalog_test.go`, `queue_fixtures_test.go`, `storage_envelope_test.go`, `wire_schema_test.go` | Measured attempt facts |
| `46 MemoryPressureEvidence` | 19 | `attempt_memory.go:52`, `.:40` | — | Expected peak and custody |
| `68 MemoryEventCounts` | 7 | `attempt_memory.go:57`, `.:37,76,195` | `container_refusal_linux_test.go`, `entry_coverage_test.go`, `item4_evidence_upgrade_test.go`, `wire_schema_test.go` | Expected peak and custody |
| `76 *MemoryEventCounts.observedOOM` | 3 | `.:123` | — | Measured attempt facts |
| `82 *AttemptMemoryPeak.constrained` | 13 | `cpu_demand.go:205`, `gpu_sharing.go:163`, `memory_evidence.go:25`, `memory_expected.go:361`, `memory_learning.go:55`, `observation_retention.go:10`, `queue.go:1805` | — | Measured attempt facts |
| `96 processGroupMemorySource` | 1 | `attempt_memory.go:292,334`, `attempt_resource.go:19`, `.:89,159` | — | Expected peak and custody |
| `100 AttemptMemoryFacts` | 8 | `.:143`, `types.go:613` | `queue_fixtures_test.go`, `wire_schema_test.go` | Measured attempt facts |
| `109 *Queue.recordAttemptMemory` | 85 | `queue.go:1257,1825,1974` | `container_refusal_linux_test.go` | Expected peak and custody |
| `195 mergeMemoryEvents` | 17 | `attempt_memory.go:108,110`, `.:323` | — | Measured attempt facts |
| `213 JobMemoryEnvelope` | 29 | `memory_admission.go:23,175`, `.:105,403`, `memory_pools.go:62`, `placement_adapter.go:1408`, `types.go:610` | `item4_evidence_upgrade_test.go`, `memory_pools_test.go`, `wire_schema_test.go` | Selected attempt facts |
| `245 MemorySizingInputs` | 12 | `.:240` | — | Selected attempt facts |
| `258 LearnedMemory` | 11 | `.:232` | — | Expected peak and custody |
| `270 mergeMemoryPeaks` | 79 | `attempt_memory.go:106` | — | Measured attempt facts |
| `350 memoryConfiguration` | 9 | `memory_pools.go:146`, `storage_envelope.go:198`, `work_history.go:222,238` | `queue_fixtures_test.go` | Expected peak and custody |
| `362 MemoryPeakRange` | 5 | `work_history.go:68,69,70` | — | Measured attempt facts |
| `368 hostMemoryPeakGB` | 15 | `history_retention.go:78` | — | Measured attempt facts |
| `393 learnedMemoryFact` | 9 | `history_retention.go:51` | — | Selected attempt facts |
| `403 *JobMemoryEnvelope.Origin` | 11 | — | — | Selected attempt facts |

</details>

<details>
<summary>memory_estimator.go (E)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `10 memoryPeakWindow` | 1 | `gpu_sharing.go:218`, `.:134,135`, `memory_expected.go:56,57,85,87,90,94` | — | Measured attempt facts |
| `11 memoryRatioWindow` | 1 | `.:131`, `memory_expected.go:82` | — | Expected peak and custody |
| `16 memoryEvidenceKey` | 6 | `gpu_sharing.go:171`, `.:24,63,64,65,67,83,84,85,86,91,96,97`, `memory_evidence.go:35,37,39,70,113,341,346`, `memory_expected.go:26,31,45,49,63,75,101,180,212,236,238,251,264,400`, `memory_owners.go:23,24,27`, `memory_pools.go:128,133,141,165`, `placement_adapter.go:866` | `item4_evidence_upgrade_test.go` | Expected peak and custody |
| `23 memoryEvidencePoint` | 6 | `gpu_sharing.go:171`, `.:116`, `memory_evidence.go:17,18,26,29,70`, `memory_pools.go:382` | — | Expected peak and custody |
| `30 memoryPoolEstimate` | 11 | `memory_expected.go:180,264,267`, `memory_pools.go:16,17,48,116,122,195,353`, `placement_adapter.go:1388,1396` | `memory_stop_test.go`, `pool_custody_wording_test.go`, `prelaunch_refusal_publication_test.go` | Expected peak and custody |
| `42 memoryEstimateEvidence` | 4 | `.:33`, `memory_expected.go:193,204,270,274,283`, `placement_adapter.go:1388,1396` | `memory_stop_test.go` | Expected peak and custody |
| `47 memoryEvidenceSeries` | 14 | `.:63,64,83,84`, `memory_expected.go:139,238`, `placement_adapter.go:866,873` | `item4_evidence_upgrade_test.go` | Expected peak and custody |
| `62 memoryEvidence` | 9 | `.:72,73,81,82,116,143`, `memory_evidence.go:116,122,166,170,207,289,311,335`, `memory_expected.go:35,42,45,49,63,75,180,236,251,264`, `memory_owners.go:27`, `memory_pools.go:414`, `placement_adapter.go:839`, `queue.go:295,296`, `queue_writer.go:133` | — | Expected peak and custody |
| `72 *memoryEvidence.stage` | 8 | `.:144`, `memory_evidence.go:188,213`, `memory_pools.go:419` | — | Durable evidence |
| `81 newMemoryEvidence` | 9 | `memory_evidence.go:188,316` | `memory_expected_test.go` | Expected peak and custody |
| `91 memoryEvidenceKey.familyKey` | 4 | `.:128`, `memory_expected.go:54,65,78,248,266`, `placement_adapter.go:881,895` | `item4_evidence_upgrade_test.go` | Expected peak and custody |
| `96 memoryEvidenceKey.platformKey` | 3 | `.:128`, `memory_expected.go:81,266` | `item4_evidence_upgrade_test.go` | Expected peak and custody |
| `100 memoryMedian` | 8 | `gpu_sharing.go:220`, `memory_expected.go:283` | — | Expected peak and custody |
| `109 appendMemoryValue` | 6 | `gpu_sharing.go:218`, `.:131,134,135`, `memory_expected.go:56,57,82,85,87,90,94` | — | Expected peak and custody |
| `116 *memoryEvidence.observe` | 24 | `memory_evidence.go:190`, `memory_pools.go:410` | — | Expected peak and custody |
| `143 *memoryEvidence.restage` | 6 | `queue_writer.go:151` | — | Durable evidence |

</details>

<details>
<summary>memory_evidence.go (E)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `17 projectMemoryEvidence` | 17 | `.:189` | — | Expected peak and custody |
| `35 legacyMemoryEvidenceKey` | 10 | `.:20` | — | Expected peak and custody |
| `46 legacyWorkloadLimited` | 3 | `.:24` | — | Expected peak and custody |
| `50 memoryEvidenceExact` | 8 | `.:42`, `memory_pools.go:165` | — | Expected peak and custody |
| `59 memoryPlatform` | 10 | `gpu_sharing.go:171`, `.:40`, `memory_pools.go:165` | — | Expected peak and custody |
| `70 appendProjectedMemoryPeaks` | 23 | `gpu_sharing.go:171`, `.:26`, `memory_pools.go:382` | — | Measured attempt facts |
| `94 memoryValue` | 6 | `attempt_memory.go:64`, `job_resize.go:72`, `.:72,74,76,85`, `memory_expected.go:223`, `memory_learning.go:59`, `memory_pools.go:426` | — | Expected peak and custody |
| `103 memoryEvidenceSchema` | 2 | `.:172`, `shared_queue_cutover.go:419`, `shared_queue_member.go:230` | — | Expected peak and custody |
| `108 gpuSharingSchema` | 2 | `.:175`, `shared_queue_cutover.go:419`, `shared_queue_member.go:230` | — | Expected peak and custody |
| `111 memoryEvidenceRowKey` | 4 | `memory_estimator.go:66,75,125,132,137,138`, `.:116`, `memory_expected.go:59,60,83,97,98,245,261`, `memory_owners.go:29` | — | Durable evidence |
| `116 *memoryEvidence.write` | 5 | `memory_estimator.go:125,132,137,138`, `memory_expected.go:59,60,83,97,98,245,261`, `memory_owners.go:29` | — | Durable evidence |
| `122 *memoryEvidence.prepareWrite` | 41 | `.:193,251`, `usage.go:189` | — | Durable evidence |
| `166 loadMemoryEvidence` | 3 | `queue.go:566` | — | Durable evidence |
| `170 queueSQLiteWriter.loadMemoryEvidence` | 33 | `.:167`, `queue.go:568` | — | Durable evidence |
| `207 queueSQLiteWriter.seedXPUHighWater` | 54 | `.:183,201` | — | Expected peak and custody |
| `262 retainedXPUAllocation` | 26 | `.:219` | — | Expected peak and custody |
| `289 *memoryEvidence.readGPUSharing` | 21 | `.:180` | — | Durable evidence |
| `311 readMemoryEvidence` | 23 | `.:178` | `memory_pools_test.go` | Durable evidence |
| `335 *memoryEvidence.readMemoryEvidenceRow` | 26 | `.:328` | — | Durable evidence |

</details>

<details>
<summary>memory_expected.go (E)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `9 memoryV2Prefix` | 1 | `.:27`, `placement_adapter.go:74` | — | Expected peak and custody |
| `10 ownersRowPrefix` | 1 | `memory_evidence.go:135,337` | `item4_evidence_upgrade_test.go` | Expected peak and custody |
| `14 memoryRaise` | 4 | `memory_estimator.go:50`, `.:254` | — | Expected peak and custody |
| `19 memoryStopSample` | 6 | `.:404,414,428`, `memory_owners.go:37,183`, `placement_adapter.go:1209`, `priority_preemption.go:28` | — | Expected peak and custody |
| `26 memoryEvidenceKey.v2` | 4 | `.:53,64,76,182,237,252,265,389`, `placement_adapter.go:867` | `memory_pools_test.go` | Expected peak and custody |
| `31 learnsExpectedRAM` | 3 | `placement_adapter.go:1386` | — | Expected peak and custody |
| `35 *Queue.currentMemoryEvidence` | 9 | `gpu_sharing.go:67`, `host_memory_rebase.go:212`, `.:389`, `memory_owners.go:162,214,238`, `placement_adapter.go:52`, `planner_status.go:124,165` | `item4_evidence_upgrade_test.go`, `memory_pools_test.go`, `pool_custody_wording_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_test.go` | Expected peak and custody |
| `45 *memoryEvidence.observeExpected` | 3 | `.:367` | `memory_expected_test.go`, `memory_pools_test.go`, `pool_custody_wording_test.go`, `profile_target_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_test.go` | Expected peak and custody |
| `49 *memoryEvidence.observeCompletedRAM` | 13 | `.:364` | — | Expected peak and custody |
| `63 *memoryEvidence.completedRAMFloor` | 11 | `placement_adapter.go:855` | — | Expected peak and custody |
| `75 *memoryEvidence.observeExpectedInput` | 25 | `.:46,383` | `memory_expected_test.go` | Expected peak and custody |
| `101 needsXPUCardInputEvidence` | 4 | `.:377`, `placement_adapter.go:883` | — | Expected peak and custody |
| `109 xpuCardInput` | 19 | `.:183,378` | `memory_expected_test.go` | Expected peak and custody |
| `129 cardAudioSeconds` | 6 | `.:188,380` | — | Expected peak and custody |
| `139 memoryEvidenceSeries.cardSizeBand` | 40 | `.:188` | — | Expected peak and custody |
| `180 *memoryEvidence.expectedXPUCard` | 29 | `placement_adapter.go:887` | — | Expected peak and custody |
| `212 xpuAutoRAM` | 3 | `memory_evidence.go:237`, `.:387,440` | — | Expected peak and custody |
| `219 xpuRAMHighWater` | 16 | `memory_evidence.go:243`, `.:388,442` | — | Expected peak and custody |
| `236 *memoryEvidence.observeHighWater` | 14 | `memory_evidence.go:244`, `.:391,451` | — | Expected peak and custody |
| `251 *memoryEvidence.raiseExpected` | 12 | `.:453` | — | Expected peak and custody |
| `264 *memoryEvidence.expected` | 39 | `.:181` | — | Expected peak and custody |
| `304 memoryPoolReading` | 11 | `measured_card.go:45`, `measured_ram.go:72,92`, `memory_owners.go:142,188`, `placement_adapter.go:258,388,1216,1235` | — | Expected peak and custody |
| `318 memoryRunPool` | 4 | `.:323,331,332`, `memory_shadow_worker.go:351,352,359` | `exclusive_test.go`, `measured_ram_test.go`, `memory_expected_test.go`, `memory_pools_test.go` | Expected peak and custody |
| `323 *memoryRunPool.acceptedGB` | 6 | `.:226,366,371` | — | Expected peak and custody |
| `330 memoryRunPeaks` | 4 | `memory_envelope.go:17,149`, `memory_shadow_worker.go:361` | `memory_expected_test.go` | Measured attempt facts |
| `335 *Queue.recordPoolEvidence` | 64 | `queue.go:1849,1975` | — | Expected peak and custody |
| `400 *Queue.learnMemoryStop` | 66 | `.:358` | — | Expected peak and custody |
| `467 *Queue.retryMemoryStop` | 20 | `queue.go:1857,2043,2086` | — | Expected peak and custody |

</details>

<details>
<summary>memory_learning.go (E)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `5 memoryConstraintResult` | 18 | `attempt_resource.go:19`, `memory_envelope.go:134`, `memory_expected.go:387`, `.:37` | — | Expected peak and custody |
| `24 eligibleStorageSample` | 6 | `.:31,62,74`, `storage_envelope.go:264` | — | Measured storage |
| `31 *Queue.storageLearningSample` | 33 | `.:69`, `storage_envelope.go:295` | — | Measured storage |
| `65 *Queue.recordAttemptLearning` | 8 | `queue.go:2152` | — | Measured attempt facts and storage |
| `74 *Queue.recordStorageNeeds` | 36 | `.:70` | — | Measured storage |

</details>

<details>
<summary>memory_observation_identity.go (E)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `3 observationAllowance` | 7 | `work_history.go:288` | — | Expected peak and custody |
| `14 memoryIdentityUsable` | 3 | `observation_retention.go:11` | — | Expected peak and custody |

</details>

<details>
<summary>memory_owners.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `8 firstOwnersWindow` | 1 | `.:42` | — | Physical room and launch |
| `12 ownersProofCheckpoint` | 1 | `.:75` | — | Physical room and launch |
| `14 memoryOwnersHold` | 8 | `memory_estimator.go:67,86`, `.:27,32,37,55,59,176` | — | Physical room and launch |
| `23 ownersKey` | 3 | `host_memory_rebase.go:211`, `memory_expected.go:456`, `.:166,218,242` | `item4_evidence_upgrade_test.go` | Physical room and launch |
| `27 *memoryEvidence.writeOwners` | 4 | `host_memory_rebase.go:215`, `memory_expected.go:457`, `.:205` | — | Physical room and launch |
| `32 memoryOwnersHold.clearProof` | 4 | `host_memory_rebase.go:213`, `.:46,73,181` | — | Physical room and launch |
| `37 memoryOwnersHold.stopped` | 17 | `memory_expected.go:457`, `.:183` | — | Physical room and launch |
| `55 memoryOwnersHold.recentLapse` | 3 | `.:39,169` | — | Physical room and launch |
| `59 memoryOwnersHold.observeBelow` | 21 | `.:194` | — | Physical room and launch |
| `84 ramOwnersSample` | 7 | `.:92,93,126,131,151,153`, `status_read.go:316`, `types.go:677` | — | Physical room and launch |
| `92 ramOwnersReading` | 33 | `.:148,188` | — | Physical room and launch |
| `126 ramOwnersSample.fresh` | 4 | `.:150,223` | — | Physical room and launch |
| `131 ramOwnersSample.below` | 6 | `.:185,188,192,251` | — | Physical room and launch |
| `138 *Queue.observeMemoryOwners` | 70 | `queue_checkin.go:354` | — | Physical room and launch |
| `213 *Queue.ramOwnersDeduction` | 23 | `host_memory.go:98` | — | Physical room and launch |
| `237 *Queue.ramOwnersStatus` | 25 | `host_memory.go:105` | — | Physical room and launch |

</details>

<details>
<summary>memory_planning.go (E)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `7 memoryPlanningCache` | 12 | `machine_placement.go:326,347`, `.:52`, `queue.go:294` | — | Expected peak and custody |
| `20 memoryComponentKey` | 5 | `.:8,29,45` | — | Expected peak and custody |
| `28 *Queue.memoryObservationMachine` | 23 | `cpu_demand.go:133`, `work_history.go:158` | — | Expected peak and custody |
| `52 newMemoryPlanningCache` | 1 | `extension_qualification.go:245`, `placement_adapter.go:37`, `status_read.go:967`, `submission_advice.go:126` | `status_read_test.go` | Expected peak and custody |

</details>

<details>
<summary>memory_pools.go (E)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `10 pooledMemoryCapability` | 1 | `memory_admission.go:175`, `.:39,62,69`, `placement_adapter.go:1408`, `worker_attempts.go:1428` | `exclusive_test.go`, `memory_expected_test.go`, `memory_pools_test.go`, `pool_custody_wording_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_test.go` | Expected peak and custody |
| `11 sampledMemoryCapability` | 1 | `.:85`, `worker_attempts.go:1430` | `exclusive_test.go`, `memory_expected_test.go`, `memory_pools_test.go`, `pool_custody_wording_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_test.go` | Expected peak and custody |
| `15 MemoryPools` | 9 | `measured_card.go:27`, `memory_expected.go:400`, `.:25,42,48,116,170,284,490`, `memory_shadow_worker.go:292`, `placement_adapter.go:312,1387`, `types.go:422,611` | `item4_evidence_upgrade_test.go`, `memory_stop_test.go`, `pool_custody_wording_test.go`, `prelaunch_refusal_publication_test.go` | Selected attempt facts |
| `25 MemoryPools.launchRAMGB` | 12 | `engine.go:227`, `.:491,558` | — | Selected attempt facts |
| `38 pooledMemory` | 3 | `attempt_outcome.go:133`, `attempt_resource.go:23,28,32`, `engine.go:220`, `launch_capacity.go:70`, `machine_placement.go:216`, `measured_ram.go:38,59`, `memory_expected.go:340`, `.:105,205,271,317,332,400,517,598`, `memory_shadow_worker.go:305,335`, `memory_stop_worker.go:165,202`, `native_group.go:1311,1354`, `placement_adapter.go:773,787`, `queue.go:1302,1852,2083`, `rss_guard.go:278`, `worker.go:739,970,1448`, `worker_custodian.go:278` | — | Expected peak and custody |
| `42 memoryPools` | 8 | `attempt_resource.go:24`, `engine.go:223`, `launch_capacity.go:70`, `machine_placement.go:219,269`, `measured_ram.go:39,59`, `memory_expected.go:348,364`, `.:106,208,296,317,333,401,517,551,575,598`, `memory_shadow_worker.go:305,306,336`, `memory_stop_worker.go:165,187,202`, `placement_adapter.go:774,789`, `queue.go:1852,2083`, `rss_guard.go:279`, `worker.go:740,978,1883`, `worker_custodian.go:278` | — | Expected peak and custody |
| `51 *Job.restorePoolCustody` | 14 | `machine_placement.go:260,485`, `queue.go:2739` | — | Selected attempt facts |
| `66 memoryWaitReason` | 1 | `attempt_outcome.go:211`, `idle_slots.go:179`, `launch_capacity.go:71,104,105,137,141`, `.:567`, `queue.go:2039`, `worker_memory_refusal.go:53,96,105,108` | `memory_ceiling_test.go`, `prelaunch_refusal_publication_test.go` | Expected peak and custody |
| `68 workerUsesMemoryPools` | 3 | `.:82`, `queue_checkin.go:361` | — | Selected attempt facts |
| `73 workerMemoryReleaseReason` | 1 | `hold.go:98`, `.:83` | `memory_pools_test.go` | Expected peak and custody |
| `74 workerMemoryContainmentReason` | 1 | `hold.go:99`, `.:96` | `memory_pools_test.go` | Expected peak and custody |
| `77 workerMemoryHold` | 21 | `machine_placement.go:419`, `.:444`, `model_snapshot_resume.go:34`, `native_isolation_retry.go:69`, `placement_adapter.go:137`, `queue_checkin.go:410,426,502`, `worker_attempts.go:1641` | `memory_pools_test.go` | Expected peak and custody |
| `101 Worker.acceptMemoryOffer` | 26 | `engine.go:221`, `worker.go:539,1878`, `worker_attempts.go:958,1611` | `memory_pools_test.go` | Selected attempt facts |
| `128 pooledEvidenceKey` | 4 | `.:380,441` | `item4_evidence_upgrade_test.go`, `memory_expected_test.go`, `memory_pools_test.go`, `pool_custody_wording_test.go`, `profile_target_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_test.go` | Expected peak and custody |
| `133 pooledEvidenceReference` | 7 | `memory_expected.go:349`, `.:129`, `placement_adapter.go:1383` | — | Expected peak and custody |
| `141 pooledEvidenceKeyForExtension` | 26 | `memory_evidence.go:236`, `.:138`, `placement_adapter.go:853` | — | Expected peak and custody |
| `170 exclusiveRAM` | 3 | `machine_placement.go:220`, `.:317,597,598`, `placement_adapter.go:776` | — | Expected peak and custody |
| `174 unifiedCUDAProduction` | 3 | `memory_expected.go:363`, `placement_adapter.go:854` | — | Expected peak and custody |
| `181 admissionMemoryHints` | 13 | `.:204`, `placement_adapter.go:635,762`, `resource_basis.go:42` | — | Retire sizing path |
| `195 memoryHintApplies` | 7 | `.:209,217` | — | Retire sizing path |
| `203 memoryHintsFit` | 16 | `queue.go:2874` | — | Retire sizing path |
| `222 *Queue.pooledBaseKeep` | 13 | `.:237`, `queue_checkin.go:205` | — | Expected peak and custody |
| `236 *Queue.pooledKeep` | 18 | `measured_ram.go:101`, `memory_owners.go:230`, `.:267`, `memory_room.go:77`, `placement_adapter.go:353,1387`, `queue_checkin.go:207` | `measured_ram_test.go` | Expected peak and custody |
| `257 *Queue.poolAllowance` | 12 | `.:443`, `placement_adapter.go:354` | — | Expected peak and custody |
| `270 *Queue.poolCustodyAllows` | 11 | `start_deadline.go:359` | — | Expected peak and custody |
| `284 darwinFloorRAM` | 4 | `engine.go:226`, `.:298,311,314,597`, `placement_adapter.go:325,776` | — | Expected peak and custody |
| `289 *Queue.poolCustodyConflicts` | 31 | `.:275` | `pool_custody_wording_test.go` | Expected peak and custody |
| `321 pooledFootprint` | 9 | `host_memory.go:367`, `.:337` | — | Expected peak and custody |
| `331 pooledHostCharge` | 16 | `measured_ram.go:62`, `.:539` | — | Expected peak and custody |
| `348 retainPoolPeaks` | 22 | `host_memory.go:370`, `memory_expected.go:352,384,460,462`, `.:386,388` | `memory_expected_test.go` | Measured attempt facts |
| `371 *Queue.recordLegacyPoolEvidence` | 42 | `memory_expected.go:341,395,420` | — | Expected peak and custody |
| `414 *Queue.stagedMemoryEvidence` | 9 | `gpu_sharing.go:206`, `host_memory_rebase.go:215`, `memory_expected.go:364,367,383,391,449,455`, `memory_owners.go:205`, `.:395` | `profile_target_test.go` | Expected peak and custody |
| `424 pooledSampleLimited` | 4 | `attempt_memory.go:68`, `gpu_sharing.go:163`, `memory_envelope.go:140`, `memory_evidence.go:47`, `.:381` | — | Expected peak and custody |
| `429 *Queue.requeueLegacyMemoryPressure` | 39 | `memory_expected.go:481` | — | Retire sizing path |
| `472 HostRAMGate` | 6 | `engine.go:237`, `.:479,483,490,494,516`, `types.go:787`, `worker.go:1889`, `worker_attempts.go:92,127,146` | — | Physical room and launch |
| `479 HostRAMGate.valid` | 3 | `memory_owners.go:114`, `queue_checkin.go:223` | — | Physical room and launch |
| `483 HostRAMGate.available` | 6 | `.:491` | — | Physical room and launch |
| `490 HostRAMGate.check` | 3 | `engine.go:238`, `.:552`, `worker.go:1889` | — | Physical room and launch |
| `494 HostRAMGate.physicalRoom` | 3 | `engine.go:244` | — | Physical room and launch |
| `502 hostRAMGateAfter` | 11 | `launch_capacity.go:144`, `.:521` | — | Expected peak and custody |
| `516 *Queue.workerRAMGateFor` | 29 | `.:547` | — | Physical room and launch |
| `546 *Queue.workerRAMGate` | 16 | `placement_adapter.go:1074` | — | Physical room and launch |
| `563 checkMemoryPool` | 10 | `engine.go:227`, `measured_card.go:77,82`, `.:491,558,599,631,645`, `worker.go:744,757` | — | Physical room and launch |
| `574 localPooledAdmission` | 77 | `worker_attempts.go:976` | — | Physical room and launch |
| `652 memoryIntent` | 12 | `profile_target.go:232,395,401` | — | Retire sizing path |
| `665 declareMemory` | 1 | `types.go:353` | — | Expected peak and custody |
| `669 Spec.memoryOmitted` | 7 | `.:679`, `queue.go:912` | — | Retire sizing path |
| `678 *Queue.defaultMemory` | 8 | `queue.go:999`, `resolve.go:103` | — | Retire sizing path |
| `689 memoryFamily` | 14 | `.:165` | `queue_fixtures_test.go` | Expected peak and custody |

</details>

<details>
<summary>memory_pressure.go (E)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `5 memoryPressureCause` | 1 | `attempt_move.go:94,236`, `attempt_outcome.go:259`, `attempt_resource.go:13,33`, `diagnostics.go:187,396`, `host_avoidance.go:42`, `memory_envelope.go:125,132`, `memory_expected.go:355,405,478,484`, `memory_pools.go:372,454,462`, `.:40,41,53`, `memory_shadow_queue.go:355`, `placement_adapter.go:699,804,1241,1242`, `queue.go:1856,1984`, `status_view.go:395,396` | `attempt_move_test.go`, `container_refusal_linux_test.go`, `entry_coverage_test.go`, `job_pause_test.go`, `memory_stop_test.go`, `worker_move_scenario_test.go` | Expected peak and custody |
| `9 MemoryPoolStop` | 13 | `placement_adapter.go:1225`, `priority_preemption.go:29` | `attempt_move_test.go`, `worker_move_scenario_test.go` | Expected peak and custody |
| `24 DevicePoolStop` | 9 | `placement_adapter.go:1221`, `priority_preemption.go:30` | — | Expected peak and custody |
| `38 pressureStoppedBefore` | 9 | `placement_adapter.go:519` | — | Expected peak and custody |
| `50 legacyPoolPressureRetry` | 14 | — | — | Retire sizing path |

</details>

<details>
<summary>memory_room.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `10 *Queue.resolveHostAllowance` | 28 | `host_memory.go:79` | — | Physical room and launch |
| `39 hostLiveReading` | 6 | `.:49,65,72,73` | — | Physical room and launch |
| `49 *Queue.hostLiveCapacity` | 15 | `host_memory.go:96`, `measured_ram.go:132`, `placement_adapter.go:361,757` | — | Physical room and launch |
| `65 *Queue.workerLiveReading` | 6 | `.:50,55` | — | Physical room and launch |
| `72 *Queue.hostReading` | 34 | `.:66` | — | Physical room and launch |
| `107 hostMemorySample.freshAt` | 4 | `measured_ram.go:52`, `memory_pools.go:342`, `placement_adapter.go:382` | — | Physical room and launch |
| `116 *Queue.hostMemoryRoom` | 7 | `host_memory.go:97` | — | Physical room and launch |
| `127 *Queue.hostMemoryTerms` | 15 | `host_memory.go:109` | — | Physical room and launch |
| `143 *Queue.hostMemoryAllowanceSource` | 14 | `measured_ram.go:146`, `.:138` | — | Physical room and launch |
| `159 *Queue.hostRoomAfter` | 9 | `.:192` | — | Physical room and launch |
| `169 *Queue.jobRelease` | 19 | `.:163` | — | Physical room and launch |
| `190 *Queue.afterReleases` | 6 | `deadline_guidance.go:64` | — | Physical room and launch |

</details>

<details>
<summary>memory_shadow.go (F)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `11 memoryShadowProtocol` | 1 | `http.go:633,1194` | — | Measured attempt facts |
| `12 memoryShadowHeader` | 1 | `http.go:633,1194` | — | Measured attempt facts |
| `15 shadowLinuxCPU` | 1 | `.:37`, `memory_shadow_worker.go:83,186,293` | — | Measured attempt facts |
| `16 shadowLinuxDiscrete` | 1 | `.:39`, `memory_shadow_worker.go:33,89,195,201,208,353,356`, `memory_stop_worker.go:28,65,69,117,173` | — | Measured attempt facts |
| `17 shadowLinuxUnified` | 1 | `.:41`, `memory_shadow_worker.go:33,86,193,201,353`, `memory_stop_worker.go:55,75` | — | Measured attempt facts |
| `18 shadowDarwin` | 1 | `.:37`, `memory_shadow_worker.go:78,191,199` | — | Measured attempt facts |
| `19 shadowSynthetic` | 1 | `attempt_memory.go:286`, `.:37`, `memory_shadow_worker.go:74,189,199` | — | Measured attempt facts |
| `22 shadowMemoryCounters` | 3 | `.:28`, `memory_shadow_worker.go:31` | — | Measured attempt facts |
| `28 shadowFootprint` | 19 | `memory_shadow_worker.go:40,66` | — | Measured attempt facts |
| `48 shadowMemoryReading` | 8 | `host_memory.go:216`, `.:57,77,82,83,84`, `memory_shadow_worker.go:17,45,311`, `memory_stop_worker.go:130` | `memory_stop_test.go` | Measured attempt facts |
| `57 shadowMemoryReading.observe` | 19 | `memory_shadow_worker.go:43,47,51,56,59,64,67,68` | — | Measured attempt facts |
| `77 shadowMemoryReading.fresh` | 3 | `measured_card.go:89`, `memory_shadow_worker.go:313,351`, `memory_stop_worker.go:132,141` | — | Measured attempt facts |
| `81 shadowAttemptReading` | 5 | `memory_shadow_worker.go:14,24,94,181`, `types.go:918`, `worker_custodian.go:107` | `memory_stop_test.go` | Measured attempt facts |
| `87 MemoryShadowReport` | 10 | `.:214`, `memory_shadow_queue.go:29,42`, `memory_shadow_worker.go:103,109,111`, `profile_target.go:373`, `status_compact_view.go:51`, `status_read.go:315`, `types.go:675` | `memory_expected_test.go`, `memory_stop_test.go` | Measured attempt facts |
| `98 MemoryShadowPool.shortage` | 12 | `memory_shadow_queue.go:275` | — | Delete |
| `115 MemoryShadowPool.unattributedCardForecastLoss` | 6 | `.:104` | — | Delete |
| `122 MemoryShadowPool` | 16 | `memory_expected.go:304`, `memory_owners.go:92,139`, `.:88,98,115,151,175,184`, `memory_shadow_queue.go:54,69,220`, `memory_shadow_worker.go:112,146`, `placement_adapter.go:414` | `memory_expected_test.go`, `memory_stop_test.go` | Measured attempt facts |
| `139 MemoryShadowAttempt` | 11 | `measured_ram.go:70`, `.:136`, `memory_shadow_queue.go:69,70,269,296,310`, `memory_shadow_worker.go:249,292,311,312` | `measured_ram_test.go`, `memory_stop_test.go` | Measured attempt facts |
| `151 *MemoryShadowPool.sum` | 23 | `memory_shadow_worker.go:260` | `memory_expected_test.go`, `memory_stop_test.go` | Measured attempt facts |
| `175 *MemoryShadowPool.setSlack` | 8 | `.:171`, `memory_shadow_worker.go:257` | — | Measured attempt facts |
| `184 *MemoryShadowPool.forecast` | 29 | `memory_shadow_worker.go:279` | `memory_stop_test.go` | Measured attempt facts |
| `214 *MemoryShadowReport.lines` | 21 | `status_compact_view.go:389` | — | Measured attempt facts |
| `236 memoryShadowSettings` | 4 | `queue_checkin.go:212`, `types.go:863` | — | Measured attempt facts |

</details>

<details>
<summary>memory_shadow_queue.go (A)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `9 shadowWeek` | 1 | `.:190,317,329` | — | Delete |
| `11 MemoryShadowWeek` | 15 | `.:161,166,170,180,323,329,349` | — | Delete |
| `27 memoryShadowHost` | 4 | — | — | Delete |
| `32 shadowCandidate` | 5 | `.:43,57,62,69,71,90` | — | Delete |
| `38 shadowObservation` | 8 | `.:47,48,69,176,220`, `queue_checkin.go:127` | — | Delete |
| `47 *Queue.shadowObservation` | 21 | `queue_checkin.go:210` | — | Delete |
| `69 shadowObservation.victim` | 20 | `.:278` | — | Delete |
| `90 shadowCandidate.before` | 12 | `.:79` | — | Delete |
| `103 shadowOwnersHold` | 5 | `.:109,126,140` | — | Delete |
| `109 *shadowOwnersHold.observe` | 16 | `.:257` | — | Delete |
| `126 *shadowOwnersHold.raise` | 10 | `.:308` | — | Delete |
| `137 shadowPoolHistory` | 11 | `.:159,182,213,220` | — | Delete |
| `149 shadowRaise` | 3 | `.:144,213,292` | — | Delete |
| `153 shadowPoolKey` | 3 | `.:159,182,210` | — | Delete |
| `157 shadowQueueMonitor` | 8 | `.:166,176,220,323`, `queue.go:301` | — | Delete |
| `166 *shadowQueueMonitor.hour` | 9 | `.:233,282` | — | Delete |
| `176 *shadowQueueMonitor.observe` | 43 | `queue_checkin.go:523` | — | Delete |
| `220 *shadowQueueMonitor.observePool` | 102 | `.:216` | — | Delete |
| `323 *shadowQueueMonitor.week` | 25 | — | — | Delete |
| `349 *Queue.observeCurrentMemoryStops` | 25 | — | — | Delete |

</details>

<details>
<summary>memory_shadow_worker.go (F)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `12 shadowFootprintSampler` | 7 | `attempt_memory.go:374`, `.:23,343`, `worker.go:190` | — | Measured attempt facts |
| `23 *shadowFootprintSampler.observe` | 48 | `attempt_memory.go:271,287,393,413` | — | Measured attempt facts |
| `72 shadowPlatform` | 21 | `attempt_memory.go:230,379` | — | Measured attempt facts |
| `94 *process.shadowMemoryReading` | 6 | `worker_attempts.go:491`, `worker_custodian.go:771` | — | Measured attempt facts |
| `101 workerMemoryShadow` | 7 | `.:109`, `worker_attempts.go:1137` | `memory_stop_test.go` | Measured attempt facts |
| `109 *workerMemoryShadow.sample` | 179 | `worker_attempts.go:1508` | `memory_stop_test.go` | Measured attempt facts |
| `292 shadowRAMLendable` | 11 | `.:225` | — | Measured attempt facts |
| `304 stopExpectedRAM` | 6 | `.:214`, `memory_stop_worker.go:188` | — | Qualified stop and containment |
| `311 shadowAttempt` | 7 | `.:215,239` | — | Measured attempt facts |
| `319 stopExpectedCard` | 23 | `.:239`, `memory_stop_worker.go:223` | — | Qualified stop and containment |
| `343 *shadowFootprintSampler.finishPeak` | 21 | `attempt_memory.go:322,463` | — | Measured attempt facts |

</details>

<details>
<summary>memory_stop.go (F)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `3 memoryStopHeader` | 1 | `http.go:461,634,1119,1197` | — | Qualified stop and containment |
| `4 memoryStopProtocol` | 1 | `http.go:461,634,1119,1197` | — | Qualified stop and containment |
| `5 memoryStopSampleAgeHeader` | 1 | `http.go:463,1121` | — | Qualified stop and containment |
| `9 unifiedStopAttributionQualified` | 1 | `memory_expected.go:32`, `.:13`, `memory_stop_worker.go:76` | — | Qualified stop and containment |
| `11 usesAttemptStopForecast` | 4 | `memory_pools.go:249`, `memory_pressure.go:58` | — | Qualified stop and containment |

</details>

<details>
<summary>memory_stop_worker.go (F)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `12 memoryStopProbe` | 4 | `.:17,27,74,77,93,105` | — | Qualified stop and containment |
| `17 memoryStopProbe.keepGB` | 6 | `.:42,60,94,105` | — | Qualified stop and containment |
| `27 memoryStopProbes` | 7 | `.:36,75`, `worker_custodian.go:278` | — | Qualified stop and containment |
| `35 qualifiedStopKeep` | 9 | `.:65,69,117,173` | — | Qualified stop and containment |
| `45 ramStopKeep` | 28 | `memory_pools.go:247,250`, `memory_shadow_worker.go:118`, `.:163`, `placement_adapter.go:132` | — | Qualified stop and containment |
| `74 unifiedCUDAStopProbe` | 7 | `.:53,177` | — | Qualified stop and containment |
| `85 darwinStopKeep` | 11 | `measured_ram.go:13`, `memory_pools.go:242,244`, `.:175`, `worker_attempts.go:1432` | `measured_ram_test.go` | Qualified stop and containment |
| `97 linuxCPUStopKeep` | 10 | `memory_pools.go:247`, `memory_shadow_worker.go:120`, `.:171` | — | Qualified stop and containment |
| `108 cardStopKeep` | 11 | `measured_card.go:24,80`, `memory_shadow_worker.go:163`, `.:193,205`, `queue_checkin.go:219`, `worker_attempts.go:1438` | — | Qualified stop and containment |
| `123 immediateMemoryStop` | 6 | `attempt_memory.go:228,375,376,385`, `.:130,152,162,169,181,188,198,200,203,207,213,220,223` | — | Qualified stop and containment |
| `130 immediateMemoryStop.sample` | 21 | `attempt_memory.go:289,415,421` | — | Qualified stop and containment |
| `152 immediateMemoryStop.samplePeriod` | 9 | `.:132,141` | — | Qualified stop and containment |
| `162 Worker.immediateRAMStop` | 28 | `attempt_memory.go:231,380` | `measured_ram_test.go` | Qualified stop and containment |
| `191 Worker.cardStopReserve` | 6 | `memory_pools.go:644`, `worker_inventory.go:407,453` | — | Qualified stop and containment |
| `198 Worker.immediateCardStop` | 28 | `attempt_memory.go:382` | — | Qualified stop and containment |
| `227 Worker.supportsMemoryStops` | 3 | `memory_shadow_worker.go:117,162`, `.:180,192,206`, `worker_attempts.go:1438`, `worker_custodian.go:277` | — | Qualified stop and containment |

</details>

<details>
<summary>placement_adapter.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `35 *Queue.placementSnapshot` | 45 | `.:1120`, `planner_status.go:33` | — | Planner, exact launch and facts |
| `81 *Queue.placementPolicy` | 21 | `adaptive_fairness.go:53`, `.:44`, `planner_status.go:125,166` | — | Planner, exact launch and facts |
| `105 *Queue.placementService` | 18 | `.:70` | — | Planner, exact launch and facts |
| `126 *Queue.placementMachine` | 141 | `.:49`, `planner_status.go:113,140` | — | Planner, exact launch and facts |
| `270 *Queue.placementReleases` | 62 | `.:69`, `planner_status.go:125` | `pool_custody_wording_test.go` | Planner, exact launch and facts |
| `333 *Queue.liveRelease` | 4 | `.:172,282` | — | Planner, exact launch and facts |
| `339 *Queue.attemptDevices` | 9 | `.:252` | — | Planner, exact launch and facts |
| `352 *Queue.placementRAM` | 59 | `.:217` | `memory_room_test.go` | Planner, exact launch and facts |
| `414 *Queue.placementSample` | 25 | `.:259,389` | — | Planner, exact launch and facts |
| `441 *Queue.queueWait` | 24 | `.:60` | — | Planner, exact launch and facts |
| `467 holdWait` | 20 | `.:449,1040` | — | Planner, exact launch and facts |
| `490 *Queue.releasedMoveDemands` | 21 | `.:51` | — | Planner, exact launch and facts |
| `512 *Queue.placementJob` | 156 | `.:65`, `planner_status.go:114,128,157` | — | Planner, exact launch and facts |
| `671 *Queue.earlierAttempts` | 36 | `.:655` | — | Planner, exact launch and facts |
| `711 *Queue.portableSave` | 21 | `.:664` | — | Planner, exact launch and facts |
| `734 environmentNeeded` | 3 | `.:591` | — | Planner, exact launch and facts |
| `740 *Queue.liveAttempt` | 78 | `.:663` | — | Planner, exact launch and facts |
| `821 placementPlatform` | 11 | `.:310,689,752,843` | — | Planner, exact launch and facts |
| `839 *Queue.learnedRuns` | 62 | `.:66`, `planner_status.go:124,165` | `memory_expected_test.go` | Planner, exact launch and facts |
| `903 evidenceRuns` | 14 | `.:891,895` | — | Planner, exact launch and facts |
| `918 sizingPlatform` | 6 | `.:844` | — | Planner, exact launch and facts |
| `927 *Queue.sizingViews` | 32 | `.:842` | — | Planner, exact launch and facts |
| `962 *Queue.barViews` | 23 | `.:601,1429` | — | Planner, exact launch and facts |
| `990 *Queue.placementBar` | 20 | `.:596` | — | Planner, exact launch and facts |
| `1011 *Queue.placementTarget` | 25 | `.:609,1267` | — | Planner, exact launch and facts |
| `1038 *Queue.viewBar` | 65 | `.:615` | — | Planner, exact launch and facts |
| `1104 failedPreparation` | 11 | `.:1090` | — | Planner, exact launch and facts |
| `1119 *Queue.planPlacement` | 17 | `planner_snapshot.go:14`, `queue.go:1540`, `start_deadline.go:159` | — | Planner, exact launch and facts |
| `1140 *Queue.applyStops` | 64 | `planner_snapshot.go:16`, `queue.go:1543` | — | Planner, exact launch and facts |
| `1207 *Queue.applyMemoryStop` | 42 | `.:1166` | — | Planner, exact launch and facts |
| `1253 *Queue.applyOffers` | 38 | `planner_snapshot.go:17` | — | Planner, exact launch and facts |
| `1292 *Queue.plannedPreparation` | 13 | `.:623,1268` | — | Planner, exact launch and facts |
| `1308 *Queue.revokePreparations` | 25 | `planner_snapshot.go:15`, `queue.go:1542` | — | Planner, exact launch and facts |
| `1336 startView` | 12 | `cache_references.go:181`, `memory_admission.go:174`, `.:750,1266,1281`, `planner_status.go:137` | — | Planner, exact launch and facts |
| `1352 *Queue.startCandidate` | 27 | `.:1282` | — | Planner, exact launch and facts |
| `1382 *Queue.setStartMemory` | 33 | `.:1286` | — | Planner, exact launch and facts |
| `1418 *Queue.redeliverPreparation` | 21 | `queue_checkin.go:434` | — | Planner, exact launch and facts |

</details>

<details>
<summary>planner_snapshot.go (W)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `10 *Queue.checkinPlannerOffers` | 9 | `machine_placement.go:426`, `queue_checkin.go:503` | — | Report and fenced plan |
| `20 *Queue.observePlacementHealth` | 42 | `queue.go:1541` | — | Report and fenced plan |

</details>

<details>
<summary>process_memory_darwin.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `15 localProcessMemory` | 31 | `process_memory_owned.go:83`, `worker_probes.go:14` | — | Measured probe or reader |
| `48 rusageMaxRSSBytes` | 1 | `attempt_memory.go:341` | — | Measured probe or reader |
| `50 readDarwinProcessPressure` | 27 | `.:30` | — | Measured probe or reader |
| `89 ownedResidentFromTable` | 11 | `process_memory_libproc_darwin.go:86` | — | Measured probe or reader |
| `103 ownedPairFromTable` | 61 | `.:97`, `process_memory_libproc_darwin.go:99` | — | Measured probe or reader |

</details>

<details>
<summary>process_memory_growth.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `20 *processMemoryGrowth.observe` | 15 | `attempt_memory.go:282,783` | — | Measured probe or reader |

</details>

<details>
<summary>process_memory_libproc.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `10 darwinFastOwnedResident` | 1 | `process_memory_darwin.go:19` | — | Measured probe or reader |
| `12 darwinFastPressure` | 1 | `process_memory_darwin.go:27` | — | Measured probe or reader |
| `14 darwinAvailableRAM` | 1 | `gpu_memory.go:271` | — | Measured probe or reader |
| `18 darwinOwnedFootprintProbe` | 1 | `process_memory_darwin.go:24` | — | Measured probe or reader |

</details>

<details>
<summary>process_memory_libproc_darwin.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `81 darwinFastOwnedResident` | 7 | `process_memory_darwin.go:19` | — | Measured probe or reader |
| `94 darwinFastOwnedFootprint` | 11 | `.:159` | — | Measured probe or reader |
| `106 darwinProcRows` | 8 | `.:86,99` | — | Measured probe or reader |
| `115 libprocFootprint` | 8 | `.:99` | — | Measured probe or reader |
| `124 libprocResident` | 8 | `.:86` | — | Measured probe or reader |
| `133 darwinFastPressure` | 14 | `process_memory_darwin.go:27` | — | Measured probe or reader |
| `148 darwinAvailableRAM` | 7 | `gpu_memory.go:271`, `.:141` | — | Measured probe or reader |
| `156 darwinOwnedFootprintProbe` | 6 | `process_memory_darwin.go:24` | — | Measured probe or reader |

</details>

<details>
<summary>process_memory_other.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `14 localProcessMemory` | 1 | `process_memory_owned.go:83`, `worker_probes.go:14` | — | Measured probe or reader |
| `16 darwinAvailableRAM` | 1 | `gpu_memory.go:271` | — | Measured probe or reader |
| `19 rusageMaxRSSBytes` | 1 | `attempt_memory.go:341` | — | Measured probe or reader |

</details>

<details>
<summary>process_memory_owned.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `22 ownedSessionResident` | 8 | `process_memory_darwin.go:22`, `.:85` | — | Measured probe or reader |
| `31 sampleOwnedResident` | 48 | `.:24` | — | Measured probe or reader |
| `81 localDevProcessMemory` | 7 | `worker_probes.go:15` | — | Measured probe or reader |

</details>

<details>
<summary>production_admission.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `12 ProductionBackoff` | 4 | `.:61`, `types.go:572` | — | Planner and production facts |
| `18 measuredSetupSeconds` | 29 | `placement_adapter.go:659`, `.:77,165` | `planner_swap_review_test.go` | Planner and production facts |
| `48 *Queue.recordProductionBackoff` | 26 | `placement_adapter.go:1150,1174` | — | Planner and production facts |
| `75 productionBackoffInterval` | 7 | `.:59` | — | Planner and production facts |
| `83 productionGapKey` | 4 | `memory_planning.go:17`, `.:100,104,116,122` | — | Planner and production facts |
| `95 *Queue.productionGapReason` | 8 | `.:162` | — | Planner and production facts |
| `104 *Queue.pendingProductionGap` | 17 | `.:101` | — | Planner and production facts |
| `122 *Queue.findPendingProductionGap` | 25 | `.:109,114` | — | Planner and production facts |
| `150 *Queue.productionAdmissionHold` | 50 | `host_launch.go:311`, `placement_adapter.go:1068`, `production_hold.go:340` | — | Planner and production facts |
| `204 *Queue.productionArrival` | 41 | `.:190` | — | Planner and production facts |
| `248 *Queue.productionRemaining` | 11 | `.:222` | — | Planner and production facts |

</details>

<details>
<summary>profile_target.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `62 *Queue.targetFitReason` | 154 | `.:241,322`, `resolve.go:388` | — | Planner, exact launch and facts |
| `219 *Queue.nativeQualificationRefusal` | 29 | `placement_support.go:123` | — | Planner, exact launch and facts |
| `251 *Queue.resolveQualification` | 29 | `native_isolation_retry.go:75`, `resolve.go:415` | — | Planner, exact launch and facts |
| `288 executionTargetShapeMatches` | 12 | `placement_preferences.go:122` | — | Planner, exact launch and facts |
| `301 *Queue.qualifiedTarget` | 3 | `entry_coverage.go:182`, `queue.go:1165`, `reservation.go:128` | — | Planner, exact launch and facts |
| `305 *Queue.qualifiedTargetSized` | 3 | `.:302` | — | Planner, exact launch and facts |
| `309 *Queue.qualifiedTargetMemory` | 33 | `.:306` | — | Planner, exact launch and facts |
| `346 *Queue.evaluateTargets` | 3 | `native_isolation_retry.go:65`, `resolve.go:342` | — | Planner, exact launch and facts |
| `350 *Queue.evaluateTargetsMemory` | 66 | `.:312,347` | — | Planner, exact launch and facts |

</details>

<details>
<summary>queue.go (L)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `42 batchRelease` | 5 | `.:109,1992,1999` | — | Lifecycle transaction |
| `48 state` | 83 | `cache_references.go:104,116,121`, `control_clock.go:231`, `idle_history.go:182,185`, `memory_evidence.go:166,170,207`, `observation_prefix.go:61`, `.:273,524`, `queue_catalog.go:124,135,136`, `queue_persistence.go:775`, `queue_records.go:351,390`, `read_snapshot.go:261,583,585,591,593,598,600,609,664,672,685,687,693,702,704,705,715,717,725,776,786,828,832,975,1015,1018,1041,1047,1059,1227`, `status_compact.go:321,334,336,371,415`, `status_read.go:306,422,625,652`, `submission_advice.go:17,156`, `usage.go:273,281` | `queue_checkin_contention_test.go`, `queue_persistence_test.go`, `queue_root_recovery_test.go`, `queue_startup_scale_test.go`, `queue_wal_checkpoint_test.go`, `queue_write_test.go` | Lifecycle transaction |
| `131 Queue` | 172 | `adaptive_fairness.go:36`, `alert_recovery.go:39`, `application_progress.go:111`, `attempt_history.go:72`, `attempt_liveness.go:60,102`, `attempt_move.go:168,207,259,326,335,348`, `attempt_resources.go:450`, `attempt_stall.go:57,70`, `attempt_stop_observation.go:19`, `availability.go:290,305,312,342`, `batch_room.go:12`, `cache_references.go:77,121,148,153,175,219,266,276`, `cancellation.go:34,43,45,78,131,160,176,193,229,241,306,383,408,444,475,476,510,527`, `checkpoint_direct.go:39,116`, `checkpoint_files.go:58,78,301,392`, `checkpoint_input_expiry.go:44,56,71,96,130`, `checkpoint_layout.go:48,88,99,141`, `checkpoint_legacy_compat.go:17`, `checkpoint_local.go:86,108,153,164,165,180`, `checkpoint_ownership.go:27,106,186,191`, `checkpoint_recovery.go:43,51`, `checkpoint_target.go:100,118,140,159`, `command_discovery.go:131`, `completion.go:37,55`, `completion_placement.go:21`, `completion_webhook.go:69,81,98,120,142,170,215`, `component_exclusion.go:102,142,152,158,169,219`, `control_clock.go:17,45,49,65,69,84,107,111,125,152,156,170,194,205,228,229,262`, `control_service.go:54`, `cpu_demand.go:64,96,122`, `deadline_guidance.go:25`, `dev.go:55,86`, `device_fault.go:580`, `device_maintenance.go:33,72,114,133`, `device_recovery.go:128`, `device_use.go:23,40`, `disk_headroom.go:50,89,118,133,143,197,401,423,450,482,503`, `efficiency_utilization.go:21`, `enrollment.go:54`, `enrollment_release.go:38,44,50,68,91,106`, `enrollment_ticket.go:36,58`, `entry_coverage.go:82,88,100,117,130,140,156`, `environment_dead_end.go:7`, `environment_failure.go:125,221,244,248,278`, `environment_readback.go:34`, `environments.go:298,504,510,529,554,572,586,1683,1762`, `environments_prune.go:97`, `evidence_budget.go:146,155,165,169,178`, `extension_bundle_store.go:228,311,383,405`, `extension_composition.go:196`, `extension_prepare.go:50,85,282,361`, `extension_qualification.go:111,125,169,180,206,232,241,287,292,299,355,385,416,462,587,689`, `extensions.go:343,390,403`, `external_memory.go:88,246`, `fairness.go:52,71,144,161,165,169,203,212,220,235,254,258,263,281`, `fan_out.go:163,191,201,219,240,274`, `fault_evidence.go:210`, `file_checkpoint.go:38,76`, `file_retention.go:47,67,80,165,190,200,241,253,260,270,307,339,417,429,441,455,471,524`, `files.go:105,159,162,182,242,253,300,316,828,847`, `fleet_adoption.go:57,92`, `fleet_critical.go:21`, `fleet_freshness.go:33,60,70,78,86`, `fleet_handover.go:12,38`, `fleet_http.go:178,185`, `fleet_queue_runtime.go:27,42,77,95,134,145,155`, `fleet_start.go:20,29,42,152,167,197,220,255,267`, `fleet_upgrade.go:142,160,309,359,371,395,418,434,442,452,458,482,493,509,573,607,642,817,833,853,914,935,959,974,1003,1007,1033,1050,1102,1111,1137`, `gpu_sharing.go:66,97,141,158,202`, `health_alerts.go:88,153,164,170,193,197,198,211,258,320,381,441,463,492,571,602,615`, `health_incidents.go:22,53,72`, `health_remaining.go:10,27,122,151`, `history_retention.go:65,87,101,256,271,321,341`, `host_avoidance.go:18,48,66,80,88`, `host_cpu.go:96,134,203,237,245`, `host_disable_queue.go:5,17`, `host_health_delivery.go:20,40,65,86,105,127`, `host_hygiene.go:520,540`, `host_hygiene_queue.go:53,101`, `host_interruptions.go:23`, `host_launch.go:72,93,99,106,111,122,146,150,154,359,378,482,494`, `host_maintenance.go:92,99,154,194,213,231,235,250,409,427,431,461`, `host_memory.go:54,357,377,382`, `host_memory_budget.go:22`, `host_memory_rebase.go:54,68,84,93`, `host_obligations.go:21,27,45`, `http.go:24,837`, `idle_history.go:133,207,254`, `idle_slot_report.go:14`, `idle_slots.go:74`, `idle_storage.go:36,89,106,238`, `inventory_observation.go:76,167`, `job_ledger.go:51,110,259,327,345,413,439`, `job_pause.go:40,46,49,115,131,155,188`, `job_resize.go:32`, `job_runtime.go:16`, `jobfiles_adapter.go:19,48`, `launch_capacity.go:38,65,101,111,122,159`, `log_retention.go:14,32,66`, `machine_placement.go:24,71,83,236,278,322,377,436,449,482`, `maintenance_relations.go:34,45,57,70,120`, `measured_card.go:43`, `measured_host_memory.go:16,32,63`, `measured_ram.go:17,65,84,90`, `memory_admission.go:75,123,153,165,209`, `memory_envelope.go:109`, `memory_expected.go:35,335,400,467`, `memory_learning.go:31,65,74`, `memory_owners.go:138,213,237`, `memory_planning.go:28`, `memory_pools.go:222,236,257,270,289,371,414,429,516,546,678`, `memory_room.go:10,49,65,72,116,127,143,159,169,190`, `memory_shadow_queue.go:47,349`, `model_snapshots.go:172`, `native_check_failure.go:30`, `native_isolation_retry.go:47,61,83,128`, `notify_destination.go:60,65`, `notify_receivers.go:73,134,140,149`, `observation_limit.go:42`, `observation_prefix.go:61,87`, `onboarding_nas_identity.go:76`, `output_delivery.go:85,172`, `payload_disk_pressure.go:70`, `piece_dependency.go:88,103,138`, `placement_adapter.go:35,81,105,126,270,333,339,352,414,441,490,512,671,711,740,839,927,962,990,1011,1038,1119,1140,1207,1253,1292,1308,1352,1382,1418`, `placement_status.go:148`, `placement_support.go:38,44`, `placement_wait.go:24,47`, `planner_snapshot.go:10,20`, `planner_status.go:16,32,42,107,135`, `portability.go:105,180,204`, `priority_policy.go:151,157,163,184,190,197,204,232,239`, `priority_preemption.go:17,39,67,78,81,91,101`, `privacy.go:30,34,126`, `production_admission.go:48,95,104,122,150,204,248`, `production_drain.go:18,42`, `production_hold.go:116,125,136,163,190,212,232,236,262,267,271,282,286,345`, `profile_target.go:62,219,251,301,305,309,346,350,418`, `project_parity.go:119,142,182,216,249,269,307,321,328,336,399,426,447,494,507,555,600,635`, `publication_timings.go:117`, `.:304,323,328,331,340,349,352,463,524,643,653,665,678,688,711,740,744,748,756,782,791,815,821,826,1222,1232,1357,1376,1387,1395,1404,1548,1550,1605,1612,1619,1641,1789,1799,2184,2189,2203,2218,2220,2234,2365,2371,2385,2442,2551,2585,2589,2598,2666,2692,2815,2857,2872`, `queue_catalog.go:23,45,62,94`, `queue_checkin.go:15,19,29,37,54,555`, `queue_cold_records.go:19,35,63,91`, `queue_contact.go:58,77,106,121,170,178,279,317,332,339,350,386,395`, `queue_http_request.go:167`, `queue_persistence.go:33,195,202,407,505,585,756,775`, `queue_records.go:11,99,161,175,200,205,223,232,254,272,293,323,337,340,394,448,468`, `queue_service.go:76,176`, `queue_shutdown.go:24,34,103`, `queue_sleep.go:10,34,41`, `queue_writer.go:40,44,48,52,98,137,158,170,221,236,397,447,451,459`, `read_snapshot.go:296,302,322,393,489,498,527,535,558,568,887,888,896,898,929,971,987,989,1014,1059,1063,1070,1118`, `rejected_requests.go:62`, `request_budget.go:213`, `request_health.go:194`, `reservation.go:75,116,166,174,217,241,288,327,374,409`, `resolve.go:75,79,249,284,339`, `resolve_files.go:17`, `resolve_nas.go:49`, `resolve_native.go:11`, `resource_basis.go:111`, `scarce_host_yield.go:75,100,113,120`, `schedule.go:5,13,21,37`, `scratch_retention.go:85,95,115,119,360`, `shared_host.go:44,54,117,133`, `shared_host_pressure.go:59,125,137,161,174`, `shared_host_yield.go:20,81,95`, `shared_input_capacity.go:230,267`, `shared_input_recovery.go:48,69,113`, `shared_queue_member.go:39,87,496,516,540`, `start_deadline.go:78,103,110,121,143,267,286,298,314,334,354,373,377`, `start_refusal.go:10,39,52,124`, `status_compact.go:35,71,238,386,411,412`, `status_history.go:17`, `status_options.go:39,119`, `status_read.go:89,97,105,112,133,156,172,178,182,281,287,337,347,358,362,375,625,652,678,693,699,707,813,833,837,868,872,966`, `status_view.go:280,343,385,402,416,425,486`, `storage_envelope.go:135,213,288`, `storage_family.go:17,63,94`, `storage_probe.go:273,292`, `submission.go:74`, `submission_advice.go:11,17,28,35,36,66,137`, `tool_inventory.go:66`, `usage.go:77,82,120,181,254,263,273,281,289`, `variant_status.go:45,55,102,109,143,156`, `wait_index.go:95,147`, `wall_time.go:47,62,79,104,114`, `work_history.go:137,291,328,337,356,364`, `worker_data.go:472`, `worker_removal.go:28,54`, `worker_restart.go:67,88,95,108`, `worker_roots.go:266` | `attempt_memory_facts_test.go`, `attempt_move_test.go`, `cancellation_test.go`, `checkin_fixture_test.go`, `checkpoint_files_test.go`, `checkpoint_local_test.go`, `checkpoint_stop_dev_test.go`, `completion_webhook_test.go`, `control_clock_test.go`, `dev_clock_test.go`, `dev_probes_test.go`, `disk_sweep_dev_test.go`, `disk_sweep_review2_test.go`, `disk_sweep_review_test.go`, `entry_coverage_test.go`, `extensions_test.go`, `file_retention_test.go`, `file_upload_test.go`, `fleet_http_request_timing_test.go`, `fleet_upgrade_test.go`, `health_alerts_test.go`, `health_incidents_test.go`, `host_avoidance_test.go`, `host_maintenance_test.go`, `item4_evidence_upgrade_test.go`, `job_ledger_test.go`, `job_pause_test.go`, `job_record_codec_test.go`, `job_runtime_test.go`, `learned_memory_test.go`, `machine_placement_test.go`, `maintenance_helpers_test.go`, `memory_admission_test.go`, `memory_expected_test.go`, `native_group_test.go`, `off_limits_start_test.go`, `output_delivery_test.go`, `priority_preemption_test.go`, `queue_catalog_test.go`, `queue_checkin_contention_test.go`, `queue_fixtures_test.go`, `queue_logs_test.go`, `queue_persistence_test.go`, `queue_records_audit_test.go`, `queue_root_recovery_test.go`, `queue_sleep_test.go`, `queue_status_read_test.go`, `queue_test.go`, `queue_write_test.go`, `queue_writer_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_guard_test.go`, `rank_reclaim_round3_test.go`, `rank_reclaim_test.go`, `read_mutex_test.go`, `read_snapshot_test.go`, `request_budget_test.go`, `reservation_test.go`, `runtime_helpers_test.go`, `shared_host_pressure_test.go`, `shared_host_test.go`, `shared_queue_fencing_test.go`, `shared_queue_member_test.go`, `status_compact_test.go`, `status_options_test.go`, `status_view_test.go`, `storage_envelope_test.go`, `submit_verification_test.go`, `work_history_test.go`, `worker_move_scenario_test.go`, `worker_test.go` | Lifecycle transaction |
| `304 *Queue.capturedRead` | 9 | `read_snapshot.go:952`, `status_compact.go:389`, `status_read.go:587` | — | Committed view |
| `314 ID` | 7 | `client_adaptive.go:323`, `command_process.go:29`, `enrollment.go:86`, `enrollment_upgrade.go:138`, `enrollment_workflow.go:263`, `environments.go:771`, `extension_check.go:143`, `fan_out.go:182,256`, `fleet_queue_runtime.go:88`, `fleet_start.go:92`, `fleet_upgrade.go:202`, `health_alerts.go:222,234,590`, `host_launch.go:81`, `host_telemetry_capture.go:107`, `install.go:886,904`, `install_preserve.go:417,529`, `native_group.go:587`, `notify_receivers.go:80`, `.:1108`, `queue_http_request.go:172`, `resolve_nas.go:93`, `shared_host_environment.go:48`, `shared_queue_cutover.go:403`, `shared_queue_member.go:199`, `shared_queue_postgres.go:201`, `shared_queue_rows.go:286`, `submission.go:88`, `worker.go:959,962,1728`, `worker_attempts.go:936,1253`, `worker_custodian.go:265`, `worker_custodian_gate.go:39`, `worker_preparation.go:23` | `d5_cgroup_test.go`, `fleet_normal_test.go`, `host_launch_test.go`, `host_maintenance_test.go`, `machine_worker_test.go`, `memory_ceiling_test.go`, `native_namespace_signal_linux_test.go`, `output_publication_test.go`, `prelaunch_refusal_publication_test.go`, `save_exit_deadline_test.go`, `shared_queue_fencing_test.go`, `shared_queue_postgres_test.go`, `shared_queue_snapshot_test.go`, `worker_custodian_linux_test.go`, `worker_custodian_unit_test.go`, `worker_recovery_test.go` | Lifecycle transaction |
| `323 QueueOption` | 1 | `checkpoint_layout.go:47`, `checkpoint_ownership.go:105`, `files.go:158,181`, `health_alerts.go:163`, `notify_destination.go:59,64`, `notify_receivers.go:133`, `.:327,339,348,352,463`, `queue_service.go:73,163`, `shared_queue_member.go:38,376` | `shared_queue_fencing_test.go`, `shared_queue_member_test.go` | Lifecycle transaction |
| `327 WithStartupTrace` | 3 | `queue_service.go:163` | `queue_startup_scale_test.go` | Rows and startup |
| `331 *Queue.traceStartup` | 5 | `.:542,574,595,621,622,628`, `queue_persistence.go:73,82,174` | — | Rows and startup |
| `339 WithFileStore` | 5 | `dev.go:128`, `queue_service.go:73`, `shared_queue_cutover.go:452`, `shared_queue_member.go:376` | `checkpoint_files_test.go`, `checkpoint_restart_test.go`, `file_transfer_test.go`, `internal/placement/differential_test.go`, `item4_evidence_upgrade_test.go`, `queue_cold_records_test.go`, `scenario_backend_test.go`, `shared_queue_cutover_test.go`, `shared_queue_fencing_test.go`, `shared_queue_service_test.go` | Rows and startup |
| `348 WithCheckpointAvailability` | 3 | — | `checkpoint_files_test.go`, `checkpoint_restart_test.go`, `file_transfer_test.go`, `internal/placement/differential_test.go`, `item4_evidence_upgrade_test.go`, `queue_checkin_contention_test.go`, `queue_debug_test.go`, `queue_wal_checkpoint_test.go`, `scenario_backend_test.go`, `wait_index_test.go` | Rows and startup |
| `352 Open` | 3 | `dev.go:128`, `queue_service.go:181` | `attempt_memory_facts_test.go`, `attempt_protocol_test.go`, `cancellation_test.go`, `checkpoint_files_test.go`, `checkpoint_restart_test.go`, `cmd/myce/removed_credential_test.go`, `cmd/myce/status_test.go`, `completion_webhook_test.go`, `dev_probes_test.go`, `enrollment_release_test.go`, `file_transfer_test.go`, `fleet_normal_test.go`, `internal/cli/submit_test.go`, `internal/placement/differential_test.go`, `internal/submission/receipt_test.go`, `item4_evidence_upgrade_test.go`, `job_record_codec_test.go`, `learned_memory_test.go`, `liveness_test.go`, `memory_pools_test.go`, `priority_preemption_test.go`, `production_retry_test.go`, `queue_checkin_contention_test.go`, `queue_cold_records_test.go`, `queue_cutover_test.go`, `queue_debug_test.go`, `queue_fixtures_test.go`, `queue_persistence_test.go`, `queue_root_recovery_test.go`, `queue_shutdown_test.go`, `queue_snapshot_io_test.go`, `queue_startup_scale_test.go`, `queue_status_read_test.go`, `queue_test.go`, `queue_wal_checkpoint_test.go`, `queue_write_test.go`, `rank_reclaim_guard_test.go`, `scenario_backend_test.go`, `shared_queue_cutover_test.go`, `shared_queue_service_test.go`, `status_compact_test.go`, `wait_index_test.go` | Rows and startup |
| `356 lockQueueDatabase` | 11 | `.:482`, `shared_queue_cutover.go:102`, `shared_queue_member.go:180` | `shared_queue_fencing_test.go` | Lifecycle transaction |
| `371 privateQueueFiles` | 32 | `.:434,455` | — | Lifecycle transaction |
| `408 privateStateDirs` | 24 | `.:470` | — | Lifecycle transaction |
| `433 openQueueSQLite` | 29 | `.:504`, `shared_queue_cutover.go:146,166,375,414`, `shared_queue_member.go:192,441` | `queue_startup_scale_test.go`, `queue_writer_test.go`, `shared_queue_fencing_test.go`, `shared_queue_postgres_test.go`, `shared_queue_snapshot_test.go` | Rows and startup |
| `463 openQueue` | 177 | `.:353`, `shared_queue_cutover.go:452`, `shared_queue_member.go:377` | `queue_writer_test.go`, `shared_queue_fencing_test.go` | Rows and startup |
| `643 *Queue.SetRestartGrace` | 9 | `queue_service.go:151` | `liveness_test.go`, `production_retry_test.go` | Lifecycle transaction |
| `653 *Queue.beginRestartGrace` | 6 | `.:603,648` | — | Lifecycle transaction |
| `665 *Queue.SetProductionInfrastructureRetries` | 10 | `dev.go:136`, `queue_service.go:148` | — | Lifecycle transaction |
| `678 *Queue.SetLossTimeouts` | 10 | `queue_service.go:152` | `control_clock_test.go`, `host_maintenance_test.go`, `priority_preemption_test.go`, `production_admission_test.go` | Lifecycle transaction |
| `688 *Queue.machineLossTimeout` | 18 | `adaptive_fairness.go:114`, `attempt_stop_observation.go:22,29,42`, `control_clock.go:46,113`, `external_memory.go:121`, `idle_history.go:225`, `.:1363,1461,1469`, `queue_contact.go:130,351`, `usage.go:143` | `control_clock_test.go`, `fleet_upgrade_test.go`, `queue_contact_test.go` | Lifecycle transaction |
| `711 *Queue.custodyLossTimeout` | 27 | `.:689` | — | Lifecycle transaction |
| `740 *Queue.checkpointsAvailable` | 1 | `checkpoint_direct.go:132`, `placement_adapter.go:457`, `.:766,2258,2722` | — | Lifecycle transaction |
| `744 *Queue.sharedFilesReady` | 3 | `extension_bundle_store.go:232`, `file_checkpoint.go:46`, `host_launch.go:202`, `placement_adapter.go:141`, `.:748,880,993,1678,1751`, `queue_checkin.go:420`, `read_snapshot.go:902`, `shared_queue_member.go:723` | — | Lifecycle transaction |
| `748 *Queue.sharedFileHold` | 1 | `host_launch.go:202`, `placement_adapter.go:460`, `.:757,2623`, `start_deadline.go:356` | — | Lifecycle transaction |
| `750 jobNeedsSharedFiles` | 5 | `extension_bundle_store.go:221`, `.:748` | — | Lifecycle transaction |
| `756 *Queue.checkpointReady` | 12 | `machine_placement.go:397`, `placement_adapter.go:1077,1355`, `queue_checkin.go:493` | `checkpoint_migration_test.go` | Lifecycle transaction |
| `771 checkpointAvailable` | 8 | `.:1571`, `shared_queue_member.go:552`, `storage_probe.go:304` | — | Lifecycle transaction |
| `782 *Queue.BeginShutdown` | 8 | `dev.go:305`, `.:793`, `queue_service.go:210,232`, `queue_shutdown.go:104`, `shared_queue_member.go:573` | `queue_shutdown_test.go`, `shared_queue_cutover_test.go` | Lifecycle transaction |
| `791 *Queue.Close` | 23 | `dev.go:137,142,146,151,157,165,171,183,311`, `queue_service.go:185`, `shared_queue_cutover.go:465`, `shared_queue_member.go:396,582` | `attempt_memory_facts_test.go`, `attempt_protocol_test.go`, `cancellation_test.go`, `checkpoint_files_test.go`, `checkpoint_restart_test.go`, `cmd/myce/removed_credential_test.go`, `cmd/myce/status_test.go`, `completion_webhook_test.go`, `dev_probes_test.go`, `enrollment_release_test.go`, `file_transfer_test.go`, `fleet_normal_test.go`, `internal/cli/submit_test.go`, `internal/placement/differential_test.go`, `internal/submission/receipt_test.go`, `item4_evidence_upgrade_test.go`, `job_record_codec_test.go`, `learned_memory_test.go`, `liveness_test.go`, `memory_pools_test.go`, `priority_preemption_test.go`, `production_retry_test.go`, `queue_checkin_contention_test.go`, `queue_cold_records_test.go`, `queue_cutover_test.go`, `queue_debug_test.go`, `queue_fixtures_test.go`, `queue_persistence_test.go`, `queue_root_recovery_test.go`, `queue_shutdown_test.go`, `queue_snapshot_io_test.go`, `queue_startup_scale_test.go`, `queue_status_read_test.go`, `queue_test.go`, `queue_wal_checkpoint_test.go`, `queue_write_test.go`, `queue_writer_test.go`, `rank_reclaim_guard_test.go`, `scenario_backend_test.go`, `shared_queue_cutover_test.go`, `shared_queue_fencing_test.go`, `shared_queue_service_test.go`, `status_compact_test.go`, `wait_index_test.go` | Lifecycle transaction |
| `815 *Queue.Submit` | 3 | — | `exclusive_test.go`, `files_test.go`, `placement_steering_test.go`, `profile_target_test.go`, `queue_persistence_test.go`, `queue_test.go`, `shared_queue_fencing_test.go` | Lifecycle transaction |
| `821 *Queue.SubmitContext` | 3 | `.:816` | — | Lifecycle transaction |
| `826 *Queue.submitContext` | 389 | `.:822`, `submission_advice.go:13` | `completion_webhook_test.go` | Lifecycle transaction |
| `1218 workerLossReason` | 3 | `.:1256` | — | Lifecycle transaction |
| `1222 *Queue.retry` | 8 | `attempt_move.go:344`, `host_disable_queue.go:49`, `memory_expected.go:476`, `.:1513,1859,2023,2103,2131` | — | Lifecycle transaction |
| `1232 *Queue.requeue` | 116 | `attempt_move.go:297,337`, `entry_coverage.go:183`, `launch_capacity.go:119`, `memory_expected.go:478`, `memory_pools.go:454,462`, `.:1228,2004,2010,2017,2033,2047,2049,2073,2111,2113,2115`, `start_refusal.go:59` | `checkpoint_files_test.go`, `checkpoint_local_test.go`, `checkpoint_restart_test.go`, `job_pause_test.go`, `memory_admission_test.go` | Lifecycle transaction |
| `1348 currentAttemptCopy` | 9 | `attempt_move.go:117,145,309`, `attempt_stop.go:40`, `checkpoint_direct.go:102`, `host_maintenance.go:148`, `jobfiles_adapter.go:82`, `production_admission.go:67`, `start_deadline.go:131,224`, `status_view.go:394` | `attempt_move_test.go` | Lifecycle transaction |
| `1357 *Queue.fleetQuiet` | 16 | `.:1452`, `queue_checkin.go:335` | — | Lifecycle transaction |
| `1376 *Queue.maintain` | 3 | `component_exclusion.go:211`, `dev_clock.go:87`, `device_maintenance.go:107`, `fleet_http.go:67`, `host_maintenance.go:205`, `job_pause.go:55`, `.:1200,1389,1584,1870,1879,1916,2177,2191,2225`, `worker_removal.go:75`, `worker_restart.go:69` | `control_clock_test.go`, `maintenance_relations_test.go`, `queue_contact_test.go`, `queue_shutdown_test.go`, `queue_writer_test.go`, `reservation_test.go` | Due facts and planning |
| `1387 *Queue.maintainGate` | 7 | `host_launch.go:175`, `.:1868,2175,2608` | — | Due facts and planning |
| `1395 *Queue.gatePlanningMatters` | 8 | `host_launch.go:363,366`, `.:2608` | — | Due facts and planning |
| `1404 *Queue.maintainPass` | 143 | `.:1377,1392`, `queue_checkin.go:387` | — | Due facts and planning |
| `1548 *Queue.Tick` | 1 | — | `attempt_move_test.go`, `control_clock_test.go`, `fleet_upgrade_test.go`, `internal/placement/differential_test.go`, `item4_evidence_upgrade_test.go`, `job_pause_test.go`, `launch_capacity_test.go`, `liveness_test.go`, `memory_admission_test.go`, `production_pause_test.go`, `production_retry_test.go`, `queue_records_ledger_test.go`, `queue_shutdown_test.go`, `queue_snapshot_io_test.go`, `queue_test.go`, `scenario_backend_test.go` | Due facts and planning |
| `1550 *Queue.TickContext` | 55 | `http.go:862`, `.:1548`, `usage.go:257` | — | Due facts and planning |
| `1605 *Queue.current` | 7 | `extension_bundle_store.go:291`, `host_launch.go:183`, `job_ledger.go:265`, `.:1744,1793,1875,1915,1933,2389,2609`, `scarce_host_yield.go:103` | — | Lifecycle transaction |
| `1612 *Queue.Complete` | 3 | — | `attempt_move_test.go`, `attempt_protocol_test.go`, `attempt_release_test.go`, `checkpoint_direct_test.go`, `checkpoint_failure_test.go`, `checkpoint_restart_test.go`, `current_protocol_test.go`, `entry_coverage_test.go`, `file_upload_test.go`, `fleet_normal_test.go`, `host_maintenance_test.go`, `internal/submission/receipt_test.go`, `job_pause_test.go`, `job_record_codec_test.go`, `launch_capacity_test.go`, `machine_placement_test.go`, `measured_ram_test.go`, `memory_admission_test.go`, `memory_ceiling_test.go`, `memory_expected_test.go`, `memory_pools_test.go`, `priority_preemption_test.go`, `production_admission_test.go`, `production_pause_test.go`, `production_retry_test.go`, `queue_history_test.go`, `queue_persistence_test.go`, `queue_records_ledger_test.go`, `queue_sleep_test.go`, `queue_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_guard_test.go`, `save_exit_deadline_test.go`, `scarce_host_yield_test.go`, `shared_host_pressure_test.go`, `stale_replay_release_test.go`, `startup_device_oom_test.go`, `unified_production_preemption_test.go`, `worker_custodian_linux_test.go` | Lifecycle transaction |
| `1619 *Queue.CompleteContext` | 3 | `.:1613` | `attempt_move_test.go` | Lifecycle transaction |
| `1623 successfulLeaveResult` | 3 | `.:1638,1851,1865,2018,2148` | — | Lifecycle transaction |
| `1629 localFilesSignalBeforeExit` | 5 | `.:1624,1937` | — | Lifecycle transaction |
| `1635 completionStateAllowsVerification` | 5 | `.:1663,1758` | — | Lifecycle transaction |
| `1641 *Queue.completeContext` | 148 | `http.go:540`, `.:1620` | — | Lifecycle transaction |
| `1789 *Queue.retainLaunchCapacityRefusal` | 9 | `.:1651,1754,1803` | — | Lifecycle transaction |
| `1799 *Queue.complete` | 385 | `.:1775` | — | Lifecycle transaction |
| `2184 *Queue.Leave` | 4 | — | `attempt_move_test.go`, `attempt_protocol_test.go` | Lifecycle transaction |
| `2189 *Queue.leave` | 13 | `http.go:579`, `.:2185` | — | Lifecycle transaction |
| `2203 *Queue.leaveMachine` | 15 | `.:2196`, `worker_removal.go:82` | — | Lifecycle transaction |
| `2218 *Queue.Snapshot` | 1 | — | `dev_probes_test.go`, `owner_freeze_test.go`, `queue_disk_io_repro_test.go`, `queue_test.go`, `worker_test.go` | Committed view |
| `2220 *Queue.snapshot` | 12 | `.:2218` | — | Committed view |
| `2234 *Queue.projectSnapshot` | 130 | `.:2225`, `status_history.go:84`, `status_read.go:889,920` | `status_read_test.go` | Committed view |
| `2365 *Queue.AppendLog` | 3 | `http.go:554` | `queue_test.go` | Lifecycle transaction |
| `2371 *Queue.appendLogBatch` | 13 | `http.go:561` | — | Lifecycle transaction |
| `2385 *Queue.appendLogs` | 50 | `.:2366,2382` | — | Lifecycle transaction |
| `2436 Log` | 5 | `internal/cli/logs.go:32`, `internal/cli/run_wait.go:51`, `client_logs.go:15,42,44,69`, `.:2442,2461,2479,2481,2496` | `cmd/myce/dev_probes_test.go`, `http_test.go`, `queue_logs_test.go` | Lifecycle transaction |
| `2442 *Queue.Logs` | 59 | `http.go:421` | `owner_freeze_test.go`, `queue_logs_test.go`, `queue_test.go` | Committed view |
| `2502 contains` | 8 | `environment_dead_end.go:58`, `fairness.go:228,270`, `input_transfer.go:82`, `model_snapshot_resume.go:22,25,80`, `native_network.go:6,15,18,39,52`, `owner_signals_linux_probe.go:78,121,160`, `placement_preferences.go:81,167`, `profile_target.go:90,93,119,357`, `.:760,764,2946`, `schedule.go:67`, `staging_cause.go:179,189,192,201,205`, `status_history.go:93`, `status_options.go:80`, `status_read.go:927`, `types.go:257`, `worker_data.go:61,64` | — | Lifecycle transaction |
| `2511 cloneJob` | 22 | `fan_out.go:169,242`, `job_pause.go:107`, `machine_placement.go:398`, `output_delivery.go:285`, `portability.go:183`, `privacy.go:176`, `.:873,900,1158,1202,2991`, `queue_checkin.go:496`, `queue_cold_records.go:67`, `queue_records.go:239,315`, `resolve.go:92`, `status_view.go:346`, `submission.go:103` | `consumer_contract_test.go`, `fleet_upgrade_test.go`, `queue_test.go`, `read_mutex_test.go`, `wire_schema_test.go` | Rows and startup |
| `2533 cloneMachine` | 16 | `host_maintenance.go:285`, `queue_checkin.go:83`, `status_view.go:488`, `worker_attempts.go:1269` | `fleet_normal_test.go`, `fleet_upgrade_test.go` | Rows and startup |
| `2551 *Queue.markStarted` | 34 | `.:2652,2794` | — | Lifecycle transaction |
| `2585 *Queue.Started` | 4 | — | `attempt_move_test.go`, `attempt_release_test.go`, `checkpoint_failure_test.go`, `completion_webhook_test.go`, `control_clock_test.go`, `entry_coverage_test.go`, `exclusive_test.go`, `fleet_upgrade_test.go`, `host_maintenance_test.go`, `internal/submission/receipt_test.go`, `job_pause_test.go`, `job_record_codec_test.go`, `launch_capacity_test.go`, `liveness_test.go`, `machine_placement_test.go`, `measured_ram_test.go`, `memory_admission_test.go`, `memory_expected_test.go`, `memory_pools_test.go`, `memory_room_test.go`, `off_limits_start_test.go`, `pool_custody_wording_test.go`, `preparation_preemption_test.go`, `priority_preemption_test.go`, `production_admission_test.go`, `production_pause_test.go`, `production_retry_test.go`, `queue_contact_test.go`, `queue_history_test.go`, `queue_shutdown_test.go`, `queue_sleep_test.go`, `queue_write_test.go`, `queue_writer_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_guard_test.go`, `rank_reclaim_test.go`, `save_exit_deadline_test.go`, `scarce_host_yield_test.go`, `shared_host_pressure_test.go`, `shared_host_test.go`, `startup_device_oom_test.go`, `unified_production_preemption_test.go`, `work_history_test.go`, `worker_custodian_linux_test.go` | Lifecycle transaction |
| `2589 *Queue.startedWithWallTime` | 3 | `.:2586` | — | Lifecycle transaction |
| `2593 workerStartedRequest` | 4 | `http.go:513`, `.:2590,2598`, `worker_start_deadline.go:174` | — | Lifecycle transaction |
| `2598 *Queue.startedWithCustody` | 67 | `http.go:517`, `.:2590` | — | Lifecycle transaction |
| `2666 *Queue.renewRecoveryStartWindow` | 17 | `.:1287` | — | Lifecycle transaction |
| `2684 attemptProgress` | 6 | `machine_placement.go:377`, `.:2692`, `queue_checkin.go:90` | — | Lifecycle transaction |
| `2692 *Queue.reconcileAttemptReport` | 115 | `machine_placement.go:381`, `queue_checkin.go:468` | — | Lifecycle transaction |
| `2815 *Queue.unheldCopyStops` | 40 | `queue_checkin.go:275` | — | Lifecycle transaction |
| `2857 *Queue.workerHasOtherAttempt` | 13 | `machine_placement.go:488` | — | Lifecycle transaction |
| `2872 *Queue.assign` | 123 | `placement_adapter.go:1287` | — | Lifecycle transaction |

</details>

<details>
<summary>queue_catalog.go (S)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `16 durableWorkObservation` | 6 | `queue_persistence.go:371` | `queue_records_audit_test.go` | Rows and startup |
| `23 *Queue.touchCatalog` | 21 | `evidence_budget.go:287,333`, `extensions.go:379`, `external_memory.go:100,108`, `host_memory_rebase.go:80,205`, `memory_learning.go:107`, `queue_records.go:370,373,376,379`, `storage_envelope.go:317`, `work_history.go:360` | `disk_demand_floor_test.go`, `queue_catalog_test.go`, `queue_persistence_test.go`, `queue_records_test.go`, `status_compact_test.go` | Rows and startup |
| `45 *Queue.catalogValue` | 16 | `.:30`, `queue_persistence.go:364` | `queue_records_audit_test.go` | Rows and startup |
| `62 *Queue.restoreCatalogs` | 31 | `queue_records.go:412` | — | Overlay and row edits |
| `94 *Queue.touchMachine` | 14 | `environment_failure.go:234`, `inventory_observation.go:80,173`, `launch_capacity.go:75`, `queue.go:1441,1462,1961,2094,2108,2204,2429`, `queue_checkin.go:301,338,506`, `queue_records.go:384`, `queue_sleep.go:61`, `worker_removal.go:97` | `checkpoint_restart_test.go`, `host_maintenance_test.go`, `launch_capacity_test.go`, `queue_records_test.go`, `status_compact_test.go`, `status_view_test.go` | Rows and startup |
| `112 undoMachine` | 9 | `.:100` | — | Overlay and row edits |
| `124 queueBase` | 9 | `queue_persistence.go:246`, `queue_records.go:347`, `read_snapshot.go:303` | — | Rows and startup |

</details>

<details>
<summary>queue_checkin.go (W)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `15 *Queue.CheckinKeyed` | 3 | — | `internal/submission/receipt_test.go`, `job_pause_test.go`, `queue_sleep_test.go`, `queue_writer_test.go`, `shared_queue_fencing_test.go` | Report and fenced plan |
| `19 *Queue.CheckinKeyedContext` | 8 | `.:16` | `checkin_fixture_test.go` | Report and fenced plan |
| `29 *Queue.checkinContext` | 3 | `.:23` | — | Grouped writer |
| `37 *Queue.checkinResponseContext` | 16 | `http.go:480`, `.:30` | — | Grouped writer |
| `54 *Queue.processCheckinContext` | 496 | `.:46` | — | Report and fenced plan |
| `555 *Queue.mayReadLegacyCheckpoint` | 16 | `.:91` | — | Grouped writer |

</details>

<details>
<summary>queue_cold_records.go (S)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `19 *Queue.coldRecordCandidate` | 15 | `.:36` | — | Rows and startup |
| `35 *Queue.compactColdRecord` | 24 | `read_snapshot.go:347` | — | Rows and startup |
| `63 *Queue.coldReadRecord` | 24 | `read_snapshot.go:351` | — | Rows and startup |
| `91 *Queue.readColdQueueRecord` | 9 | `evidence_budget.go:264` | — | Rows and startup |
| `101 coldQueueRecord.matches` | 3 | `queue_persistence.go:214` | `queue_cold_records_test.go` | Rows and startup |
| `105 coldQueueRecord.fieldMatches` | 4 | `queue_persistence.go:623` | — | Rows and startup |

</details>

<details>
<summary>queue_contact.go (L)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `13 workerContact` | 21 | `control_clock.go:217,220,232`, `queue.go:248,598,600`, `.:48,58,62,136,140,233,237`, `queue_writer.go:176`, `read_snapshot.go:991` | — | Lifecycle transaction |
| `35 checkinContact` | 8 | `control_clock.go:125,247`, `.:15,88,121,161,178,181,184,216`, `read_snapshot.go:1000`, `types.go:840`, `worker_restart.go:108` | — | Lifecycle transaction |
| `48 contactTransaction` | 1 | `queue.go:282`, `.:77`, `queue_writer.go:127,148,176` | — | Lifecycle transaction |
| `50 contactEvidence` | 6 | `queue.go:52`, `.:126,128`, `queue_persistence.go:514` | — | Lifecycle transaction |
| `58 *Queue.editContact` | 18 | `.:111,138,173`, `worker_removal.go:105` | — | Lifecycle transaction |
| `77 *Queue.rollbackContacts` | 25 | `queue_writer.go:163` | — | Lifecycle transaction |
| `106 *Queue.startNetworkRecovery` | 11 | `queue_checkin.go:336` | — | Lifecycle transaction |
| `121 *Queue.acceptContactPeriod` | 45 | `queue_checkin.go:350` | — | Lifecycle transaction |
| `170 *Queue.discontinueContactCadence` | 7 | `queue.go:1464`, `queue_checkin.go:342`, `queue_sleep.go:64`, `worker_restart.go:115` | — | Lifecycle transaction |
| `178 *Queue.trackWorkerCheckin` | 86 | `http.go:468`, `queue_checkin.go:20` | `runtime_helpers_test.go` | Lifecycle transaction |
| `270 workerPoll` | 4 | `queue.go:249`, `.:286,290,300,317,318,320` | — | Lifecycle transaction |
| `279 *Queue.trackWorkerPoll` | 35 | `events.go:42` | — | Lifecycle transaction |
| `317 *Queue.cloneWorkerPolls` | 11 | `control_clock.go:255`, `read_snapshot.go:1008` | — | Rows and startup |
| `332 *Queue.lastContact` | 3 | `control_clock.go:220`, `queue.go:1461`, `resolve.go:398`, `shared_host_pressure.go:153` | `queue_contact_test.go` | Lifecycle transaction |
| `339 *Queue.checkinDeliveryUpper` | 8 | `shared_host_pressure.go:92` | — | Lifecycle transaction |
| `350 *Queue.contactTime` | 28 | `control_clock.go:113`, `.:333` | — | Lifecycle transaction |
| `386 *Queue.checkinStallBound` | 7 | `.:376` | `control_clock_test.go` | Lifecycle transaction |
| `395 *Queue.checkinContact` | 24 | `.:355` | — | Lifecycle transaction |

</details>

<details>
<summary>queue_debug.go (H)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `15 queueDebugListener` | 40 | `queue_service.go:47` | `queue_debug_test.go` | Loopback debug |

</details>

<details>
<summary>queue_devices.go (W)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `13 CheckQueueGPUDescriptors` | 6 | `queue_service.go:55` | — | Grouped writer |
| `20 checkQueueGPUDescriptors` | 20 | `.:17` | `queue_devices_test.go` | Grouped writer |

</details>

<details>
<summary>queue_http_request.go (H)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `15 requestContext` | 6 | `cancellation.go:46,79`, `enrollment.go:55`, `enrollment_release.go:107`, `enrollment_ticket.go:37,59`, `environment_failure.go:222`, `environments.go:1763`, `extension_bundle_store.go:51,54,229`, `extension_prepare.go:362`, `extensions.go:344,391`, `fleet_upgrade.go:166,1051`, `history_retention.go:102`, `host_maintenance.go:195,214`, `job_ledger.go:111,264`, `job_pause.go:44,47`, `log_retention.go:33`, `portability.go:106`, `priority_policy.go:198,240`, `project_parity.go:498,513,564`, `queue.go:1554,2185,2225,2228,2366,2443,2590`, `queue_contact.go:194,204,214,226,243`, `read_snapshot.go:930`, `status_read.go:183,369,581,589,608,708,838,858,873,899`, `usage.go:255,264,295`, `worker_restart.go:68` | — | Committed read or Tx |
| `22 requestLock` | 4 | `enrollment.go:57`, `enrollment_release.go:155`, `enrollment_ticket.go:48,63,114`, `environments.go:1765`, `events.go:47`, `evidence_budget.go:218,266,347,368,398`, `extensions.go:393`, `host_maintenance.go:216`, `log_retention.go:35,55`, `priority_policy.go:200`, `project_parity.go:498`, `queue.go:879,2387`, `queue_checkin.go:94` | `queue_mutex_test.go` | Committed read or Tx |
| `27 requestReadLock` | 7 | `cache_references.go:220,289`, `checkpoint_files.go:266`, `enrollment_release.go:109`, `environments_prune.go:98`, `evidence_budget.go:199`, `extension_bundle_store.go:231`, `extension_prepare.go:364`, `extensions.go:354`, `file_checkpoint.go:45`, `fleet_http.go:40,54,87,121`, `job_ledger.go:130`, `queue.go:1559,1658,2445`, `queue_contact.go:194`, `shared_input_recovery.go:86`, `usage.go:280` | `queue_mutex_test.go` | Committed read or Tx |
| `36 requestObservationLock` | 6 | `history_retention.go:106`, `read_snapshot.go:940,1131`, `status_compact.go:401`, `status_read.go:227,369,742`, `submission_advice.go:138` | — | Committed read or Tx |
| `43 holdMS` | 1 | `.:121,192`, `queue_wal_checkpoint.go:109` | — | Route evidence |
| `68 *requestLatencies.record` | 17 | `.:184` | — | API and service |
| `86 latencyPercentile` | 10 | `.:113,121` | — | Route evidence |
| `98 *requestLatencies.p99` | 17 | `http.go:54` | — | API and service |
| `116 *requestLatencies.snapshot` | 11 | `status_history.go:87`, `status_read.go:922` | `queue_disk_io_repro_test.go`, `request_timing_test.go` | API and service |
| `135 *requestResponse.recordRejection` | 5 | — | — | Route evidence |
| `141 *requestResponse.Unwrap` | 1 | — | — | API and service |
| `142 *requestResponse.WriteHeader` | 10 | `.:154,160` | — | API and service |
| `152 *requestResponse.Write` | 6 | — | — | API and service |
| `158 *requestResponse.Flush` | 6 | — | — | API and service |
| `167 *Queue.measureRequests` | 31 | `http.go:590` | `request_health_test.go` | Route evidence |
| `207 newRequestMux` | 3 | `http.go:33` | `fleet_http_request_timing_test.go` | API and service |
| `210 *requestMux.HandleFunc` | 4 | `cache_references.go:29,43`, `component_exclusion.go:241,244,248`, `dev_clock.go:61,64`, `device_maintenance.go:147`, `enrollment.go:47`, `enrollment_release.go:132,153`, `enrollment_ticket.go:79,80`, `files.go:348,354,369,381,382,383,384,385,386,387`, `fleet_http.go:31,39,51,81,107,114`, `host_maintenance.go:388,397`, `http.go:52,57,60,71,80,88,92,100,123,128,139,143,144,153,154,187,256,261,310,360,361,362,372,382,390,410,411,424,491,498,505,512,520,528,542,549,556,563,572,582`, `notify_receivers.go:158`, `priority_policy.go:317,318`, `project_parity.go:675,676,677`, `scratch_retention.go:38,60`, `shared_input_recovery.go:20,29`, `wait_index.go:280` | — | API and service |
| `215 *requestMux.ServeHTTP` | 13 | `http.go:642,662,671` | `fleet_http_request_timing_test.go` | API and service |
| `235 startStatusProjection` | 6 | `queue.go:2327` | — | API and service |
| `241 *statusProjectionSample.measure` | 7 | `queue.go:2328,2352`, `.:252` | — | API and service |
| `248 *statusProjectionSample.finish` | 11 | `queue.go:2359` | — | API and service |

</details>

<details>
<summary>queue_mutex.go (W)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `50 *turnLock.slot` | 4 | `.:54,55,58` | — | Grouped writer |
| `54 *turnLock.Lock` | 1 | `.:72` | — | Grouped writer |
| `55 *turnLock.Unlock` | 1 | `.:106,130` | — | Grouped writer |
| `56 *turnLock.TryLock` | 8 | `.:126` | — | Grouped writer |
| `65 *queueMutex.progress` | 3 | `http.go:53` | `queue_checkin_contention_test.go`, `queue_wal_checkpoint_test.go`, `queue_write_test.go`, `queue_writer_test.go` | Grouped writer |
| `69 *queueMutex.Lock` | 8 | `completion_webhook.go:171`, `component_exclusion.go:153,159`, `dev.go:246,273`, `environment_readback.go:36`, `file_retention.go:169`, `files.go:170`, `fleet_queue_runtime.go:82`, `health_alerts.go:465,484`, `log_retention.go:18`, `notify_receivers.go:85`, `onboarding_nas_identity.go:81`, `output_delivery.go:228,294`, `queue.go:644,669,682,799`, `queue_writer.go:237,452`, `resolve_files.go:40`, `resolve_nas.go:50`, `shared_queue_member.go:528`, `wait_index.go:96` | `completion_webhook_test.go`, `consumer_contract_test.go`, `control_clock_test.go`, `host_maintenance_test.go`, `http_test.go`, `item4_evidence_upgrade_test.go`, `job_record_codec_test.go`, `off_limits_start_test.go`, `pool_custody_wording_test.go`, `prelaunch_refusal_publication_test.go`, `queue_contact_test.go`, `queue_history_test.go`, `queue_shutdown_test.go`, `queue_test.go`, `queue_writer_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_test.go`, `read_mutex_test.go`, `shared_host_test.go`, `shared_queue_credential_format_test.go`, `status_compact_test.go`, `wait_index_test.go` | Grouped writer |
| `78 *queueMutex.acquired` | 12 | `.:75,120,133,145` | — | Delete |
| `91 *queueMutex.released` | 12 | `.:105,123` | — | Delete |
| `104 *queueMutex.Unlock` | 4 | `completion_webhook.go:173`, `component_exclusion.go:154,160`, `dev.go:251,283`, `environment_readback.go:63`, `file_retention.go:170`, `files.go:171`, `fleet_queue_runtime.go:83`, `health_alerts.go:467,486`, `log_retention.go:26`, `notify_receivers.go:85,102`, `onboarding_nas_identity.go:83`, `output_delivery.go:230,297`, `queue.go:645,670,683,800`, `queue_writer.go:238,452,455`, `read_snapshot.go:572`, `resolve_files.go:46`, `resolve_nas.go:51`, `shared_queue_member.go:529`, `wait_index.go:97` | `completion_webhook_test.go`, `consumer_contract_test.go`, `control_clock_test.go`, `host_maintenance_test.go`, `http_test.go`, `item4_evidence_upgrade_test.go`, `job_record_codec_test.go`, `off_limits_start_test.go`, `pool_custody_wording_test.go`, `prelaunch_refusal_publication_test.go`, `queue_contact_test.go`, `queue_fixtures_test.go`, `queue_history_test.go`, `queue_logs_test.go`, `queue_mutex_test.go`, `queue_shutdown_test.go`, `queue_test.go`, `queue_writer_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_test.go`, `read_mutex_test.go`, `shared_host_test.go`, `shared_queue_credential_format_test.go`, `status_compact_test.go`, `wait_index_test.go` | Grouped writer |
| `109 *queueMutex.RLock` | 13 | `checkpoint_direct.go:45`, `checkpoint_files.go:117`, `completion_webhook.go:175`, `extension_bundle_store.go:384`, `file_checkpoint.go:77`, `file_retention.go:442,476,487,491,507`, `files.go:257,320,392,439,851`, `health_alerts.go:494`, `jobfiles_adapter.go:52`, `output_delivery.go:86,175`, `scratch_retention.go:361`, `shared_queue_cutover.go:457`, `shared_queue_member.go:522,722` | `checkpoint_migration_test.go`, `completion_webhook_test.go`, `disk_demand_floor_test.go`, `queue_history_test.go`, `queue_mutex_test.go`, `queue_test.go`, `queue_writer_test.go`, `scratch_retention_test.go`, `worker_move_scenario_test.go` | Grouped writer |
| `123 *queueMutex.RUnlock` | 1 | `checkpoint_direct.go:48`, `checkpoint_files.go:119`, `completion_webhook.go:190`, `extension_bundle_store.go:387`, `file_checkpoint.go:81`, `file_retention.go:443,478,489,492,513`, `files.go:260,322,394,441,851,854`, `health_alerts.go:500`, `jobfiles_adapter.go:54`, `output_delivery.go:91,186`, `scratch_retention.go:361,364`, `shared_queue_cutover.go:464`, `shared_queue_member.go:524,724` | `checkpoint_migration_test.go`, `completion_webhook_test.go`, `disk_demand_floor_test.go`, `fleet_http_request_timing_test.go`, `queue_history_test.go`, `queue_mutex_test.go`, `queue_test.go`, `queue_write_test.go`, `queue_writer_test.go`, `scratch_retention_test.go`, `worker_move_scenario_test.go` | Grouped writer |
| `125 *queueMutex.TryLock` | 11 | `read_snapshot.go:569` | `queue_fixtures_test.go`, `queue_logs_test.go`, `queue_mutex_test.go` | Grouped writer |
| `137 *queueMutex.TryRLock` | 11 | — | `fleet_http_request_timing_test.go`, `queue_mutex_test.go`, `queue_write_test.go` | Grouped writer |
| `152 *queueMutex.commitOutsideLock` | 16 | `queue_writer.go:398,463` | — | Grouped writer |
| `171 *queueMutex.enablePressure` | 10 | `observation_limit.go:43` | `queue_shutdown_test.go` | Grouped writer |
| `182 *queueMutex.waitPressure` | 7 | `.:71,111` | — | Grouped writer |
| `190 *queueMutex.enter` | 11 | `.:88,164` | — | Grouped writer |
| `202 *queueMutex.leave` | 11 | `.:93,156` | — | Grouped writer |

</details>

<details>
<summary>queue_persistence.go (S)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `33 *Queue.readStartupState` | 144 | `queue.go:547` | `queue_persistence_test.go` | Rows and startup |
| `178 decodeQueueRecord` | 8 | `memory_evidence.go:304,341,352,354,356`, `.:58,108,113,118,123,128,133,141,151` | — | Rows and startup |
| `195 *Queue.commitPersistenceRoot` | 4 | `usage.go:215` | — | Rows and startup |
| `202 *Queue.prepareStateWrite` | 204 | `usage.go:193` | — | Overlay and row edits |
| `407 *Queue.loadPersistedState` | 34 | `queue.go:561` | — | Rows and startup |
| `447 durableMachine` | 44 | `.:305` | `queue_records_audit_test.go` | Rows and startup |
| `494 withoutAvailability` | 8 | `.:480,486` | — | Rows and startup |
| `505 *Queue.restoreLastSeen` | 16 | `.:429` | — | Rows and startup |
| `524 splitPersistenceKey` | 3 | `.:225,692` | — | Rows and startup |
| `527 fieldPrefix` | 3 | `queue_cold_records.go:93`, `.:583,621,648` | `job_record_codec_test.go`, `queue_persistence_test.go`, `queue_root_recovery_test.go`, `queue_startup_scale_test.go` | Rows and startup |
| `530 persistenceFields` | 25 | `queue_cold_records.go:41`, `.:412,541,588,598` | `queue_persistence_test.go` | Rows and startup |
| `555 splitPersistenceFields` | 23 | `.:553,823` | `queue_persistence_test.go` | Rows and startup |
| `581 *queueWriteBatch.deleteFields` | 4 | `.:320,608` | — | Rows and startup |
| `585 *Queue.writeFields` | 55 | `.:226,269` | — | Rows and startup |
| `643 readQueueRecordsVisit` | 13 | `queue_persistence_read.go:22,38` | `queue_records_audit_test.go`, `queue_state_fixture_test.go` | Rows and startup |
| `664 readQueueRecordRows` | 90 | `queue_cold_records.go:97`, `.:654`, `queue_persistence_read.go:97` | — | Rows and startup |
| `756 *Queue.marshalPersistenceValue` | 7 | `.:232` | — | Rows and startup |
| `770 queueStateEncoding.equal` | 4 | `read_snapshot.go:312` | — | Rows and startup |
| `775 *Queue.encodeStateRoot` | 17 | `.:250`, `read_snapshot.go:307` | — | Rows and startup |
| `795 queueStateEncoding.size` | 7 | `.:254,807` | — | Rows and startup |
| `803 queueStateEncoding.assemble` | 11 | `.:263` | — | Rows and startup |
| `815 queueStateEncoding.split` | 10 | `.:256` | — | Rows and startup |

</details>

<details>
<summary>queue_persistence_read.go (S)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `20 readStartupQueueRecords` | 79 | `queue_persistence.go:68` | — | Rows and startup |
| `113 *startupRecordRows.send` | 8 | `.:62,69,74,81,84,89` | — | Rows and startup |
| `121 *startupRecordRows.Next` | 15 | — | — | Rows and startup |
| `136 *startupRecordRows.Scan` | 15 | — | — | Rows and startup |
| `151 *startupRecordRows.Err` | 1 | — | — | Rows and startup |
| `152 *startupRecordRows.Close` | 1 | — | — | Rows and startup |

</details>

<details>
<summary>queue_records.go (S)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `19 queueRecords` | 28 | `idle_history.go:182`, `queue.go:262`, `.:206`, `read_snapshot.go:586,598,617,685,975,1015,1059` | — | Rows and startup |
| `48 recordDeadline` | 4 | `.:52,57,77,87` | — | Rows and startup |
| `52 deadlineHeap` | 1 | `.:54,55,56,57,58,61` | — | Rows and startup |
| `54 deadlineHeap.Len` | 1 | — | — | Rows and startup |
| `55 deadlineHeap.Less` | 1 | — | — | Rows and startup |
| `56 deadlineHeap.Swap` | 1 | — | — | Rows and startup |
| `57 *deadlineHeap.Push` | 1 | — | — | Rows and startup |
| `58 *deadlineHeap.Pop` | 1 | — | — | Rows and startup |
| `60 recordDeadlines` | 4 | `.:36,37,39,65,79,84` | — | Rows and startup |
| `65 *recordDeadlines.set` | 14 | `file_retention.go:214,283`, `history_retention.go:130,135`, `log_retention.go:47,56`, `.:134,135,136,147,157,170` | — | Rows and startup |
| `79 *recordDeadlines.due` | 5 | `file_retention.go:195`, `log_retention.go:44` | — | Rows and startup |
| `84 *recordDeadlines.dueN` | 11 | `history_retention.go:120`, `.:82` | — | Rows and startup |
| `96 mutableJob` | 3 | `cache_references.go:230`, `checkpoint_ownership.go:58,132`, `environments_prune.go:111`, `evidence_budget.go:305`, `history_retention.go:88,123`, `queue_cold_records.go:27,30`, `queue_persistence.go:434,758`, `.:140,149,163,217,488`, `read_snapshot.go:369,373`, `status_compact.go:446,522`, `status_options.go:126,130`, `status_read.go:432,433,469,617`, `submission_advice.go:75,92` | — | Rows and startup |
| `99 *Queue.indexJob` | 61 | `.:208,472` | — | Rows and startup |
| `161 *Queue.indexJobLogExpiry` | 11 | `log_retention.go:23`, `.:158` | — | Rows and startup |
| `175 *Queue.indexDependency` | 25 | `.:122` | — | Rows and startup |
| `200 *Queue.indexSubmission` | 5 | `.:216,485` | — | Rows and startup |
| `205 *Queue.rebuildRecords` | 18 | `file_retention.go:173,193`, `history_retention.go:111`, `log_retention.go:41`, `queue_persistence.go:438`, `.:345` | `cancellation_test.go`, `learned_memory_test.go` | Rows and startup |
| `223 *Queue.liveJobs` | 9 | `adaptive_fairness.go:55,88`, `availability.go:326,346`, `batch_room.go:16`, `checkpoint_local.go:155`, `control_clock.go:266`, `device_fault.go:581`, `device_maintenance.go:134`, `efficiency_utilization.go:23`, `environment_failure.go:163`, `environments.go:512,1688,1776`, `extension_qualification.go:251,417,443`, `extensions.go:381`, `fleet_start.go:22,30`, `fleet_upgrade.go:435`, `gpu_sharing.go:109`, `health_remaining.go:40,60`, `host_cpu.go:137,238`, `host_memory.go:362`, `host_obligations.go:57`, `idle_history.go:209`, `machine_placement.go:36,90,241,391,409,459`, `maintenance_relations.go:41`, `measured_card.go:64`, `memory_admission.go:82`, `native_isolation_retry.go:129`, `placement_adapter.go:53,161,493`, `placement_support.go:59`, `placement_wait.go:26`, `planner_status.go:126`, `priority_preemption.go:18`, `production_admission.go:124,170`, `production_drain.go:20`, `queue.go:1396,1431,1475,1498,1523,2206,2834,2858`, `queue_checkin.go:292,452,476,487`, `queue_sleep.go:68`, `reservation.go:209`, `shared_host_yield.go:122`, `shared_input_capacity.go:269`, `start_deadline.go:145,157,167`, `usage.go:85`, `wall_time.go:49` | `fleet_upgrade_test.go` | Rows and startup |
| `232 *Queue.touchJob` | 22 | `alert_recovery.go:72`, `application_progress.go:113`, `attempt_history.go:74`, `attempt_liveness.go:62`, `attempt_move.go:209,261`, `attempt_resources.go:452`, `cancellation.go:112,132,162,413`, `checkpoint_direct.go:95`, `checkpoint_input_expiry.go:102,121`, `checkpoint_legacy_compat.go:59`, `checkpoint_local.go:168`, `entry_coverage.go:177`, `environments.go:1694`, `evidence_budget.go:311`, `extension_qualification.go:450,453`, `fan_out.go:167,241,289,318,332,335,338,359`, `fault_evidence.go:225`, `file_retention.go:217`, `gpu_sharing.go:120,126,133,193`, `health_alerts.go:452`, `history_retention.go:156`, `host_avoidance.go:19`, `host_disable_queue.go:7,23`, `host_maintenance.go:449`, `host_memory.go:369`, `job_ledger.go:53,420`, `job_pause.go:87,132,156,190,194`, `jobfiles_adapter.go:77`, `launch_capacity.go:67,113,150`, `memory_admission.go:236`, `memory_envelope.go:111`, `native_isolation_retry.go:98,131`, `piece_dependency.go:145,161,165,177,194`, `placement_adapter.go:1148`, `placement_status.go:150`, `placement_wait.go:36`, `priority_preemption.go:20`, `production_admission.go:50`, `queue.go:1223,1236,1525,1606,1745,1818,1887,1898,1908,1921,2552,2667,2694,2873,2882,2892`, `.:259,275,310,362`, `queue_sleep.go:72`, `start_deadline.go:148,174,184,212`, `start_refusal.go:53`, `storage_envelope.go:290`, `wall_time.go:64,107`, `work_history.go:293,343,349,375` | `attempt_move_test.go`, `checkpoint_direct_test.go`, `checkpoint_files_test.go`, `checkpoint_local_test.go`, `checkpoint_migration_test.go`, `checkpoint_restart_test.go`, `completion_webhook_test.go`, `file_upload_test.go`, `http_test.go`, `job_pause_test.go`, `job_record_codec_test.go`, `maintenance_relations_test.go`, `memory_admission_test.go`, `memory_expected_test.go`, `memory_pools_test.go`, `memory_stop_test.go`, `prelaunch_refusal_publication_test.go`, `production_pause_test.go`, `queue_checkin_contention_test.go`, `queue_cold_records_test.go`, `queue_logs_test.go`, `queue_persistence_test.go`, `queue_shutdown_test.go`, `queue_writer_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_guard_test.go`, `read_snapshot_test.go`, `save_exit_deadline_test.go`, `status_compact_test.go`, `status_view_test.go`, `worker_move_scenario_test.go` | Rows and startup |
| `254 *Queue.putJob` | 18 | `fan_out.go:186,270`, `fleet_start.go:95`, `queue.go:1183`, `submission.go:89` | `disk_demand_floor_test.go`, `fleet_http_request_timing_test.go`, `maintenance_relations_test.go`, `queue_records_ledger_test.go`, `queue_writer_test.go`, `read_snapshot_test.go` | Rows and startup |
| `272 *Queue.deleteJob` | 21 | `history_retention.go:200` | `queue_cold_records_test.go` | Rows and startup |
| `293 *Queue.touchSubmission` | 30 | `cancellation.go:93,420`, `history_retention.go:203`, `.:248,324,365,388`, `submission.go:79` | `queue_checkin_contention_test.go` | Rows and startup |
| `323 *Queue.putSubmission` | 13 | `cancellation.go:97`, `queue.go:1193` | — | Rows and startup |
| `337 *Queue.catalogCounts` | 3 | `.:210,342,469` | — | Rows and startup |
| `340 *Queue.beginRecords` | 54 | `queue_writer.go:138` | — | Overlay and row edits |
| `394 *Queue.rollbackRecords` | 54 | `queue_writer.go:164` | — | Overlay and row edits |
| `448 *Queue.commitRecords` | 16 | `.:445`, `queue_writer.go:381` | — | Overlay and row edits |
| `468 *Queue.indexTouchedRecords` | 26 | `.:451`, `queue_writer.go:215` | — | Overlay and row edits |

</details>

<details>
<summary>queue_roots.go (S)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `7 QueueStateRoots` | 12 | `install_preserve.go:505`, `queue_service.go:59` | — | Rows and startup |

</details>

<details>
<summary>queue_service.go (H)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `17 QueueServiceConfig` | 18 | `internal/cli/main.go:209`, `node_runtime.go:17`, `.:37` | — | API and service |
| `37 QueueServiceConfig.Serve` | 201 | `node_runtime.go:157` | — | API and service |

</details>

<details>
<summary>queue_service_shared.go (R)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `25 serveSharedQueueMember` | 59 | `queue_service.go:171` | — | Authority, handover and routing |
| `87 queueServiceListeners.serveJoining` | 33 | `queue_service.go:202`, `.:42` | — | Authority, handover and routing |

</details>

<details>
<summary>queue_shutdown.go (L)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `17 QueueConnectionContext` | 6 | `joining.go:561`, `queue_service.go:213`, `queue_service_shared.go:55`, `shared_queue_member.go:107` | `queue_cutover_test.go`, `queue_shutdown_transport_test.go`, `shared_queue_cutover_test.go`, `shared_queue_member_test.go` | Lifecycle transaction |
| `24 *Queue.initShutdown` | 5 | `queue.go:633,784`, `.:35` | — | Lifecycle transaction |
| `34 *Queue.shutdownRequests` | 44 | `http.go:590` | `queue_shutdown_transport_test.go` | Lifecycle transaction |
| `79 queueStopping` | 3 | `file_checkpoint.go:53`, `fleet_http.go:90`, `host_maintenance.go:241`, `http.go:1240,1246,1252,1257`, `queue.go:1552,1752`, `queue_writer.go:54,298,321,354` | — | Lifecycle transaction |
| `85 queueStoppingBecause` | 3 | `.:39,70`, `shared_queue_member.go:657,690,702,708,736,747,786` | — | Lifecycle transaction |
| `94 closeCancelledConnection` | 5 | `.:37`, `shared_queue_member.go:648` | — | Lifecycle transaction |
| `103 *Queue.ShutdownServers` | 20 | `queue_service.go:236` | `queue_cutover_test.go`, `queue_shutdown_test.go`, `queue_shutdown_transport_test.go` | Lifecycle transaction |

</details>

<details>
<summary>queue_sleep.go (L)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `10 *Queue.acceptWorkerPowerEpoch` | 23 | `queue_checkin.go:193` | — | Lifecycle transaction |
| `34 *Queue.setWorkerPowerEpoch` | 6 | `.:29,60` | — | Lifecycle transaction |
| `41 *Queue.workerSleeping` | 48 | `http.go:496` | `attempt_move_test.go`, `queue_sleep_test.go` | Lifecycle transaction |

</details>

<details>
<summary>queue_startup.go (S)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `11 queueStartupTrace` | 9 | `queue_service.go:44,163` | — | Rows and startup |
| `23 notifyQueueReady` | 17 | `queue_service.go:226`, `queue_service_shared.go:66` | — | Rows and startup |

</details>

<details>
<summary>queue_startup_readahead_linux.go (S)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `18 warmStartupQueueFile` | 54 | `queue.go:500` | — | Rows and startup |
| `73 queueStartupResidentPages` | 15 | `.:48` | — | Rows and startup |

</details>

<details>
<summary>queue_startup_readahead_other.go (S)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `5 warmStartupQueueFile` | 1 | `queue.go:500` | — | Rows and startup |

</details>

<details>
<summary>queue_wal_checkpoint.go (S)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `24 queueCheckpointWriterDSN` | 11 | `queue.go:495` | — | Rows and startup |
| `36 queueCheckpointDatabasePath` | 7 | `queue.go:518`, `shared_queue_member.go:206` | — | Rows and startup |
| `44 *queueWALCheckpoint.start` | 53 | `queue.go:634` | — | Rows and startup |
| `100 checkpointQueueWAL` | 15 | `.:89` | — | Rows and startup |
| `118 *queueWALCheckpoint.wait` | 5 | `queue.go:795` | — | Rows and startup |

</details>

<details>
<summary>queue_writer.go (W)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `15 queueWriter` | 5 | `queue.go:256` | — | Grouped writer |
| `21 writeRequest` | 11 | `.:17,71,236,239,260,291` | `queue_writer_test.go` | Grouped writer |
| `40 *Queue.update` | 3 | `component_exclusion.go:174`, `device_maintenance.go:80`, `enrollment_release.go:75`, `environments.go:299`, `health_alerts.go:468,487`, `production_hold.go:141`, `queue.go:611` | `attempt_move_test.go`, `checkpoint_direct_test.go`, `checkpoint_files_test.go`, `checkpoint_local_test.go`, `checkpoint_migration_test.go`, `checkpoint_restart_test.go`, `completion_webhook_test.go`, `control_clock_test.go`, `disk_demand_floor_test.go`, `file_upload_test.go`, `fleet_http_request_timing_test.go`, `host_launch_test.go`, `host_maintenance_test.go`, `http_test.go`, `job_pause_test.go`, `job_record_codec_test.go`, `launch_capacity_test.go`, `maintenance_relations_test.go`, `memory_admission_test.go`, `memory_expected_test.go`, `memory_pools_test.go`, `memory_stop_test.go`, `planner_swap_review_test.go`, `prelaunch_refusal_publication_test.go`, `production_pause_test.go`, `profile_target_test.go`, `queue_catalog_test.go`, `queue_checkin_contention_test.go`, `queue_cold_records_test.go`, `queue_cutover_test.go`, `queue_fixtures_test.go`, `queue_history_test.go`, `queue_logs_test.go`, `queue_persistence_test.go`, `queue_records_ledger_test.go`, `queue_records_test.go`, `queue_root_recovery_test.go`, `queue_shutdown_test.go`, `queue_snapshot_io_test.go`, `queue_wal_checkpoint_test.go`, `queue_writer_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_guard_test.go`, `read_mutex_test.go`, `read_snapshot_test.go`, `reservation_test.go`, `save_exit_deadline_test.go`, `status_compact_test.go`, `status_view_test.go`, `worker_move_scenario_test.go` | Grouped writer |
| `44 *Queue.updateRequest` | 3 | `cancellation.go:49,88`, `checkpoint_direct.go:87`, `checkpoint_legacy_compat.go:58`, `completion_webhook.go:123,143`, `dev_clock.go:75`, `enrollment_release.go:122`, `environment_failure.go:222`, `evidence_budget.go:359`, `extension_bundle_store.go:284`, `extensions.go:362`, `file_retention.go:515`, `fleet_http.go:66`, `fleet_upgrade.go:166,1051`, `health_alerts.go:572,618`, `host_launch.go:174`, `host_maintenance.go:201`, `job_ledger.go:264`, `job_pause.go:51`, `job_resize.go:38`, `jobfiles_adapter.go:73`, `notify_receivers.go:110`, `output_delivery.go:193,233,256`, `project_parity.go:513,564`, `queue.go:1574,1650,2190,2225,2605`, `queue_sleep.go:45`, `.:41`, `scarce_host_yield.go:102`, `worker_removal.go:56`, `worker_restart.go:68` | — | Grouped writer |
| `48 *Queue.updateTransaction` | 3 | `fairness.go:174`, `history_retention.go:152,184`, `priority_policy.go:276`, `queue.go:1207,1739`, `queue_checkin.go:130`, `.:45` | — | Grouped writer |
| `52 *Queue.updateTransactionMode` | 44 | `.:49` | — | Grouped writer |
| `98 *Queue.runWriter` | 17 | `.:78` | — | Grouped writer |
| `117 writeUndo` | 19 | `.:137,145,158,170,221,290` | — | Grouped writer |
| `137 *Queue.beginWriteMember` | 19 | `.:307` | — | Overlay and row edits |
| `158 *Queue.rollbackWrite` | 10 | `.:330,364` | — | Overlay and row edits |
| `170 *Queue.mergeWriteMember` | 48 | `.:333` | — | Overlay and row edits |
| `221 *Queue.installWriteGroup` | 12 | `.:343` | — | Overlay and row edits |
| `236 *Queue.applyWriteGroup` | 158 | `.:110` | `queue_writer_test.go` | Grouped writer |
| `397 *Queue.withoutQueueMutex` | 3 | `placement_adapter.go:1122`, `queue.go:1157,1201,1590`, `queue_checkin.go:444`, `.:349`, `usage.go:201` | `queue_writer_test.go` | Overlay and row edits |
| `403 queueWriteBatch` | 3 | `enrollment_ticket.go:52,66`, `environments.go:1774`, `history_retention.go:169`, `log_retention.go:69`, `memory_evidence.go:122,192,250`, `notify_receivers.go:92`, `queue.go:2407`, `queue_persistence.go:202,581,585`, `.:414,420,447,451,459,480`, `shared_queue_rows.go:84,264`, `usage.go:182` | `shared_queue_credential_format_test.go`, `shared_queue_postgres_test.go`, `shared_queue_snapshot_test.go` | Existing store commit |
| `407 queueRowWrite` | 6 | `enrollment_ticket.go:66`, `log_retention.go:71`, `.:404,415` | — | Existing store commit |
| `414 *queueWriteBatch.add` | 3 | `enrollment_ticket.go:53,54,71`, `environments.go:1775,1782,1783`, `history_retention.go:178`, `memory_evidence.go:134,146,158,196,254`, `notify_receivers.go:93`, `queue.go:2410,2411,2413`, `queue_persistence.go:209,240,241,290,304,321,367,398,402,583,609,616,626,630,635`, `usage.go:187` | `shared_queue_credential_format_test.go`, `shared_queue_postgres_test.go`, `shared_queue_snapshot_test.go` | Grouped writer |
| `420 *queueWriteBatch.applyRows` | 24 | `.:497` | — | Existing store commit |
| `447 *Queue.writeQueue` | 3 | `enrollment_ticket.go:55,72`, `environments.go:1788`, `queue.go:2416` | — | Existing store commit |
| `451 *Queue.writeDetachedQueue` | 7 | `history_retention.go:180`, `log_retention.go:77` | — | Existing store commit |
| `459 *Queue.commitRows` | 13 | `notify_receivers.go:94`, `.:448,456`, `usage.go:204` | `shared_queue_credential_format_test.go` | Existing store commit |
| `474 queueSQLiteWriter` | 5 | `memory_evidence.go:167,170,207`, `queue.go:568`, `.:464,480` | — | Existing store commit |
| `480 queueSQLiteWriter.apply` | 29 | `memory_evidence.go:197,255`, `.:464` | — | Grouped writer |
| `510 queueWriteError` | 1 | `http.go:730,1419`, `.:424,429,483,489,494,505,512,513` | — | Grouped writer |
| `512 queueWriteError.Error` | 1 | — | — | Grouped writer |
| `513 queueWriteError.Unwrap` | 1 | — | — | Grouped writer |

</details>

<details>
<summary>rank_reclaim.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `44 rankReclaimMinRun` | 1 | — | `rank_reclaim_guard_test.go`, `rank_reclaim_round3_test.go`, `rank_reclaim_test.go` | Planner, exact launch and facts |
| `50 rankReclaimMaxGuard` | 1 | `placement_adapter.go:534` | `rank_reclaim_round3_test.go` | Planner, exact launch and facts |

</details>

<details>
<summary>read_snapshot.go (V)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `20 readNode` | 7 | `queue.go:146`, `.:23,46,52,58,59,65,69,73,88,116,129,445,511,580,862,1149,1156,1157` | — | Committed view |
| `27 readRecord` | 10 | `cache_references.go:126,136`, `checkpoint_ownership.go:76`, `idle_history.go:188`, `queue_cold_records.go:63,71`, `.:22,58,88,116,129,245,302,319,322,382,384,618,734,751,862,1189,1223`, `status_compact.go:323,339`, `usage.go:184` | `read_snapshot_test.go` | Committed view |
| `38 publishedStateRoot` | 7 | `.:29,315` | — | Committed view |
| `46 readHeight` | 6 | `.:59,74,75,80,81` | — | Delete |
| `52 readLive` | 6 | `.:59` | — | Committed view |
| `58 readBranch` | 7 | `.:67,71,76,82,93,96,99,102,114` | — | Delete |
| `65 readRotateLeft` | 4 | `.:76,84` | — | Delete |
| `69 readRotateRight` | 4 | `.:78,82` | — | Delete |
| `73 readBalance` | 15 | `.:96,99,114` | — | Delete |
| `88 readPut` | 28 | `.:96,99,114,338,351,386` | — | Committed view |
| `116 readGet` | 13 | `cache_references.go:108`, `checkpoint_ownership.go:93`, `.:311,337,376,592,603,689,700,720,797,848,1150,1206,1207,1209`, `status_compact.go:332,368`, `status_read.go:340`, `usage.go:269` | `queue_cold_records_test.go`, `queue_persistence_test.go`, `queue_root_recovery_test.go`, `queue_writer_test.go`, `read_snapshot_test.go`, `status_compact_test.go` | Committed view |
| `129 readWalk` | 10 | `cache_references.go:126`, `idle_history.go:188`, `.:133,137,618,734,1210,1215`, `status_compact.go:339` | `read_snapshot_test.go` | Committed view |
| `142 discardReadJSON` | 1 | `.:144,154` | — | Delete |
| `144 *discardReadJSON.UnmarshalJSON` | 1 | — | — | Committed view |
| `145 decodeReadJob` | 16 | `.:165,254` | `queue_writer_test.go` | Committed view |
| `162 readSubmissionJob` | 1 | `.:164,166,175` | — | Committed view |
| `164 *readSubmissionJob.UnmarshalJSON` | 5 | — | — | Committed view |
| `170 decodeReadSubmission` | 11 | `.:268` | — | Committed view |
| `185 readJobLedgerSpan` | 60 | `.:1253,1255` | — | Delete |
| `245 *readRecord.decode` | 48 | `cache_references.go:112,132,141`, `checkpoint_ownership.go:84`, `idle_history.go:193`, `.:451,604,622,691,700,720,738,756,806,855`, `status_compact.go:330`, `usage.go:269` | `queue_persistence_test.go`, `queue_root_recovery_test.go` | Committed view |
| `296 *Queue.publishReadRecords` | 3 | `usage.go:248` | `status_compact_test.go` | Committed view |
| `302 *Queue.preparePublishedStateRoot` | 19 | `.:297`, `usage.go:196` | — | Committed view |
| `322 *Queue.publishReadRecordChanges` | 67 | `.:297`, `usage.go:250` | — | Committed view |
| `393 *Queue.publishReadRuntime` | 37 | `queue_writer.go:380`, `.:491` | `status_compact_test.go` | Committed view |
| `440 readWarmer` | 4 | `queue.go:145`, `.:457,462` | — | Delete |
| `445 warmReadNode` | 11 | `.:449,453,476` | — | Delete |
| `457 *readWarmer.enable` | 4 | `http.go:838` | — | Committed view |
| `462 *readWarmer.start` | 23 | `.:428,459` | — | Committed view |
| `489 *Queue.republishReads` | 5 | `file_retention.go:175`, `files.go:177`, `fleet_queue_runtime.go:91`, `queue.go:649,672,685`, `shared_queue_member.go:534` | — | Committed view |
| `498 *Queue.republishContact` | 9 | `queue.go:2431` | — | Committed view |
| `510 publishedReadIndex` | 5 | `cache_references.go:104,121`, `idle_history.go:89`, `queue.go:144`, `.:408,457,462,520,527,528`, `status_read.go:845` | — | Committed view |
| `518 pinnedReadKey` | 1 | `.:524,528`, `status_read.go:845` | — | Committed view |
| `520 pinRead` | 6 | `status_history.go:18`, `status_read.go:241,850,851` | — | Committed view |
| `527 *Queue.readIndex` | 6 | `checkpoint_ownership.go:28`, `host_maintenance.go:239`, `idle_slot_report.go:47`, `.:536,932`, `status_compact.go:387`, `usage.go:268` | — | Committed view |
| `535 *Queue.statusRevision` | 6 | `status_read.go:194,242,249,850,855` | — | Committed view |
| `544 committedClock` | 1 | `.:546,551,559,560,1070` | — | Committed view |
| `546 committedClock.Now` | 1 | — | — | Committed view |
| `550 readCommitted` | 6 | `status_history.go:101`, `status_read.go:830,894,940` | — | Committed view |
| `558 *Queue.detachedClock` | 6 | `status_compact.go:412`, `status_read.go:375` | — | Committed view |
| `568 *Queue.unpublishedRecords` | 7 | `.:935,1124`, `status_compact.go:387`, `usage.go:268` | — | Committed view |
| `579 readGeneration` | 10 | `idle_history.go:182`, `queue.go:143`, `.:400,591,598,685,715,786,847,884,975,1015,1059,1183`, `status_compact.go:321`, `submission_advice.go:27` | `queue_cold_records_test.go`, `read_snapshot_test.go` | Committed view |
| `591 *readGeneration.controlState` | 6 | `idle_history.go:183`, `idle_slot_report.go:48` | — | Committed view |
| `598 *readGeneration.inputs` | 70 | `cache_references.go:272`, `.:697,977`, `shared_input_recovery.go:65,118`, `submission_advice.go:69` | — | Committed view |
| `672 resolveReadSubmissionJobs` | 9 | `.:660,773`, `status_compact.go:377` | — | Committed view |
| `685 *readGeneration.jobInputs` | 27 | `.:979` | `read_snapshot_test.go` | Committed view |
| `715 *readGeneration.liveInputs` | 65 | `.:709` | — | Committed view |
| `786 *readGeneration.nativeCheckInputs` | 56 | `.:778` | — | Committed view |
| `847 *readGeneration.job` | 14 | `queue_checkin.go:564`, `.:812,1027` | `queue_cold_records_test.go` | Committed view |
| `862 readWalkPrefix` | 14 | `cache_references.go:136`, `checkpoint_ownership.go:76`, `.:771,867,873,1212` | — | Committed view |
| `879 readFreshness` | 4 | `.:890,913,920` | — | Committed view |
| `883 committedReadCapture` | 12 | `.:512,896,922,931,971,987,1014,1059` | — | Committed view |
| `896 *Queue.freezeReadCapture` | 30 | `.:408,504,945` | — | Committed view |
| `929 *Queue.captureReadObservation` | 39 | `status_history.go:26`, `status_read.go:814,910` | `queue_writer_test.go` | Committed view |
| `971 *committedReadCapture.readQueue` | 11 | `.:962` | — | Committed view |
| `987 *committedReadCapture.statusContactInputs` | 24 | `.:1066` | — | Committed view |
| `1014 *committedReadCapture.statusQueue` | 44 | `host_maintenance.go:243`, `status_compact.go:388` | — | Committed view |
| `1059 *committedReadCapture.detachedQueue` | 56 | `idle_history.go:182`, `.:975,1015` | — | Committed view |
| `1118 *Queue.resolveReadJobID` | 30 | `status_read.go:709` | — | Committed view |
| `1149 resolveReadIndex` | 30 | `.:1120,1146` | — | Committed view |
| `1183 *readGeneration.chargeDecode` | 39 | `.:599,686,716,852` | — | Bounded response |
| `1223 chargeReadRecord` | 50 | `.:802,1203`, `status_compact.go:326` | — | Bounded response |

</details>

<details>
<summary>request_budget.go (H)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `59 requestMemory` | 23 | `.:117` | — | Measured request limit |
| `91 *requestBudgets.measureMemory` | 57 | `.:173` | `fleet_http_request_timing_test.go` | Measured request limit |
| `151 memoryMeasurementCause` | 14 | `.:178` | — | Measured request limit |
| `166 *requestBudgets.capacity` | 23 | `extensions.go:30`, `.:214,420,485`, `request_projection.go:16`, `resolve_nas.go:73` | `request_budget_regression_test.go`, `request_budget_test.go` | Measured request limit |
| `189 *requestAllocation.charge` | 14 | `.:442,461`, `request_projection.go:45,138`, `status_history.go:39`, `status_read.go:206,789,793`, `submission_advice.go:84`, `wait_index.go:212` | `request_budget_test.go` | Measured request limit |
| `203 *requestAllocation.close` | 7 | `.:234,425`, `request_projection.go:21` | `request_budget_test.go` | Measured request limit |
| `210 budgetRefusal` | 3 | `extension_local.go:425`, `extensions.go:244,261,328`, `http.go:679`, `.:248,429,439,443,462,564` | — | Measured request limit |
| `213 *Queue.withRequestBudget` | 23 | `http.go:647` | `request_budget_test.go` | Measured request limit |
| `242 jsonAllocationCost` | 115 | `read_snapshot.go:1267`, `.:457`, `status_read.go:792` | `request_budget_test.go` | Measured request limit |
| `368 budgetFields` | 33 | `.:403` | — | Measured request limit |
| `402 jsonFieldType` | 13 | `.:302,405` | — | Measured request limit |
| `416 readBudgetJSON` | 50 | `.:570` | — | Measured request limit |
| `467 *requestBudgets.recordControl` | 8 | — | `request_budget_regression_test.go`, `request_budget_test.go` | Measured request limit |
| `475 *requestBudgets.recordProjection` | 9 | `queue_http_request.go:256` | `request_budget_regression_test.go` | Bounded response |
| `484 *requestBudgets.pageLimit` | 43 | `job_ledger.go:120`, `status_read.go:899`, `wait_index.go:291` | `request_budget_regression_test.go` | Bounded response |
| `531 *requestBudgets.waitDuration` | 23 | `wait_index.go:286` | `request_budget_test.go` | Bounded response |
| `556 readCapacityFile` | 12 | `extensions.go:296` | — | Measured request limit |
| `569 decodeBudget` | 9 | `http.go:675` | `request_budget_test.go` | Measured request limit |

</details>

<details>
<summary>request_health.go (V)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `20 alertSeries.band` | 13 | `.:43,140,147` | — | Route evidence |
| `33 *alertSeries.add` | 6 | `.:132,133,184` | — | Route evidence |
| `39 alertSeries.high` | 7 | `.:129,146` | — | Route evidence |
| `76 *requestHealth.start` | 5 | `.:84,95` | — | Route evidence |
| `81 *requestHealth.recordClient` | 11 | `http.go:38` | `request_health_test.go` | Route evidence |
| `92 *requestHealth.recordRequest` | 22 | `queue_http_request.go:185` | `request_health_test.go` | Route evidence |
| `114 *requestHealth.snapshot` | 79 | `queue.go:1555` | `request_health_test.go` | Route evidence |
| `194 *Queue.applyRequestHealth` | 10 | `queue.go:1582` | `request_health_test.go` | Route evidence |

</details>

<details>
<summary>request_memory_linux.go (H)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `11 processMemoryHeadroom` | 3 | `queue_startup_readahead_linux.go:40`, `request_budget.go:67` | `request_memory_linux_test.go` | Measured request limit |
| `18 cgroupMemoryHeadroom` | 110 | `.:12` | `request_memory_linux_test.go` | Measured request limit |

</details>

<details>
<summary>request_memory_other.go (H)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `5 processMemoryHeadroom` | 1 | `request_budget.go:67` | — | Measured request limit |

</details>

<details>
<summary>request_projection.go (V)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `12 *requestBudgets.projectionContext` | 11 | `job_ledger.go:112`, `status_history.go:19`, `status_read.go:183,838,873` | `status_compact_test.go` | Bounded response |
| `24 projectionAllocation` | 4 | `read_snapshot.go:801,1184`, `request_budget.go:167`, `.:67`, `status_compact.go:322`, `status_history.go:38`, `status_read.go:205,235,714,843`, `submission_advice.go:82`, `wait_index.go:209,247` | `status_compact_test.go` | Bounded response |
| `28 projectionRefusal` | 3 | `read_snapshot.go:1250,1262,1269`, `.:139`, `status_history.go:40`, `status_read.go:207,790,794`, `submission_advice.go:85`, `wait_index.go:213` | — | Bounded response |
| `31 *requestAllocation.rewind` | 6 | `.:57`, `wait_index.go:253` | — | Bounded response |
| `40 *requestAllocation.markProjection` | 3 | `status_history.go:139`, `status_read.go:236,844` | `status_compact_test.go` | Bounded response |
| `44 *requestAllocation.chargeRetained` | 7 | `read_snapshot.go:1261,1268` | — | Bounded response |
| `52 *requestAllocation.rewindProjection` | 7 | `status_history.go:160`, `status_read.go:255,863` | `status_compact_test.go` | Bounded response |
| `66 chargeProjectionValue` | 77 | `idle_slot_report.go:203`, `job_ledger.go:163`, `status_compact.go:499,534`, `status_history.go:104,140`, `status_read.go:581,608`, `submission_advice.go:95,104,123,157`, `wait_index.go:234` | — | Bounded response |

</details>

<details>
<summary>reservation.go (A)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `17 MaxReservationLifetime` | 1 | `internal/cli/extension.go:49`, `.:88` | — | Existing caller |
| `18 DefaultReservationLifetime` | 1 | `internal/cli/extension.go:33` | — | Existing caller |
| `20 ReservationOptions` | 7 | `internal/cli/extension.go:123,125`, `extension_check.go:18,28`, `extension_local_workflow.go:49`, `.:33,38` | `reservation_test.go` | Existing caller |
| `28 reservationRefusal` | 3 | `.:79,82,89,96,107,111,129,132` | — | Existing caller |
| `32 ReservationRequest` | 4 | `queue.go:1196`, `.:75` | `reservation_test.go` | Existing caller |
| `37 Reservation` | 17 | `hold.go:163`, `memory_admission.go:134,153`, `queue.go:92`, `.:70,75,76,135,137,166,217,241,288,374,409,410,414`, `status_compact.go:418`, `types.go:1011` | — | Existing caller |
| `75 *Queue.acquireReservation` | 67 | `queue.go:1196` | `reservation_test.go` | Existing caller |
| `143 reservationTargetsOverlap` | 22 | `.:110` | — | Existing caller |
| `166 *Queue.releaseReservation` | 5 | `.:202,204` | — | Existing caller |
| `172 reservationStopCause` | 1 | `attempt_move.go:96`, `.:211` | — | Existing caller |
| `174 *Queue.maintainReservations` | 42 | `queue.go:1530` | — | Existing caller |
| `217 *Queue.reservationCleanupPending` | 17 | `.:191,201,203,378`, `status_compact.go:431` | — | Existing caller |
| `241 *Queue.reservationObligationMatches` | 46 | `.:298` | — | Existing caller |
| `288 *Queue.reservationPending` | 38 | `.:195,367,395` | — | Committed facts |
| `327 *Queue.reservationAllows` | 46 | `extension_prepare.go:52`, `extension_qualification.go:300,369`, `host_launch.go:322`, `placement_adapter.go:617`, `production_admission.go:171`, `production_hold.go:246,264,268`, `profile_target.go:222`, `.:210,349` | — | Existing caller |
| `374 *Queue.projectReservation` | 34 | `.:412` | — | Existing caller |
| `409 *Queue.reservations` | 8 | `queue.go:2317` | — | Existing caller |

</details>

<details>
<summary>resource_basis.go (A)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `13 ResourceBasis` | 10 | `cpu_demand.go:219`, `.:37,40,41,67,81,88,91`, `types.go:578` | — | Existing caller |
| `26 HostAdmissions` | 7 | `queue.go:229`, `.:111,112,124,139,143`, `status_compact.go:529`, `types.go:1024` | — | Delete |
| `37 jobResources` | 50 | `status_read.go:421`, `status_view.go:419` | — | Existing caller |
| `88 jobCPUResources` | 22 | `.:66` | — | Existing caller |
| `111 *Queue.hostAdmissions` | 35 | `queue.go:2314`, `status_read.go:481` | — | Delete |

</details>

<details>
<summary>schedule.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `5 *Queue.fits` | 8 | `deadline_guidance.go:55,65` | — | Planner, exact launch and facts |
| `13 *Queue.fitsWithoutHostMemory` | 8 | `start_deadline.go:324` | — | Planner, exact launch and facts |
| `21 *Queue.fitsResources` | 3 | `production_admission.go:178`, `.:7,15` | — | Planner, exact launch and facts |
| `27 memorySizingTargetFits` | 3 | `cache_references.go:196`, `idle_history.go:281`, `memory_pools.go:438`, `profile_target.go:225,260`, `shared_host.go:120` | — | Planner, exact launch and facts |
| `31 memorySizingTargetShapeFits` | 3 | `environment_dead_end.go:35`, `placement_adapter.go:1094`, `.:28` | — | Planner, exact launch and facts |
| `37 *Queue.fitsResourcesChecked` | 6 | `fairness.go:330`, `fleet_start.go:285`, `profile_target.go:237,405`, `.:22` | — | Planner, exact launch and facts |
| `46 fitsTargetResourcesChecked` | 25 | `.:41` | — | Planner, exact launch and facts |
| `74 groupFits` | 3 | `idle_history.go:281`, `.:49` | — | Planner, exact launch and facts |
| `78 expired` | 1 | `checkpoint_files.go:398`, `extension_bundle_store.go:297`, `fan_out.go:220`, `idle_history.go:211`, `job_ledger.go:330`, `job_pause.go:197`, `production_admission.go:171`, `queue.go:1509,1524`, `start_deadline.go:139,209,217,253` | — | Planner, exact launch and facts |

</details>

<details>
<summary>shared_host.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `117 *Queue.sharedHostPreparationRecipe` | 13 | `host_launch.go:279` | — | Planner, exact launch and facts |
| `133 *Queue.sharedHostRoom` | 51 | `measured_ram.go:130`, `memory_room.go:121`, `placement_adapter.go:403` | — | Planner, exact launch and facts |
| `185 validHostMemoryObservation` | 3 | `external_memory.go:90`, `measured_host_memory.go:35,75`, `memory_owners.go:105`, `memory_room.go:79,88,100`, `placement_adapter.go:213`, `.:167` | — | Planner, exact launch and facts |
| `236 Worker.sharedHostLiveMemory` | 25 | `engine.go:136`, `shared_host_environment.go:30` | — | Planner, exact launch and facts |

</details>

<details>
<summary>shared_queue_credential_format.go (R)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `21 requireScopedCredentialFormat` | 12 | `shared_queue_member.go:344`, `shared_queue_snapshot.go:262` | `shared_queue_credential_format_test.go` | Compatibility fence |

</details>

<details>
<summary>shared_queue_cutover.go (R)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `80 SharedQueueMigration.validate` | 9 | `.:96,327` | — | Fenced import or rollback |
| `94 SharedQueueCutover` | 70 | `internal/cli/shared_queue_migration.go:39` | `shared_queue_cutover_test.go`, `shared_queue_service_test.go` | Fenced import or rollback |
| `165 sharedCutoverState` | 15 | `.:107` | — | Fenced import or rollback |
| `183 *sharedQueueAuthority.importSnapshot` | 72 | `.:156` | — | Fenced import or rollback |
| `258 exportSharedSnapshot` | 63 | `.:201`, `shared_queue_snapshot.go:114` | — | Fenced import or rollback |
| `325 SharedQueueRollback` | 63 | `internal/cli/shared_queue_migration.go:41` | `shared_queue_cutover_test.go` | Fenced import or rollback |
| `391 *sharedQueueAuthority.fenceShared` | 18 | `.:344` | — | Fenced import or rollback |
| `413 *sharedQueueAuthority.restore` | 33 | `.:363` | `shared_queue_snapshot_test.go` | Fenced import or rollback |
| `450 verifySharedFileReferences` | 54 | `.:115,138,368` | — | Fenced import or rollback |

</details>

<details>
<summary>shared_queue_member.go (R)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `26 SharedQueueMemberConfig` | 24 | `node_runtime.go:83`, `queue_service.go:171`, `queue_service_shared.go:25`, `.:56,96,143` | `shared_queue_fencing_test.go`, `shared_queue_member_test.go` | Authority, handover and routing |
| `53 SharedQueueMember` | 1 | `.:143` | — | Authority, handover and routing |
| `55 sharedQueueMember` | 29 | `.:53,198,216,219,224,263,277,310,363,440,478,496,516,540,559,565,588,594,600,638,733,753` | `queue_writer_test.go`, `shared_queue_fencing_test.go`, `shared_queue_postgres_test.go`, `shared_queue_snapshot_test.go` | Authority, handover and routing |
| `85 sharedQueueLeader` | 8 | `.:77,417` | — | Authority, handover and routing |
| `96 ServeSharedQueueProof` | 33 | `node_runtime.go:83` | `shared_queue_member_test.go` | Authority, handover and routing |
| `131 validSharedEndpoint` | 9 | `.:147,735` | — | Authority, handover and routing |
| `143 OpenSharedQueueMember` | 71 | `queue_service_shared.go:26`, `.:102` | `shared_queue_fencing_test.go`, `shared_queue_member_test.go` | Authority, handover and routing |
| `216 *sharedQueueMember.Run` | 1 | `queue_service_shared.go:62`, `.:114` | `shared_queue_fencing_test.go`, `shared_queue_member_test.go` | Authority, handover and routing |
| `219 *sharedQueueMember.Close` | 4 | `queue_service_shared.go:30`, `.:106,203,208` | `shared_queue_fencing_test.go`, `shared_queue_member_test.go` | Authority, handover and routing |
| `224 *sharedQueueMember.bindReplica` | 38 | `.:202` | `queue_writer_test.go`, `shared_queue_fencing_test.go`, `shared_queue_postgres_test.go`, `shared_queue_snapshot_test.go` | Authority, handover and routing |
| `263 *sharedQueueMember.run` | 13 | `.:216` | — | Authority, handover and routing |
| `277 *sharedQueueMember.step` | 32 | `.:268` | — | Authority, handover and routing |
| `310 *sharedQueueMember.pull` | 41 | `.:295,364` | `shared_queue_credential_format_test.go`, `shared_queue_fencing_test.go`, `shared_queue_snapshot_test.go` | Authority, handover and routing |
| `352 sharedPromotionFailure` | 1 | `.:355,356,357,358,359,360,363,393,465` | — | Authority, handover and routing |
| `363 *sharedQueueMember.promote` | 73 | `.:304` | — | Authority, handover and routing |
| `440 *sharedQueueMember.compact` | 22 | `.:422` | — | Authority, handover and routing |
| `465 sharedMaintenanceFailure` | 10 | `.:430,453` | — | Authority, handover and routing |
| `478 *sharedQueueMember.holdTurn` | 17 | `.:374` | — | Authority, handover and routing |
| `496 *sharedQueueMember.prepareStorage` | 19 | `.:421` | — | Authority, handover and routing |
| `516 *sharedQueueMember.prepareStorageOnce` | 21 | `.:501` | — | Authority, handover and routing |
| `540 *sharedQueueMember.watchStorage` | 18 | `.:504` | — | Authority, handover and routing |
| `559 *sharedQueueMember.readCursor` | 5 | `.:320,339,383,397,585` | — | Authority, handover and routing |
| `565 *sharedQueueMember.retire` | 22 | `.:266,289` | — | Authority, handover and routing |
| `588 *sharedQueueMember.current` | 5 | `.:292,649` | — | Authority, handover and routing |
| `594 *sharedQueueMember.renew` | 5 | `.:282,411,487,601` | — | Authority, handover and routing |
| `600 *sharedQueueMember.release` | 3 | `.:306,578` | — | Authority, handover and routing |
| `613 sharedQueueControlRetry` | 4 | `host_launch.go:200,236`, `job_ledger.go:279`, `queue.go:2621,2632`, `.:673` | — | Authority, handover and routing |
| `618 sharedFileStoreUnready` | 4 | `checkpoint_store_read.go:27`, `files.go:262,324,396,443`, `host_launch.go:203`, `jobfiles_adapter.go:50`, `queue.go:894,994,2624`, `.:726` | — | Authority, handover and routing |
| `625 sharedWorkerControl` | 12 | `http.go:1137`, `.:660` | — | Authority, handover and routing |
| `638 *sharedQueueMember.ServeHTTP` | 94 | — | — | Authority, handover and routing |
| `733 *sharedQueueMember.forward` | 19 | `.:685` | — | Authority, handover and routing |
| `753 *sharedQueueMember.serveReplica` | 39 | `.:645` | — | Authority, handover and routing |

</details>

<details>
<summary>shared_queue_postgres.go (R)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `109 openSharedQueueAuthority` | 33 | `shared_queue_cutover.go:118,339`, `shared_queue_member.go:186` | `shared_queue_fencing_test.go`, `shared_queue_postgres_test.go` | Ordered durable rows |
| `147 sharedQueueDSNHasPassword` | 11 | `service_flags.go:191`, `.:110` | — | Ordered durable rows |
| `161 readSharedQueuePassword` | 19 | `.:118` | — | Ordered durable rows |
| `181 *sharedQueueAuthority.initialize` | 28 | `.:131` | — | Ordered durable rows |
| `210 *sharedQueueAuthority.begin` | 11 | `shared_queue_cutover.go:189,392`, `.:182,251,280,307`, `shared_queue_snapshot.go:108,161` | `shared_queue_fencing_test.go` | Ordered durable rows |
| `224 scanSharedTurn` | 5 | `.:231,236,263` | — | Ordered durable rows |
| `230 *sharedQueueAuthority.current` | 4 | `file_retention.go:534`, `shared_queue_cutover.go:131,428`, `shared_queue_member.go:591` | `shared_queue_credential_format_test.go`, `shared_queue_cutover_test.go`, `shared_queue_fencing_test.go`, `shared_queue_member_test.go`, `shared_queue_service_test.go`, `shared_queue_snapshot_test.go` | Ordered durable rows |
| `235 lockedSharedTurn` | 10 | `shared_queue_cutover.go:194,397`, `.:256,285,312` | `shared_queue_fencing_test.go`, `shared_queue_postgres_test.go` | Ordered durable rows |
| `250 *sharedQueueAuthority.acquire` | 21 | `shared_queue_member.go:299` | `queue_writer_test.go`, `shared_queue_fencing_test.go`, `shared_queue_postgres_test.go`, `shared_queue_snapshot_test.go` | Ordered durable rows |
| `272 sameSharedTurn` | 3 | `file_retention.go:535`, `shared_queue_member.go:695`, `.:289,316` | `shared_queue_fencing_test.go`, `shared_queue_member_test.go` | Ordered durable rows |
| `279 *sharedQueueAuthority.renew` | 18 | `shared_queue_member.go:597` | `shared_queue_credential_format_test.go`, `shared_queue_fencing_test.go`, `shared_queue_postgres_test.go` | Ordered durable rows |
| `306 *sharedQueueAuthority.append` | 27 | `shared_queue_rows.go:298` | `shared_queue_fencing_test.go`, `shared_queue_postgres_test.go` | Ordered durable rows |
| `334 *sharedQueueAuthority.lookup` | 4 | `shared_queue_rows.go:304` | — | Ordered durable rows |
| `339 *sharedQueueAuthority.changes` | 28 | `shared_queue_cutover.go:438`, `shared_queue_member.go:328` | `queue_writer_test.go`, `shared_queue_postgres_test.go` | Ordered durable rows |

</details>

<details>
<summary>shared_queue_rows.go (R)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `18 sharedQueueRows` | 4 | `shared_queue_cutover.go:264`, `.:84,85,135,180,236`, `shared_queue_snapshot.go:250` | — | Ordered durable rows |
| `23 sharedQueueRow` | 5 | `shared_queue_cutover.go:302`, `.:20,151` | — | Ordered durable rows |
| `29 sharedQueueValue` | 6 | `shared_queue_cutover.go:298`, `.:26,157,158,162,164,166,170,172` | — | Ordered durable rows |
| `36 sharedQueueTable` | 4 | `.:41,58,67` | — | Ordered durable rows |
| `41 sharedTable` | 25 | `.:68,69,70,71,72,73,74,75,76,77,78,79,80,81` | — | Ordered durable rows |
| `84 captureSharedRows` | 50 | `.:278` | — | Ordered durable rows |
| `135 *sharedQueueRows.capture` | 21 | `.:118` | — | Ordered durable rows |
| `157 sharedQueueValues` | 22 | `shared_queue_cutover.go:299`, `.:147` | — | Ordered durable rows |
| `180 sharedQueueRows.apply` | 38 | `.:248`, `shared_queue_snapshot.go:254` | — | Ordered durable rows |
| `223 setSharedQueueCursor` | 11 | `.:245,290` | — | Ordered durable rows |
| `235 replaySharedQueueChange` | 18 | `shared_queue_cutover.go:439`, `shared_queue_member.go:329` | `queue_writer_test.go`, `shared_queue_postgres_test.go` | Ordered durable rows |
| `254 sharedQueueWriter` | 9 | `queue.go:132,463`, `queue_writer.go:477`, `shared_queue_member.go:86,375,440`, `.:264`, `shared_queue_snapshot.go:285` | `queue_writer_test.go`, `shared_queue_fencing_test.go`, `shared_queue_member_test.go`, `shared_queue_postgres_test.go`, `shared_queue_snapshot_test.go` | Ordered durable rows |
| `264 *sharedQueueWriter.apply` | 68 | `queue_writer.go:482` | `shared_queue_postgres_test.go`, `shared_queue_snapshot_test.go` | Ordered durable rows |

</details>

<details>
<summary>shared_queue_snapshot.go (R)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `46 newSharedSnapshotHash` | 12 | `.:113,234` | — | Verified snapshot and replay |
| `59 sharedSnapshotHash.number` | 3 | `.:49,51,52,54,64` | — | Verified snapshot and replay |
| `63 sharedSnapshotHash.chunk` | 4 | `.:119,248` | — | Verified snapshot and replay |
| `72 *sharedQueueAuthority.writeSnapshot` | 62 | `.:317` | `shared_queue_credential_format_test.go`, `shared_queue_snapshot_test.go` | Verified snapshot and replay |
| `136 *sharedQueueAuthority.latestSnapshot` | 11 | `.:198,298` | — | Verified snapshot and replay |
| `149 *sharedQueueAuthority.changeBytes` | 5 | `.:302,324` | — | Verified snapshot and replay |
| `160 *sharedQueueAuthority.prune` | 25 | `.:306,334` | `shared_queue_snapshot_test.go` | Verified snapshot and replay |
| `190 *sharedQueueAuthority.rebuild` | 89 | `shared_queue_cutover.go:434`, `shared_queue_member.go:318` | `shared_queue_credential_format_test.go` | Verified snapshot and replay |
| `295 *sharedQueueCompactor.step` | 47 | `shared_queue_member.go:451` | `shared_queue_snapshot_test.go` | Verified snapshot and replay |

</details>

<details>
<summary>state_format.go (S)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `20 CheckStateRoots` | 41 | `environments.go:1451`, `install.go:445`, `.:65,78`, `storage_preflight.go:117` | — | Rows and startup |
| `64 PrepareStateRoots` | 36 | `dev.go:118`, `disk_sweep.go:279`, `environments.go:709`, `files.go:113`, `install.go:645`, `joining.go:417`, `process_custody.go:35`, `queue.go:467`, `queue_service.go:59`, `shared_queue_cutover.go:358`, `shared_queue_member.go:177`, `worker_custodian.go:267`, `worker_recovery.go:162` | `fleet_normal_test.go`, `install_matrix_test.go`, `job_record_codec_test.go`, `queue_startup_scale_test.go`, `queue_wal_checkpoint_test.go`, `queue_writer_test.go`, `removed_features_review_test.go`, `shared_queue_fencing_test.go`, `state_format_test.go`, `worker_custodian_linux_test.go`, `worker_move_scenario_test.go` | Rows and startup |

</details>

<details>
<summary>status_compact.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `204 *statusOptions.compact` | 3 | `http.go:219`, `status_read.go:884` | — | Committed view |
| `213 compactStatusJob` | 24 | `queue.go:2335`, `.:454,566` | — | Committed view |
| `238 *Queue.compactStartupReason` | 12 | `queue.go:2336`, `.:455` | — | Committed view |
| `251 compactRequirementReasons` | 6 | `.:235` | — | Committed view |
| `259 compactStatusCopies` | 9 | `.:220` | — | Committed view |
| `268 compactStatusCheck` | 6 | `.:221` | — | Committed view |
| `274 compactStatusProgram` | 6 | `.:223` | — | Committed view |
| `280 compactStatusMachine` | 37 | `.:469,560` | — | Committed view |
| `321 *readGeneration.compactInputs` | 59 | `read_snapshot.go:1016` | — | Committed view |
| `386 *Queue.compactStatusObservation` | 22 | `status_read.go:885` | — | Committed view |
| `411 *Queue.compactStatusView` | 129 | `.:394,406` | — | Committed view |

</details>

<details>
<summary>status_compact_view.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `97 compactJobGroup` | 11 | `.:150,189` | — | Committed view |
| `111 newCompactStatus` | 98 | `http.go:174,220`, `status_read.go:267` | — | Committed view |
| `403 compactLine` | 7 | `placement_support.go:72`, `.:335,356` | — | Committed view |

</details>

<details>
<summary>status_read.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `89 *Queue.invalidateJobSnapshot` | 6 | `read_snapshot.go:349`, `.:116,122`, `usage.go:233` | — | Committed view |
| `97 *Queue.evictJobSnapshot` | 7 | `read_snapshot.go:415,420`, `.:107,765` | — | Committed view |
| `105 *Queue.trimJobSnapshots` | 5 | `.:726,770` | — | Committed view |
| `112 *Queue.invalidateReleaseSnapshots` | 18 | `queue_writer.go:377` | — | Committed view |
| `133 *Queue.invalidateDependentSnapshots` | 3 | `fleet_upgrade.go:474`, `host_maintenance.go:658`, `.:127`, `usage.go:245` | — | Committed view |
| `156 *Queue.invalidateTerminalStatus` | 15 | `queue_writer.go:378` | — | Committed view |
| `172 *Queue.cachedStatusJSON` | 3 | `http.go:214` | `status_compact_test.go` | Committed view |
| `178 *Queue.cachedCompactStatusJSON` | 3 | `http.go:162,212` | — | Committed view |
| `182 *Queue.cachedStatus` | 98 | `.:173,179` | — | Committed view |
| `281 *Queue.snapshotFreshness` | 5 | `status_history.go:101`, `.:288,704,894,940` | — | Committed view |
| `287 *Queue.statusJSONFreshness` | 13 | `.:210,276,278` | — | Committed view |
| `337 *Queue.indexStatusHistory` | 9 | `queue_records.go:145` | — | Committed view |
| `347 *Queue.storeStatusHistory` | 7 | `queue_cold_records.go:78`, `.:341` | — | Committed view |
| `362 *Queue.captureStatusObservation` | 313 | `read_snapshot.go:960,966`, `.:359` | `control_clock_test.go` | Committed view |
| `693 *Queue.jobSnapshot` | 4 | — | `fleet_http_request_timing_test.go`, `memory_stop_test.go`, `pool_custody_wording_test.go`, `profile_target_test.go`, `queue_test.go`, `queue_write_test.go`, `queue_writer_test.go`, `scarce_host_yield_test.go`, `startup_device_oom_test.go`, `wire_schema_test.go` | Committed view |
| `699 *Queue.jobSnapshotRead` | 7 | `http.go:274,286` | — | Committed view |
| `707 *Queue.jobSnapshotReceipt` | 104 | `.:694,700` | — | Committed view |
| `813 *Queue.jobSnapshotCapture` | 19 | `.:751` | — | Committed view |
| `833 *Queue.statusSnapshot` | 3 | `queue.go:2222` | — | Committed view |
| `837 *Queue.statusSnapshotOptions` | 29 | `privacy.go:35`, `.:834` | `memory_stop_test.go` | Committed view |
| `872 *Queue.statusSnapshotGeneration` | 71 | `.:846,851` | — | Committed view |
| `966 *Queue.initStatusPlanning` | 3 | `status_history.go:31`, `.:825,919` | — | Committed view |

</details>

<details>
<summary>submission_advice.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `11 *Queue.submitWithDeadlineGuidance` | 14 | `http.go:353` | — | Committed view |
| `35 *Queue.captureResolveSnapshot` | 27 | `.:149` | — | Committed view |
| `66 *resolveSnapshot.planner` | 63 | `.:169` | — | Committed view |
| `137 *Queue.captureResolveView` | 34 | `portability.go:122`, `resolve.go:88`, `resolve_native.go:13` | — | Committed view |

</details>

<details>
<summary>types.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `148 Spec` | 73 | `internal/authoring/adapter.go:47,327`, `internal/authoring/resolve.go:26,27,182`, `internal/authoring/selected.go:19,31`, `internal/authoring/submission.go:222,357`, `internal/cli/file.go:43`, `internal/cli/run.go:101`, `advanced.go:87,91,149,163,172,178,190,194`, `attempt_move.go:196`, `authoring_origin.go:18,28`, `checkpoint_input_expiry.go:71`, `checkpoint_local.go:22,23,24,33,143`, `client_helpers.go:22,35,341,359`, `client_run_outputs.go:29,59,64`, `client_submit_files.go:13`, `command_discovery.go:16,22,42`, `command_portability.go:10`, `compatibility_hold.go:89`, `control_clock.go:238`, `entry_coverage.go:47`, `execution.go:120,172,309`, `extension_check.go:213,295`, `extension_composition.go:63,180,196,218,283`, `extension_files.go:252`, `extension_prepare.go:99`, `extension_qualification.go:325,355,556`, `extensions.go:111,114,127,148,206,208,210,403`, `failure_artifacts.go:59,85`, `fairness.go:61,71,231,235`, `fan_out.go:42,44,92,108`, `file_cache.go:22`, `file_import_client.go:36`, `files.go:305,672,784,785,796,816`, `fleet_start.go:16,17`, `host_cpu.go:15`, `host_launch.go:29,86`, `http.go:296,328,1151`, `memory_pools.go:669,678`, `model_snapshot_resume.go:18,33`, `model_snapshots.go:119,121,172`, `native_environment.go:11,59`, `observation_copy.go:195`, `output_delivery_patterns.go:119`, `path_diagnostics.go:107`, `piece_dependency.go:42,50,88,103`, `placement_advice.go:32,61,97,120`, `placement_preferences.go:17,39,80,84,152`, `placement_status.go:70`, `placement_support.go:154`, `portability.go:24,349`, `priority_policy.go:51,69,163,184,190`, `privacy.go:279`, `profile_target.go:288`, `quality.go:51`, `queue.go:815,821,826,1395`, `resolve.go:22,167,284,453`, `scarce_host_yield.go:47`, `shared_input_capacity.go:161,180,209`, `shared_inputs.go:96,105,112,193,195`, `staging_cause.go:213`, `start_deadline.go:27`, `status_compact.go:221,482`, `status_options.go:178`, `storage_family.go:31`, `submission.go:52,74,88`, `submission_advice.go:11`, `target_payload.go:7`, `tools.go:28`, `.:222,656`, `wait_index.go:79,80`, `wall_time.go:11,15`, `work_history.go:133,204,210`, `worker_data.go:51,53,60,70,75,139,152`, `internal/submission/receipt.go:20`, `internal/submission/run.go:293` | `attempt_move_test.go`, `checkpoint_direct_test.go`, `checkpoint_migration_test.go`, `client_submit_files_test.go`, `cmd/myce/dev_pause_yield_test.go`, `cmd/myce/dev_probes_test.go`, `completion_webhook_test.go`, `consumer_contract_test.go`, `disk_demand_floor_test.go`, `disk_sweep_review2_test.go`, `disk_sweep_review_test.go`, `entry_coverage_test.go`, `exclusive_test.go`, `extension_files_publication_test.go`, `file_transfer_test.go`, `fleet_upgrade_test.go`, `host_cpu_test.go`, `internal/authoring/adapter_lowering_test.go`, `internal/authoring/prebuilt_test.go`, `internal/authoring/resolve_test.go`, `inventory_pacing_test.go`, `item4_evidence_upgrade_test.go`, `memory_expected_test.go`, `memory_pools_test.go`, `native_check_output_test.go`, `native_group_test.go`, `native_namespace_signal_linux_test.go`, `off_limits_start_test.go`, `output_publication_test.go`, `placement_plan_shared_test.go`, `placement_steering_test.go`, `planner_swap_review_test.go`, `pool_custody_wording_test.go`, `prelaunch_refusal_publication_test.go`, `preparation_preemption_test.go`, `queue_disk_io_repro_test.go`, `queue_status_read_test.go`, `queue_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_guard_test.go`, `rank_reclaim_test.go`, `request_budget_regression_test.go`, `request_budget_review_test.go`, `request_budget_test.go`, `shared_queue_member_test.go`, `status_compact_test.go`, `status_view_test.go`, `storage_envelope_test.go`, `submission_test.go`, `submit_verification_test.go`, `wire_schema_test.go`, `work_history_test.go`, `worker_move_scenario_test.go` | Existing caller |
| `420 Copy` | 28 | `attempt_move.go:308`, `extension_qualification.go:156`, `host_maintenance.go:147`, `machine_placement.go:372,482`, `memory_pools.go:51`, `model_snapshot_resume.go:170`, `observation_copy.go:154,168`, `queue.go:1348,2976`, `status_compact.go:259,260,263`, `.:645` | `checkpoint_stop_dev_test.go`, `owner_freeze_test.go`, `save_exit_deadline_test.go` | Existing caller |
| `465 Job` | 205 | `internal/cli/run_entry.go:62`, `internal/cli/run_wait.go:44`, `adaptive_fairness.go:62`, `advanced.go:211,224`, `alert_recovery.go:23`, `application_progress.go:53,61,111`, `attempt_history.go:46,72,124`, `attempt_liveness.go:60,102`, `attempt_memory.go:350,354,358`, `attempt_move.go:116,135,136,140,144,158,168,207,251,259,308,326,335`, `attempt_outcome.go:132,139,142,146`, `attempt_protocol.go:214`, `attempt_resource.go:12`, `attempt_resources.go:450`, `attempt_stall.go:46,50,70`, `attempt_stop.go:38,84`, `attempt_storage.go:170,179,186,238`, `cache_references.go:123,133,189`, `cancellation.go:30,34,51,131,160,176,193,229,241,250,251,252,261,361,375,388,408,444,448,476,477,478,479,498,510,527`, `capability_placement.go:48,68`, `checkpoint_direct.go:183,208`, `checkpoint_files.go:58,78,125,129,159,175,227,301,325,348,392`, `checkpoint_input_expiry.go:31,44,56,96,130`, `checkpoint_io.go:174,178`, `checkpoint_launch.go:63`, `checkpoint_layout.go:73`, `checkpoint_legacy_compat.go:192`, `checkpoint_local.go:64,86,108,138,143,145,153,154,164,165,180`, `checkpoint_migration.go:21,25,35,39,46,53,107,130,206`, `checkpoint_ownership.go:41,46,90,130,138,154,186`, `checkpoint_progress.go:49,144`, `checkpoint_recovery.go:3,9,17,43,51`, `checkpoint_target.go:40,47,55,61,73,84,100,118,140,159`, `client_adaptive.go:564`, `client_helpers.go:22,35,38,71,77,88,92,93,113,119,175,181,207,290,340,410,416`, `client_logs.go:69,102`, `client_run_outputs.go:114`, `client_wait_batch.go:54`, `client_wait_jobs.go:20`, `command_discovery.go:79,85,102,115,131`, `command_started.go:8,32`, `compatibility_hold.go:39,57`, `completion.go:23,37,55`, `completion_placement.go:21,25`, `completion_webhook.go:54,63,98,275,301,313,333`, `control_clock.go:231,238,262`, `cpu_demand.go:37,64,96,122,219`, `deadline_guidance.go:25,64,83`, `declared_isolation.go:50,73,77,95,111,129`, `device_fault.go:569`, `disk_headroom.go:33,42,50,89,118,166,185,193,197,202,287,381,384,423,450,482`, `engine.go:57`, `entry_coverage.go:74,82,88,100,140,156`, `environment_dead_end.go:7`, `environment_failure.go:244,248,261`, `environments.go:376,392,418,455,548,572,617`, `events.go:33,245`, `evidence_budget.go:295,411`, `execution_evidence.go:26`, `execution_findings.go:45,86,92,193,207,242,312,344,360`, `extension_bundle_store.go:145,180,254,268,342,405,420`, `extension_check.go:333`, `extension_files.go:41,209,212,216,314`, `extension_local.go:593`, `extension_prepare.go:50,99,105`, `extension_qualification.go:20,27,57,81,138,169,287,292,325,374,487,555,587,689`, `extensions.go:438,482,487,493,499,507,509,517,603`, `failure_artifacts.go:221,338,430,492`, `fairness.go:212,220,254,281`, `fan_out.go:163,191,201,219,231,240,274`, `fault_evidence.go:138`, `file_checkpoint.go:22,26,96,109,165`, `file_retention.go:241,253,260,288,307,340,417`, `files.go:93,788,828`, `fleet_start.go:29,95,137,152,255,267`, `gpu_sharing.go:19,66,89,97,108,158`, `health_alerts.go:441`, `health_incidents.go:53`, `health_remaining.go:114,118,122,179`, `history_retention.go:65,87,115,238,240`, `hold.go:216`, `host_avoidance.go:18,48,66,80,88`, `host_cpu.go:134,171,203,205`, `host_disable_queue.go:5`, `host_interruptions.go:23`, `host_inventory_observer.go:104,106`, `host_launch.go:54,72,122,135,159`, `host_maintenance.go:147`, `host_memory.go:350,377,382`, `host_obligations.go:50,58,68`, `http.go:263,272,301`, `idle_history.go:187,195,208,216,254`, `idle_slots.go:70`, `input_bindings.go:21`, `input_staging.go:7`, `inventory_observation.go:167`, `job_ledger.go:51,87,100,104,303,327,345,381,413,439`, `job_pause.go:40,46,49,50,115,131,155,179,184,188`, `job_resize.go:39`, `job_runtime.go:16`, `jobfiles_adapter.go:19,98,165`, `jobfiles_worker.go:70,140,199,206`, `launch_capacity.go:38,65,101,111,122,159`, `launch_timings.go:178`, `log_retention.go:96`, `machine_placement.go:180,191,195,211,236,299,370,482`, `maintenance_relations.go:14,45,120`, `measured_card.go:85`, `measured_ram.go:37,44,58,65`, `memory_admission.go:134`, `memory_ceiling.go:400`, `memory_envelope.go:109`, `memory_evidence.go:262`, `memory_expected.go:101,109,129,180,212,335,400,467`, `memory_learning.go:27,31,65`, `memory_planning.go:16,28`, `memory_pools.go:38,42,51,101,128,133,141,174,181,203,270,289,331,348,371,429,502,516,546,574,652,689`, `memory_pressure.go:38,50`, `memory_room.go:159,169,190`, `memory_shadow_worker.go:72,109,304,311,319`, `memory_stop_worker.go:162,198`, `model_snapshot_resume.go:59,76,99,139,156,169`, `model_snapshots.go:309,355,412,448,505`, `native_environment.go:29`, `native_extension.go:12`, `native_group.go:90,303,1066`, `native_isolation_refusal.go:94`, `native_isolation_retry.go:27,36,47,61,65,83,108,128`, `native_network.go:5,55,71`, `npm.go:29`, `observation_copy.go:161,194,195`, `observation_prefix.go:66,87`, `output_delivery.go:139,145,155,258,264`, `path_diagnostics.go:143`, `payload_disk_pressure.go:70,91`, `piece_dependency.go:31,103,138,209,258,269,282,290`, `placement_adapter.go:35,54,441,512,671,711,734,740,839,927,962,990,1011,1038,1104,1207,1292,1309,1324,1352,1382`, `placement_preferences.go:91,104,109,116,120,156,160`, `placement_status.go:70,148,220`, `placement_support.go:44,154`, `placement_wait.go:9,47`, `planner_status.go:32,42,46,107,135,174`, `portability.go:183,340,408,415,503`, `priority_preemption.go:55,63,67,78`, `privacy.go:126,174,181,264`, `production_admission.go:18,48,75,95,150,204,248`, `production_drain.go:14`, `production_hold.go:163,232,236,262,267,271,278,282,286`, `profile_target.go:62,219,251,301,305,309,312,346,350`, `project_parity.go:312,321,328,635`, `publication_progress.go:190`, `publication_timings.go:117`, `queue.go:127,173,183,230,524,748,750,756,815,821,826,873,900,959,1110,1156,1222,1232,1348,1605,1623,1629,1635,2238,2447,2511,2519,2551,2666,2821,2872`, `queue_cold_records.go:64`, `queue_http_request.go:248`, `queue_persistence.go:45,51,312,758`, `queue_records.go:28,29,32,34,96,99,125,161,175,206,223,232,237,254,355`, `queue_writer.go:119,174`, `read_snapshot.go:145,146,147,162,178,256,611,617,630,695,705,727,746,847,859,1022,1033,1153,1165,1229`, `request_budget.go:497,511`, `requirement_reasons.go:31`, `reservation.go:217,235,327`, `resolve.go:92,167,168,249,339,342`, `resolve_native.go:43`, `resource_basis.go:37,88`, `rss_guard.go:273,277`, `scarce_host_yield.go:72,75,92,120`, `schedule.go:5,13,21,27,31,37,46,74`, `scratch_retention.go:96,119,291`, `shared_host.go:32,44,54,64,101`, `shared_host_yield.go:20,57,64`, `shared_input_capacity.go:230,282,283`, `shared_input_recovery.go:124`, `shared_inputs.go:134,164`, `staging_cause.go:258`, `staging_phases.go:152`, `start_deadline.go:20,37,70,74,78,103,110,121,130,138,280,286,298,308,314,354,373,377`, `start_refusal.go:10,23,52,75,106,124`, `startup_device_oom.go:30`, `status_compact.go:213,219,238,251,337,354,415,482,520`, `status_compact_view.go:97`, `status_history.go:35,44`, `status_options.go:121,122,167,176,177`, `status_page.go:11,15,47,57`, `status_read.go:44,49,53,333,334,337,347,386,387,389,391,422,611,615,625,678,682,693,699,707,792,813,899`, `status_view.go:163,180,212,234,280,299,336,343,376,385,392,402,416,425`, `storage_envelope.go:135,213,264,288`, `storage_family.go:17,63`, `submission.go:40,74,88`, `submission_advice.go:11,83,90,98`, `tools.go:37,59`, `.:900,939,1032`, `variant_status.go:55,91,102,109,156`, `wait_index.go:55,56,112,273`, `wall_time.go:28,36,40,62,79,97,104,114`, `work_history.go:137,215,219,232,243,291,337,364`, `worker.go:138,210,538,781,787,1877,1882`, `worker_attempts.go:26,53,54,780,935,942,957,979,984,995,1001,1076,1077,1178`, `worker_compiler_cache.go:39`, `worker_custodian.go:255,303,389,432,933`, `worker_custodian_gate.go:61`, `worker_data.go:170,173,185,196,410,503`, `worker_inventory.go:353`, `worker_memory_refusal.go:72`, `worker_recovery.go:79,259,871,965,1003,1006,1010`, `worker_roots.go:159,191,266,273`, `worker_start_deadline.go:145,149`, `worker_wall_time.go:22,23,43,54,70` | `attempt_move_test.go`, `attempt_protocol_test.go`, `attempt_release_test.go`, `checkpoint_direct_test.go`, `checkpoint_files_test.go`, `checkpoint_local_test.go`, `checkpoint_migration_test.go`, `checkpoint_restart_test.go`, `checkpoint_slow_queue_dev_test.go`, `checkpoint_stop_dev_test.go`, `client_helpers_test.go`, `client_result_files_test.go`, `client_wait_batch_test.go`, `cmd/myce/dev_pause_yield_test.go`, `cmd/myce/dev_probes_test.go`, `cmd/myce/status_test.go`, `completion_webhook_test.go`, `consumer_contract_test.go`, `container_refusal_linux_test.go`, `control_clock_test.go`, `dev_probes_test.go`, `disk_demand_floor_test.go`, `disk_sweep_dev_test.go`, `disk_sweep_review2_test.go`, `disk_sweep_review_test.go`, `entry_coverage_test.go`, `exclusive_test.go`, `extension_files_publication_test.go`, `fleet_http_request_timing_test.go`, `fleet_normal_test.go`, `fleet_upgrade_test.go`, `hermetic_probes_test.go`, `host_maintenance_test.go`, `http_test.go`, `inventory_pacing_test.go`, `item4_evidence_upgrade_test.go`, `job_ledger_test.go`, `job_pause_test.go`, `job_pause_yield_test.go`, `job_runtime_test.go`, `launch_capacity_test.go`, `machine_placement_test.go`, `machine_worker_test.go`, `maintenance_relations_test.go`, `measured_ram_test.go`, `memory_ceiling_test.go`, `memory_expected_test.go`, `memory_pools_test.go`, `memory_room_test.go`, `memory_stop_test.go`, `native_check_output_test.go`, `native_group_test.go`, `native_namespace_signal_linux_test.go`, `off_limits_start_test.go`, `output_publication_test.go`, `owner_freeze_test.go`, `planner_swap_review_test.go`, `pool_custody_wording_test.go`, `production_admission_test.go`, `production_pause_test.go`, `profile_target_test.go`, `queue_checkin_contention_test.go`, `queue_cutover_test.go`, `queue_fixtures_test.go`, `queue_history_test.go`, `queue_persistence_test.go`, `queue_records_ledger_test.go`, `queue_service_policy_test.go`, `queue_startup_scale_test.go`, `queue_status_read_test.go`, `queue_test.go`, `queue_writer_test.go`, `rank_reclaim_dev_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_guard_test.go`, `rank_reclaim_round3_test.go`, `rank_reclaim_test.go`, `read_snapshot_test.go`, `request_budget_regression_test.go`, `request_budget_review_test.go`, `request_budget_test.go`, `save_exit_deadline_test.go`, `scratch_retention_test.go`, `shared_host_pressure_test.go`, `shared_queue_cutover_test.go`, `shared_queue_fencing_test.go`, `shared_queue_member_test.go`, `status_compact_test.go`, `storage_envelope_test.go`, `wait_index_test.go`, `wire_schema_test.go`, `work_history_test.go`, `worker_custodian_linux_test.go`, `worker_custodian_unit_test.go`, `worker_move_scenario_test.go`, `worker_recovery_test.go`, `worker_test.go` | Existing caller |
| `670 Machine` | 131 | `adaptive_fairness.go:26`, `adaptive_probe.go:208`, `advanced.go:211`, `application_progress.go:111`, `attempt_move.go:251`, `attempt_stall.go:57,70`, `availability.go:274,280,290,305,312,342,369,390`, `batch_room.go:3,12`, `cache_references.go:175`, `capability.go:54,127`, `capability_placement.go:5,31,48,68`, `checkpoint_target.go:73,84,100,140,159`, `command_discovery.go:79,85,102,115`, `compatibility_hold.go:39`, `completion_placement.go:21`, `component_exclusion.go:219`, `control_clock.go:17,45,49,65,69,84,107,111,170,231,244`, `control_cpu.go:86`, `cpu_demand.go:64,96`, `dev.go:218`, `device_fault.go:569,580`, `device_groups.go:79,94`, `device_maintenance.go:114`, `device_recovery.go:128`, `device_use.go:23`, `disk_headroom.go:50,89,118,197,287,369,381,384,423,450`, `disk_sweep.go:451`, `efficiency_utilization.go:21`, `engine.go:70`, `enrollment.go:34,42,103`, `entry_coverage.go:74,100`, `environment_failure.go:117,121,125,148,244,248,261`, `environments.go:376,392,418,455,504,510,529,547,572,586,617,1683,1712`, `environments_prune.go:119`, `extension_check.go:46,71,76,78`, `extension_composition.go:238,254,267,283,330`, `extension_local.go:398,465,497,525,575`, `extension_prepare.go:22,31,43,50,76,85,269,282,283,284,314,332`, `extension_qualification.go:39,232,241,287,292,299,385,462,671,689`, `extensions.go:438,482,487,493,603`, `external_memory.go:88`, `external_memory_probe.go:93`, `fairness.go:203,204,208`, `fan_out.go:219,240`, `fault_evidence.go:210`, `fleet_handover.go:38`, `fleet_queue_runtime.go:119,155`, `fleet_runtime.go:313,327`, `fleet_start.go:29,197,220,255,267`, `fleet_upgrade.go:371,395`, `gpu_sharing.go:19,66,141`, `health_alerts.go:610`, `health_remaining.go:179`, `host_avoidance.go:18,48,80`, `host_cpu.go:82,134,171,193,199,203,214,224,237,245`, `host_health_delivery.go:20,40,65,105,127`, `host_hygiene.go:513,520,540`, `host_hygiene_mount.go:425`, `host_hygiene_pressure.go:14`, `host_hygiene_queue.go:14,45,101`, `host_inventory_observer.go:104`, `host_launch.go:72,93,99,106,111,122,135,482,494`, `host_maintenance.go:50,154,283,360,361`, `host_memory.go:9,23,33,37,116`, `host_memory_budget.go:74`, `host_memory_rebase.go:93`, `host_obligations.go:113`, `host_role.go:36`, `idle_history.go:228,254`, `idle_slot_report.go:56,58`, `idle_slots.go:35,69,74`, `inventory_observation.go:32,187`, `launch_capacity.go:38,122`, `machine_placement.go:13,24,29,31,63,67,71,83,92,95,120,121,127,129,145,151,172,195,227,236,278,299,309,314,322,326,340,347,349,377,449,473,482,495,499`, `measured_card.go:14,18,22,43`, `measured_host_memory.go:16,32,63,71`, `measured_ram.go:12,17,22,28,32,37,44,58,65,70,84,90`, `memory_admission.go:75,114`, `memory_evidence.go:262`, `memory_expected.go:304,400`, `memory_observation_identity.go:3`, `memory_owners.go:23,92,138,213,237`, `memory_planning.go:8,9,15,21,28,45`, `memory_pools.go:68,77,128,133,141,174,203,222,236,257,270,289,331,483,490,502,516,546`, `memory_pressure.go:50`, `memory_room.go:10,49,65,72,116,127,143,159,169,190`, `memory_shadow_queue.go:47`, `memory_shadow_worker.go:109,292,304`, `memory_stop.go:11`, `memory_stop_worker.go:45,85,97`, `model_snapshot_resume.go:18,33,76`, `native_group.go:90`, `native_isolation_retry.go:36,65`, `native_network.go:5,24,51`, `npm.go:29`, `payload_disk_pressure.go:91`, `placement_adapter.go:46,47,126,352,414,512,821,839,927,928,962,963,990,1011,1038,1207,1253,1292,1336,1352,1382,1418`, `placement_env.go:9`, `placement_preferences.go:116,120,144,156,160`, `placement_status.go:148`, `placement_support.go:38,44`, `planner_snapshot.go:10`, `planner_status.go:107,114,124,128,135,165,174`, `priority_preemption.go:81,91,101`, `production_admission.go:18,48,75,95,150`, `production_hold.go:232,236,262,267,271,278,282,286,345`, `profile_target.go:62,219,251,281,288,312,346,350,418`, `project_parity.go:312,321,328`, `quality.go:51`, `queue.go:128,524,756,1996,2203,2238,2533,2535,2692,2872`, `queue_catalog.go:94,98,112,113,137`, `queue_contact.go:121,332,339,350,386,395`, `queue_persistence.go:94,295,447`, `queue_records.go:24,358`, `queue_sleep.go:10`, `queue_writer.go:121,174`, `reservation.go:55,117,327,349`, `resolve.go:342`, `scarce_host_yield.go:75,120`, `schedule.go:5,13,21,27,31,37,46,74`, `shared_host.go:32,44,54,64,101,117,133`, `shared_host_cpu.go:53`, `shared_host_pressure.go:59,125,137,161`, `shared_host_yield.go:64,81`, `shared_input_capacity.go:161,180,267,282`, `shared_inputs.go:195`, `start_deadline.go:334`, `status_compact.go:200,201,280,415`, `status_read.go:425,427`, `status_view.go:13,24,110,468,486`, `storage_envelope.go:135,213`, `submission_advice.go:30,107,165`, `tool_inventory.go:66`, `tools.go:37,59`, `.:797,857,1033`, `unified_cuda_admission.go:3,7,19`, `usage.go:77,82,134`, `variant_status.go:55,102,109,143`, `work_history.go:267`, `worker.go:168`, `worker_attempts.go:29,76,92,127,524,984,995,1001,1181`, `worker_custodian.go:45`, `worker_data.go:60,70`, `worker_inventory.go:83,607,618`, `worker_removal.go:28`, `worker_restart.go:88,95`, `worker_roots.go:22,69,79,159,189,191,262,266` | `attempt_move_test.go`, `attempt_protocol_test.go`, `capability_placement_test.go`, `control_clock_test.go`, `disk_demand_floor_test.go`, `disk_sweep_review2_test.go`, `disk_sweep_review_test.go`, `entry_coverage_test.go`, `fleet_upgrade_test.go`, `host_avoidance_test.go`, `host_backfill_test.go`, `host_cpu_test.go`, `host_maintenance_test.go`, `internal/submission/receipt_test.go`, `inventory_pacing_test.go`, `item4_evidence_upgrade_test.go`, `learned_memory_test.go`, `machine_device_settings_test.go`, `machine_placement_test.go`, `measured_host_memory_test.go`, `measured_ram_test.go`, `memory_admission_test.go`, `memory_expected_test.go`, `memory_room_test.go`, `native_isolation_hardware_test.go`, `off_limits_start_test.go`, `placement_plan_shared_test.go`, `placement_steering_test.go`, `production_pause_test.go`, `queue_catalog_test.go`, `queue_checkin_contention_test.go`, `queue_fixtures_test.go`, `queue_history_test.go`, `queue_sleep_test.go`, `queue_test.go`, `queue_wal_checkpoint_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_guard_test.go`, `rank_reclaim_round3_test.go`, `removed_features_review_test.go`, `shared_host_pressure_test.go`, `shared_host_test.go`, `shared_queue_fencing_test.go`, `shared_queue_member_test.go`, `status_compact_test.go`, `storage_envelope_test.go`, `unified_cuda_admission_test.go`, `value_placement_test.go`, `work_history_test.go`, `worker_custodian_linux_test.go`, `worker_move_scenario_test.go` | Existing caller |
| `838 Checkin` | 22 | `attempt_protocol.go:15,33,164`, `cancellation.go:383`, `current_protocol.go:8`, `device_telemetry.go:29,57`, `fault_evidence_wire.go:13,25`, `host_launch.go:378`, `host_ram_gate_wire.go:11,27`, `http.go:429,1028`, `launch_timings.go:225,233`, `payload_disk_pressure.go:17,30`, `production_hold.go:212`, `queue_checkin.go:15,19,29,37,54`, `queue_sleep.go:10`, `resolve_nas.go:114`, `staging_phases.go:201,209`, `tool_inventory.go:44,66,121,147`, `worker_attempts.go:1515`, `worker_disk_budget_wire.go:20,36,47,62,67`, `worker_removal.go:28` | `attempt_move_test.go`, `attempt_protocol_release_test.go`, `attempt_protocol_test.go`, `attempt_release_test.go`, `checkin_fixture_test.go`, `consumer_contract_test.go`, `control_clock_test.go`, `current_protocol_test.go`, `device_groups_test.go`, `disk_sweep_review2_test.go`, `files_test.go`, `fleet_normal_test.go`, `fleet_upgrade_test.go`, `host_maintenance_test.go`, `http_test.go`, `internal/submission/receipt_test.go`, `item4_evidence_upgrade_test.go`, `job_pause_test.go`, `machine_placement_test.go`, `machine_worker_test.go`, `memory_room_test.go`, `memory_stop_test.go`, `production_pause_test.go`, `production_retry_test.go`, `queue_checkin_contention_test.go`, `queue_contact_test.go`, `queue_cutover_test.go`, `queue_fixtures_test.go`, `queue_shutdown_test.go`, `queue_sleep_test.go`, `queue_test.go`, `queue_wal_checkpoint_test.go`, `queue_write_test.go`, `queue_writer_test.go`, `rank_reclaim_round3_test.go`, `request_budget_test.go`, `shared_queue_fencing_test.go`, `shared_queue_member_test.go`, `worker_custodian_linux_test.go` | Existing caller |
| `860 Reply` | 53 | `attempt_protocol.go:33,71,115,119,121,125,156,164,166,169,179,183,188,192,196`, `extension_bundle_store.go:202,216,228,240`, `fleet_runtime.go:207`, `host_launch.go:482`, `http.go:480`, `machine_placement.go:377`, `placement_adapter.go:1253`, `planner_snapshot.go:10`, `queue_checkin.go:15,19,29,37,54,60,65,68,72,86,529,539`, `tool_inventory.go:66,147` | `attempt_protocol_test.go`, `attempt_release_test.go`, `checkin_fixture_test.go`, `current_protocol_test.go`, `http_test.go`, `item4_evidence_upgrade_test.go`, `machine_placement_test.go`, `machine_worker_test.go`, `memory_expected_test.go`, `queue_sleep_test.go`, `queue_test.go`, `queue_write_test.go`, `queue_writer_test.go`, `rank_reclaim_fleet_test.go`, `rank_reclaim_test.go`, `shared_queue_fencing_test.go`, `shared_queue_member_test.go` | Existing caller |
| `949 Result` | 39 | `attempt_disk.go:9`, `attempt_history.go:46`, `attempt_outcome.go:174,250,386,393,422`, `attempt_protocol.go:154`, `attempt_resource.go:12`, `attempt_stop.go:38,84,100,104`, `attempt_storage.go:238`, `cancellation.go:164,306,375,394`, `checkpoint_legacy_compat.go:219`, `checkpoint_target.go:61`, `cpu_demand.go:122`, `dev_worker_trace.go:81`, `entry_coverage.go:156`, `extension_bundle_store.go:291`, `failure_artifacts.go:221`, `fault_evidence_wire.go:17,38`, `file_checkpoint.go:16,165`, `finalization.go:164`, `gpu_sharing.go:158`, `host_avoidance.go:66`, `host_disable_queue.go:17`, `host_launch.go:183`, `host_obligations.go:12,53,81,87,92`, `host_ram_gate_wire.go:15,44`, `http.go:521,529,1045,1047,1049`, `job_ledger.go:87,100,238,245,265,333`, `jobfiles_worker.go:201`, `launch_capacity.go:24,65,101`, `launch_timings.go:229,247`, `memory_envelope.go:109`, `memory_expected.go:335,400`, `memory_learning.go:5,28,31,65`, `memory_pools.go:371`, `model_snapshot_resume.go:59,188`, `native_check_failure.go:30`, `native_group.go:264,446,1058,1430`, `native_isolation_refusal.go:94`, `native_isolation_retry.go:47`, `output_delivery.go:213`, `owner_freeze.go:204`, `payload_disk_pressure.go:163,177`, `production_hold.go:190,225`, `program_usage.go:18`, `publication_timings.go:117`, `queue.go:1255,1257,1605,1612,1619,1623,1629,1635,1641,1789,1799,2585,2589,2594`, `reservation.go:235,236`, `rss_guard.go:222`, `scarce_host_yield.go:100`, `staging_phases.go:205,225`, `start_deadline.go:236`, `start_refusal.go:23,39`, `storage_envelope.go:264,288`, `.:989`, `wall_time.go:70,97,104,114`, `work_history.go:364`, `worker.go:185,1394,1588`, `worker_attempts.go:180,363,375,421,646,768,772,839,1636,1648`, `worker_custodian.go:219,933,941,947`, `worker_custodian_linux.go:83`, `worker_custodian_recovery.go:92,174`, `worker_custodian_startup_darwin.go:164`, `worker_data.go:472`, `worker_recovery.go:80,109,270,278,308,338,342`, `worker_start_deadline.go:170`, `worker_wall_time.go:70` | `attempt_move_test.go`, `attempt_protocol_test.go`, `attempt_release_test.go`, `checkpoint_migration_test.go`, `checkpoint_restart_test.go`, `checkpoint_stop_dev_test.go`, `container_refusal_linux_test.go`, `current_protocol_test.go`, `files_test.go`, `fleet_normal_test.go`, `internal/submission/receipt_test.go`, `job_record_codec_test.go`, `launch_capacity_test.go`, `machine_worker_test.go`, `native_group_test.go`, `pool_custody_wording_test.go`, `queue_test.go`, `shared_queue_fencing_test.go`, `shared_queue_member_test.go`, `stale_replay_release_test.go`, `startup_device_oom_test.go`, `storage_envelope_test.go`, `work_history_test.go`, `worker_custodian_unit_test.go` | Existing caller |
| `1000 Snapshot` | 35 | `http.go:168,216`, `privacy.go:30,34,42`, `queue.go:2218,2220,2224,2234,2238`, `status_compact.go:541,582`, `status_compact_view.go:111`, `status_read.go:237,833,837,840,859,872,875,882,887,901,912,915`, `internal/statusdoc/statusdoc.go:93` | `cmd/myce/dev_probes_test.go`, `http_test.go`, `queue_status_read_test.go`, `queue_test.go`, `status_compact_test.go`, `status_options_test.go`, `status_view_test.go` | Existing caller |

</details>

<details>
<summary>unified_cuda_admission.go (P)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `3 unifiedCUDA` | 3 | `host_memory.go:42,367`, `memory_pools.go:175,337`, `memory_shadow_worker.go:85,192`, `memory_stop_worker.go:176`, `placement_adapter.go:754`, `.:8` | — | Measured host facts |
| `7 hostHasUnifiedCUDA` | 11 | `memory_room.go:100`, `memory_stop.go:13`, `memory_stop_worker.go:52`, `placement_adapter.go:132`, `shared_host.go:237` | — | Measured host facts |
| `19 unifiedCUDAFloor` | 27 | `shared_host.go:253` | — | Physical room and launch |

</details>

<details>
<summary>wait_index.go (V)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `34 waitTimestamp` | 7 | `.:56,58,59,121,133` | — | Committed view and wake |
| `43 WaitState.Terminal` | 1 | `internal/cli/wait.go:58` | — | Committed view and wake |
| `46 WaitState.StatusLine` | 7 | `internal/cli/run_wait.go:49`, `internal/cli/wait.go:61` | — | Committed view and wake |
| `55 WaitState.Job` | 9 | `internal/cli/wait.go:55`, `client_helpers.go:218`, `client_logs.go:87`, `client_wait_batch.go:66`, `client_wait_jobs.go:177`, `.:47` | — | Committed view and wake |
| `79 observationIntent.spec` | 3 | `observation_prefix.go:62,63` | — | Committed view and wake |
| `95 *Queue.waitIndex` | 17 | `http.go:47`, `observation_limit.go:44`, `.:279` | `queue_test.go`, `wait_index_test.go` | Committed view and wake |
| `112 *waitStateIndex.set` | 32 | `.:107,176` | — | Committed view and wake |
| `147 *Queue.publishWaitStates` | 41 | `queue_writer.go:376` | — | Committed view and wake |
| `189 *waitStateIndex.observationPriority` | 17 | `observation_limit.go:132,135` | — | Committed view and wake |
| `206 *waitStateIndex.readContext` | 35 | `http.go:268`, `.:255` | — | Committed view and wake |
| `241 *waitStateIndex.waitFor` | 30 | `.:301` | `runtime_helpers_test.go` | Committed view and wake |
| `271 publicWaitReply` | 6 | `http.go:271`, `.:260,266` | — | Committed view and wake |
| `277 API.registerWait` | 28 | `http.go:46` | — | Committed view and wake |

</details>

<details>
<summary>worker.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `280 *process.deliver` | 9 | `events.go:208,213,215,227`, `native_group.go:730,1443`, `.:1432`, `worker_attempts.go:232,444,757`, `worker_custodian.go:829,832`, `worker_wall_time.go:67` | `attempt_move_test.go`, `native_credentials_test.go`, `native_group_test.go`, `native_isolation_darwin_test.go`, `native_isolation_hardware_test.go`, `native_isolation_linux_test.go`, `save_exit_deadline_test.go`, `startup_device_oom_test.go` | Exact worker report or control |
| `300 *process.deliverLocked` | 71 | `owner_freeze.go:154,156`, `.:287` | — | Exact worker report or control |
| `372 *process.enforceGrace` | 7 | `events.go:229`, `native_group.go:1453`, `.:476`, `worker_attempts.go:238,300`, `worker_custodian.go:838` | `save_exit_deadline_test.go` | Exact worker report or control |
| `393 *process.stopLocked` | 62 | `payload_disk_pressure.go:155`, `rss_guard.go:154`, `.:322,369,376` | — | Exact worker report or control |
| `538 Worker.startContext` | 998 | `checkpoint_launch.go:95` | `worker_test.go` | Exact worker report or control |
| `1624 Worker.Run` | 248 | `dev.go:256`, `worker_startup.go:128,139` | `attempt_protocol_test.go`, `machine_worker_test.go`, `shared_queue_member_test.go`, `worker_move_scenario_test.go`, `worker_service_shutdown_test.go`, `worker_test.go` | Exact worker report or control |
| `1877 Worker.checkJobRAM` | 4 | `.:610,890` | — | Exact worker report or control |
| `1882 Worker.checkJobRAMWithReservations` | 9 | `memory_pools.go:609`, `.:1879` | — | Exact worker report or control |

</details>

<details>
<summary>worker_attempts.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `69 *attemptSupervisor.stopAdmission` | 7 | `.:158,160,185,1099,1110` | — | Exact worker report or control |
| `92 Worker.sampleHeartbeatMemory` | 34 | `.:1471` | — | Exact worker report or control |
| `127 Worker.sampleHeartbeatHostMemory` | 27 | `.:118` | — | Exact worker report or control |
| `176 *attemptSupervisor.authorizeYieldStop` | 13 | `.:435` | — | Exact worker report or control |
| `780 Worker.currentAttemptHostMemory` | 27 | `.:490` | — | Exact worker report or control |

</details>

<details>
<summary>worker_custodian.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `152 *custodianControl.requestStop` | 9 | `.:311,567` | — | Exact worker report or control |
| `303 persistUnadoptedCustodianStop` | 11 | `worker_attempts.go:380` | — | Exact worker report or control |
| `536 *attemptCustodian.snapshot` | 5 | `attempt_liveness_worker.go:185`, `attempt_resources.go:504`, `memory_shadow_worker.go:96`, `owner_freeze.go:77`, `rss_guard.go:298`, `worker.go:333`, `.:333,368,395,543,604` | — | Exact worker report or control |
| `563 *attemptCustodian.stopLocked` | 14 | `worker.go:395` | — | Exact worker report or control |

</details>

<details>
<summary>worker_memory_refusal.go (F)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `12 AdmissionDetail` | 15 | `alert_recovery.go:19,23`, `attempt_outcome.go:63`, `diagnostics.go:161`, `health_remaining.go:105`, `launch_capacity.go:16`, `memory_pools.go:567`, `worker_custodian_gate.go:21`, `.:44,65,72,87` | — | Qualified stop and containment |
| `30 HostGrowthContributor` | 13 | `.:24,64` | — | Qualified stop and containment |
| `44 admissionError` | 1 | `attempt_outcome.go:210`, `engine.go:251`, `memory_pools.go:571`, `worker_custodian_gate.go:33`, `.:46,62,69,73` | — | Qualified stop and containment |
| `46 *admissionError.Error` | 16 | — | — | Qualified stop and containment |
| `62 *admissionError.Unwrap` | 1 | — | — | Qualified stop and containment |
| `64 refuseAdmission` | 7 | `engine.go:233`, `host_memory_budget.go:69`, `memory_pools.go:595,604,607`, `worker.go:764`, `worker_attempts.go:963,1642` | `launch_capacity_test.go` | Qualified stop and containment |
| `72 admissionDetail` | 14 | `attempt_outcome.go:152`, `native_group.go:295`, `worker_custodian_gate.go:89` | `launch_capacity_test.go` | Qualified stop and containment |
| `87 safeAdmissionDetail` | 64 | `alert_recovery.go:28`, `diagnostics.go:217,419`, `launch_capacity.go:89`, `worker_custodian_gate.go:32`, `.:84` | — | Qualified stop and containment |

</details>

<details>
<summary>xe_memory.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `18 xeVRAMRegions` | 29 | `.:53` | — | Measured probe or reader |
| `52 xeFreeVRAMGB` | 10 | `xe_memory_linux.go:77` | — | Measured probe or reader |

</details>

<details>
<summary>xe_memory_linux.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `30 xeQuery` | 6 | `.:60,69` | — | Measured probe or reader |
| `41 nativeXeFreeMemory` | 38 | `install.go:115` | — | Measured probe or reader |

</details>

<details>
<summary>xe_memory_other.go (Boundary)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `10 nativeXeFreeMemory` | 3 | `install.go:115` | — | Measured probe or reader |

</details>

<details>
<summary>internal/placement/place.go (A)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `217 *pass.place` | 57 | `.:141` | — | Planner |
| `399 route` | 28 | `internal/placement/fences.go:53,226,380,433,444,517,528,541,717,808,811,838,993,1065`, `.:222,224,295,296,302,349,378,417,434,439,472,485,506,518,535,540,556,574,575,586,705,757,969,1002,1041` | — | Existing caller |
| `434 *pass.fit` | 35 | `internal/placement/fences.go:683,724,816,1039`, `.:127,227` | — | Planner |

</details>

<details>
<summary>internal/placement/plan.go (A)</summary>

| Declaration | Lines | Production references | Test files | Caller replacement |
| --- | ---: | --- | --- | --- |
| `10 Plan` | 8 | `placement_adapter.go:1119,1121,1140,1253,1308`, `planner_snapshot.go:20`, `planner_status.go:32`, `start_deadline.go:155`, `internal/placement/fences.go:541,586,717,838,932`, `internal/placement/place.go:54,59,217,349`, `internal/placement/stops.go:78` | `internal/placement/bypass3_test.go`, `internal/placement/decisions_test.go`, `internal/placement/differential_test.go`, `internal/placement/harness_fence_test.go`, `internal/placement/harness_test.go`, `internal/placement/my71_test.go`, `internal/placement/properties_test.go`, `internal/placement/reclaim_test.go`, `internal/placement/review_test.go`, `internal/placement/round3_test.go` | Existing caller |

</details>


#### Recheck on the pinned Go tree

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

#### Existing probe evidence

The #2468 notes report Linux CPU cgroup containment and discrete XPU
per-card residency, driver RAM accounting outside the cgroup, and
measured kill/reclaim. #2584 established dedicated macOS cold custody
and the solitary native guard. On unified CUDA, the bounded 1 GiB sample
recovered at least 80% about 114 ms after SIGKILL. The reported 5.2 s
detection path at 8.06 GiB/s would require about 42 GiB before reclaim.
This is enough to retain #2623's measured/floored sharing boundary while
the release owner qualifies representative unified detection and reclaim.
[#2468 measurements and next steps](https://github.com/1kuna/mycelium/issues/2468#issuecomment-7336046533)
