# Planner cut after the swap

[Plan item 4](plan-magical.md) · [#2467](https://github.com/1kuna/mycelium/issues/2467) · [#2468](https://github.com/1kuna/mycelium/issues/2468)

The inventory is pinned to `origin/main` at
`010a7c51a0cd11111b44a1a3055d0f296f427d3d`. It identifies **1,698
production Go lines to retire or replace**. Of these, 249 lines have a
mechanical cut and 1,449 need the designs identified below. The counts
measure gross old lines, including replaced bodies and their comments and
imports. Replacement code, test code, and removals already on main contribute
zero. Record gross and net separately in each implementation PR.

[#2697](https://github.com/1kuna/mycelium/pull/2697) put offers, stops, and
waiting decisions on `internal/placement`. Main already lacks
`job_hold.go`, the legacy `admission_*.go` chain, `internal/planner`,
`candidate_set.go`, `host_backfill.go`, `placement_plan.go`,
`placement_notice.go`, `preparation_preemption.go`, `maintenance_resume.go`,
and the queue, CLI and scenario `efficiency.go` files. There is no dedicated
hold or admission SQL table at this ref. `holdKinds` is a Go catalog and
`Snapshot.Holds` is a wire projection. `host_idle_intervals`,
`memory_evidence` (including its live custody projection rows), and
`gpu_sharing_evidence` are live. `efficiency_utilization.go` is also live
through `IdleReport.Lines`, `slotReport` and `targetActivity`.
Preserve the three measures required by [MY-52](DECISIONS.md#my-52).

## Sequence and ownership

| Slice | Old lines | Writer | Starts after | Paired parity fixtures |
| --- | ---: | --- | --- | --- |
| A. Remove unused memory calibration | 201 | GPT | Pin the comparison ref. Independent of B–D | `TestScenario/{Admission,Memory,RankPaths}` and `TestItem4EvidenceUpgrade` below |
| B. Use one status reason and remove diagnostic copies | 1,298 | Opus after Sunday | [#2733](https://github.com/1kuna/mycelium/pull/2733), the [#2722](https://github.com/1kuna/mycelium/issues/2722)–[#2727](https://github.com/1kuna/mycelium/issues/2727) loop, and [#2674](https://github.com/1kuna/mycelium/pull/2674) land. Status owner hands off overlapping files | `TestScenario/{Submit,Wait,Waits,Placement,Production,Custody}`, `TestStatusReadPlanningEquivalence` and `TestItem4StatusReasons` below |
| C. Use planner facts for remaining target fit callers | 151 | Opus after Sunday | Same post-blocker ref. B must settle its read contract and any shared planner query before C can change callers | `TestProfileTargetSampledMemoryCapacityAgreesWithResolve`, `TestScenario/{RunAnywhere,Placement,Admission,Idle,RankPaths,Production}` and `TestItem4TargetFit` below |
| D. Remove the old forecast's hypothetical release helpers | 48 | GPT | B removes both `deadlineGuidance` calls. Can run alongside C | `TestScenario/{Production,Admission,SaveAndMove,Waits}` and the post-B production release case in `TestItem4StatusReasons` |
| **Total** | **1,698** | | | **201 + 1,298 + 151 + 48** |

The span ledger assigns one owner per production file. A and D are small
because their replacements are deletion-only and their live neighbors have
independent callers. C is small because most of the fit API still serves
production and launch callers. Keep the shadow monitor and status removal
together in B: both call chains cross `queue.go` and `types.go`. B owns
`schedule.go` and `host_memory.go` for its two single-use fit wrappers. C
changes the callers in its rows and keeps the other `schedule.go` helpers.
B owns any planner or adapter helper edit required by C. If the C design
requires a change there, settle it and assign it to B before either PR
starts. B owns related status docs, current generated schema, gate selector
entries and affected status fixtures. A, C and D own their named fixture
changes outside those files. The shared replay driver can be kept in scratch
and run unchanged against both trees.

A can proceed while the blocker work is open. Before B or C starts, diff
the two landed PRs against the pinned ref, rerun the reference search, and
publish the updated spans and counts for changed files. Baseline the six
blocker reproductions and differential seeds 13092 and 13278 against the
resulting main. Keep that base fixed during each comparison. The active
status, inputs, placement steering and job-control cuts can change the
same projection or lowering. Take ownership of overlapping files from those
workers before editing and recapture the paired baseline if they land first.

## Common parity proof

Use the HTTP queue backend from `internal/myce/scenario_backend_test.go`
(`myce.Open`, `API.Handler`, `Tick`, and the injected scenario clock) in
each checkout. Feed both identical fixture scripts, starting with independent
local copies of the same input DB, or empty DBs and the same setup requests.
Use committed fixture records and fake time throughout. Normalize generated
job IDs by submission key and temporary roots by fixture identity. Keep
request order, time, all measurements, assignments and fences identical.
Capture each accepted submit and check-in response before sending its next
report. Compare the ordered offers and stops including job, attempt, machine,
session, devices, RAM/card charge, preparation, stop cause and release
acknowledgment. Compare queued and paused reasons after the same commit and
at the same clock reading, including kind, diagnostic code, owner, scope,
next action, detail and expiry. Compare failures and quiet steps too.

`internal/scenario.Replay` accepts a backend under test and an `Observe`
callback. Use it for the shared job/worker sequence, with no
`ReplayOptions.Reference` that suppresses submissions refused by one side.
Capture exact directives in the observer because the existing trace sorts
events. Add explicit reads for compact, detail, wait and history. The
existing `internal/placement.TestDifferential` compares the planner with
an adapter and supplies reproducible scripts. Running it on its own cannot
prove equality between two post-swap queue builds. The relevant replay flags
are `-differential.replay=seed:13092` and
`-differential.replay=seed:13278`.

Compare against the post-swap main for A and B. Compare C and D against
main with their merged prerequisites. If a prerequisite remains a stacked
PR, keep a second trace of unmodified main and account for only the explicit
B presentation changes below. [MY-71](DECISIONS.md#my-71) accepted
differences in the original planner swap. These slices must preserve offers,
stops and exact planner reasons under the wave's paired check. A difference
needs its cause resolved before handoff. Use disposable laptop fixtures,
`myce dev` when a worker is necessary, and quick, targeted and full checks
through the shared gate. For changes to wire or saved state, exercise the
previous release and a local upgrade and rollback in both directions. Keep
the previous release's actual negotiated offer shape through its supported
window.

## A. Remove unused memory calibration

- `memoryEvidence.estimate`, `confidence` and `memoryPoolEstimate.applyMinimum`
  have no callers. Their ratio table, foreign-platform index, quantile and
  feedback chain go with them. `observe` still writes the exact, family and
  first records. Map the old multi-assignment to `familyKey` and
  `platformKey`. Keep the 20-peak and 200-first-value windows and
  `memoryMedian`, which is used by current throughput and card evidence.
- `recordLegacyPoolEvidence` drops its call to `observeFeedback`. Keep its
  attempt and input attribution, limited-run floor, bystander-stop filter
  and call to `observe`. `learnedRuns` still consumes the resulting peaks.
  `stage`, `restage`, and `newMemoryEvidence` keep exact/family/first,
  shared-card evidence, pending writes, and live owner holds.
- `prepareWrite` always uses the surviving typed row key for regular rows.
  `readMemoryEvidenceRow` recognizes and skips old `ratio` and `feedback`
  rows and directly decodes `family`. Keep its rejection of unrecognized
  kinds. Preserve old rows on disk so an adjacent reader can open them.
  Keep live `projection` rows and their existing write/rollback handling.
- `TestItem4EvidenceUpgrade` seeds a local DB with ratio, feedback, exact,
  family, first, live custody and GPU sharing rows. Check starts, stops and
  measured wait reasons before and after reopening. Complete an exact run,
  raise a floor with a limited run, restart, and check the next learned
  offer and stored values on both builds. Exercise the prior reader
  opening the edited DB and ensure the seed's two legacy rows survive.
  There is no consumer change. [MY-60 and MY-63](DECISIONS.md#my-60)

## B. Use one status reason and remove diagnostic copies

The detailed queued-job reason is today's comparison point. In one pinned
read view, project `Plan.Starts` to starting soon with the exact rank,
`Plan.Waiting` to the selected reason, and adapter waits to the same typed
reason. Resolve can plan a hypothetical job with that same result reader.
Select explicit lifecycle holds (a pause, missing checkpoint or native
isolation refusal) from their authoritative facts and preserve their
actions. Keep structured findings, stop cause, start-window facts and
recovery data available independently of the primary wait reason.
`plannerHold` is the mapping boundary. Preserve the current eight public
kind spellings it already defines.

| Plan kind | Public `hold.kind` |
| --- | --- |
| `StartingSoon` | `waiting_for_worker` |
| `WaitingForRoom` | `waiting_for_room` |
| `Preparing` | `unprepared` |
| `WaitingUpstream` | `upstream` |
| `PausedByYou` | `paused` |
| `NeedsYou` | `needs_you` |
| `NeedsOwner` | `needs_owner` |
| `CannotRun` | `no_eligible_host` |

| Current call path | Replacement |
| --- | --- |
| `projectSnapshot` and `status_history.go` → `queueProjection`; `jobSnapshotCapture` → `waitHold`; `statusWaitingReason` → `jobHold` | Prepare one reason lookup keyed by job ID from the pinned facts. Keep `queueProjection` and the `jobHold` signature if needed by history, `fairness.waitHold` and Resolve, and remove the duplicate loops. Keep background history streaming and page/filter behavior. |
| `compactStatusJob` and `compactStartupReason`, then `projectCompactJob`; detail runs `projectJob` and `projectJobDiagnostics`; `JobReason`, `JobHold` and `observeJobReason` then pick text again | Use the same projected reason for compact CLI, default web, detail, status JSON, wait/run and history. Keep transport-specific formatting and field whitelists, including the existing redaction of an absolute environment key and all public-preview redaction. Keep actual startup budget data and actionable checkpoint/native isolation/explicit preparation findings. |
| `submitWithDeadlineGuidance` and `jobSnapshotCapture` → `deadlineGuidance`; CLI submit → `DeadlineGuidanceText` | No alternate estimate. Keep the accepted ID, accepted policy, checkpoint hints and real start-window/budget enforcement. For where a queued job waits, consumers use its normal status reason. |
| `projectSnapshot` and `captureStatusObservation` → `hostAdmissions` | Remove the count-by-old-basis diagnostics. Keep the live measured values in the job resource and host measurement fields and preserve MY-52 usage. |
| `projectJobDiagnostics` → `projectVariantEligibility`; `statusJobInputs` → `placementStatus` | The planner reason supplies present blockers. Keep `statusEligibility`, actual authored intent, placement decisions and custody, MY-19 parity, native qualification and the dedicated portability/Resolve actions. A missing intent stays absent. |
| `projectSnapshot` → `operatorHolds` / `sortHolds`; `CompactStatus.noticeLines` → `Hold.Line` | Remove the second fleet hold list. Preserve availability and operator actions from host state, reservation, exclusion, release and device records. Keep live `startupReleaseHold`, `maintenanceHold` and `scopedHold` callers, including their control semantics. Remove the three display-only catalog entries. |
| `maintainPass` / `processCheckinContext` → `captureMemoryAdmissions`; reservation pending and `planPlacement` → its two taps; `refreshHostMemory` → its diagnostic generation; `requeue` → `LastMemoryAdmission` reset | Remove the copied comparison and `Plan.RAMWaits` side channel. Leave the returned room reason, exact comparison facts and live `HostMemoryLedger` intact. Keep existing workers and retained DBs readable. |
| Check-in → `shadowObservation` / `shadowQueueMonitor.observe` | Remove the unserved comparison monitor. Keep `MemoryShadowSettings`, protocol negotiation, worker samples/forecasts, freshness and stop controls. They feed admission and stopping. |

**Consumer changes under [MY-69](DECISIONS.md#my-69) and item 4 step 5.**
The default view prints the same placement reason and next action as detail,
replacing stale queued-job text and the generic instruction to query detail.
Legacy job hold kinds used only for public presentation collapse to the
eight above. Keep specific action/evidence and an existing diagnostic code
where used. Keep terminal and execution causes independent of wait kinds.
Remove `deadline_guidance`, `variant_eligibility`, `variant_advice`,
`last_memory_admission`, aggregate `admissions`, fleet-wide `holds`, and
the unused Hold decorations `portability`, `target_limit` and
`runs_now_on`. The separate Resolve portability report stays. No alias or
tailored rejection is needed for a removed surface. Update
[the consumer skill](../skills/mycelium/SKILL.md),
[its waiting page](../skills/mycelium/references/waiting.md),
[status fields](status.md), and the [current job schema](schemas/job-v1.schema.json)
in this slice. Preserve the pinned previous-release input fixtures. Search
Go, Python, Swift and docs for the removed wire names and special-kind consumers
before deleting them.

**Opus after Sunday.** The compact capture drops the very inputs needed to
plan. The per-job capture may omit competing work, and a cached generation
can outlive freshness and expiry. Settle where the complete plan lives,
which committed generation and clock value authorize it, how time-only
changes invalidate it, and how to read it within existing projection
budgets. Prove those choices for live, cold and filtered reads before
cutting any of the old reason callers. A plan per row, a read-time full
history materialization or a new competing reason policy fails the slice.

**`TestItem4StatusReasons`.** Use the paired backend with two competing
jobs, a cold environment, unavailable memory data, a job paused with a
checkpoint action, a native-isolation refusal, a blocked dependency, and a
production start followed by an exact release. At each transition compare
read surfaces against the detailed baseline reason, applying only the
listed kind and field changes. Advance the fake clock across hold expiry
and machine staleness without writing; repeat compact, filtered, detail,
history and wait reads, and compare offers and stops. Seed a large retained
history and verify no unbounded copy, new projection refusal or private
detail on the public page. Run `TestQueueStatusReadsDoNotWriteRetainedHistory`,
`TestStatusPageRendersCompactStatus`, and
`TestStatusJSONMatchesMainForPreviousQueue`. Regenerate the current schema
through `TestWireSchemas`. In the disk-demand test, replace the removed
variant row assertion with the equivalent planner disk blocker and keep
the disk sweep assertion. In `measured_host_memory_test.go`, replace the
single `hostFits` assertion with `hostFitFailure(...) == ""` at the same
measured boundary.

## C. Replace remaining target fit calls

| Current caller | Required replacement input or output |
| --- | --- |
| `nativeQualificationRefusal`, `resolveQualification`, `evaluateTargetsMemory` | Use exact target results from permanent capacity, invariant route facts, and applicable live prep availability. Preserve first failure, all blockers and shortfall order for callers that use them. Preserve grouped-card qualification, real tool/isolation/extension/parity checks and cold preparation eligibility. Existing `qualificationPlacement` establishes the memory sizing calculation but does not supply the other checks. |
| `fleetStartAdmissionReason` | Use one named target's live result. Defer a never-assigned probe only for known temporary CPU/RAM shortage or fresh owner pressure. Keep structural, policy and missing-measurement failures on the ordinary failure path and keep current diagnostic codes and actionable values. |
| `validateProjectCapacity` | Use per-target permanent capacity and policy on the accepted allow/exclude list. Preserve hard minimums, candidate-specific frozen isolation intent and the unknown-input-cache case. Concurrent occupancy must not cause a permanent submit rejection. |
| `idleCompatibility` | Use the same per-target route facts for compatible, unqualified, incompatible and unknown. Keep paused/cold demand, stale sample treatment, group handling and slot-hour attribution. [MY-52](DECISIONS.md#my-52) |
| `pendingDiskDemand`, `sharedHostPreparationRecipe` | Use structural per-target eligibility. Keep disk-pressure demand visible when the disk check would block the start, and allow feasible preparation before the environment exists. [MY-58 and MY-70](DECISIONS.md#my-58) |

**Opus after Sunday.** Specify a small per-target result that distinguishes
permanent fit, observed room, prep eligibility, and unknown or temporarily
unavailable capacity. A missing entry in fleet-wide `Plan.Starts` conflates
them. Prove precedence against the pinned replay before replacing any
check. Keep the existing `fitsWithoutHostMemory`, `fitsResources`,
`fitsResourcesChecked`, `fitsTargetResourcesChecked`, `groupFits`,
`memorySizingTargetFits` and `memorySizingTargetShapeFits` definitions
for the live callers listed below. If no parity-preserving result can
supply the required facts, leave those callers with item 6. No intended
consumer behavior change. [MY-56, MY-60, MY-63 and MY-70](DECISIONS.md#my-56)

**`TestItem4TargetFit`.** Present the same jobs with occupied, free and
unknown RAM/CPU and fresh and stale owner pressure. Include grouped cards,
native qualification, missing tool/isolation, unapproved production parity,
a cold environment and disk below the floor. Compare submits, probe
deferrals versus failures, Resolve readiness and its ordered reasons, disk
sweep/prep requests, idle evidence states, offers, stops and primary status
reason. Include a failed launch and exact release on a production start
window. A result that rejects a runnable job, masks demand for a sweep or
qualifies isolation without proof fails the slice.

## D. Remove the unused hypothetical release path

Once B lands, `memory_room.go`'s `afterReleases` has no callers.
Remove it with `hostRoomAfter` and `jobRelease`, and remove its only
private CPU helper `cpuAfterReleases`. The deleted call predicted a future
release for the retired deadline forecast. Offer and stop logic continues
to use measured room and confirmed custody. Keep `expectedRAM` and
`unsampledRAMCommitment` in `measured_ram.go`; live measured-room
calculation still calls them. Compare on the post-B main. There is no
additional consumer change. [MY-69](DECISIONS.md#my-69)

## Deferred dependencies

| Keep through | Live code, base file lines | Current caller and reason to keep |
| --- | --- | --- |
| Item 6 | `placement_adapter.go` (1,381), `planner_snapshot.go`, live `planner_status.go` | Queue scheduling and deadlines call `planPlacement`. The adapter supplies current catalog/qualification, owner policy, reservations, release credit and exact fences. Item 6 must own committed facts and hand one plan to the writer. Keep #2722–#2727's preparation, release and wake behavior. |
| Item 6 | `start_deadline.go` (411), `production_admission.go` (253), `production_hold.go` (349), `production_drain.go` | `maintainStartDeadlines` can fail, defer or withdraw a real start. `startEligibleHosts` supplies production gap/drain checks. `productionAdmissionHold` is called by `viewBar`, `authorizeLaunchWithCustody` and `demandPolicyHold`; it uses measured setup, gap and backoff. Move these preconditions to authoritative facts and prove the release and deadline decisions first. [MY-56](DECISIONS.md#my-56) |
| Item 6 | `schedule.go` (77 before B), target and admission helpers | After C, `fitsWithoutHostMemory` still gates `startPlacementRejection`, and `fitsResources` still guards production setup. `fitsResourcesChecked` calls `fitsTargetResourcesChecked`, which still calls `groupFits`. `memorySizingTargetShapeFits` supplies `viewBar` and `environmentDeadEnd`. `memorySizingTargetFits` still guards `requeueLegacyMemoryPressure`. `expired` is a generic clock predicate. |
| Item 6 | `queue.go`, `read_snapshot.go`, check-in, persistence and `job_ledger.go` (447) | Keep store ownership, fenced release records, attempt ledgers, checkpoint/retry and cached read generations. The job ledger still proves prelaunch refusal and exact release. Remove duplicated derived state only when item 6 can read the equivalent facts. The queue's off-limits and leave facts remain authoritative. With lending on, owner activity alone must never freeze/move an owner's compute under [MY-72](DECISIONS.md#my-72). |
| Item 6 | `idle_history.go`, `idle_slots.go`, `idle_slot_report.go`, `efficiency_utilization.go` (121) | Slot history and the `myce idle` renderer still consume these types. Keep persisted state vocabulary, unknown spans, accepted and unqualified evidence, and MY-52 measures. Item 6 can derive the same evidence from committed plans and measurements. |
| Item 6 and 7b | `memory_pools.go` (705), `memory_expected.go` (486), surviving `memory_room.go` (195) and `host_memory.go` (386), `measured_ram.go` (148), `measured_card.go` | Planner lowering consumes `learnedRuns` including XPU `expectedXPUCard`, input coverage, raised floors and completed-production peaks. Worker local admission consumes `localPooledAdmission` and `HostRAMGate`; start rejection checks `poolCustodyAllows`; launch capacity reads `measuredRAMOffer`. Keep exact attempt obligations, fresh samples, host/device reserve and unknown/limited telemetry until both ends use the replacement protocol. |
| Item 7b with item 5 | `memory_shadow_worker.go` (363), worker-facing `memory_shadow.go`, `memory_ceiling.go` (792), `rss_guard.go` (307), memory stop/pressure and launch code | Worker reports and negotiated settings drive live ledger credit, stop forecasts and local refusal. Replace them with one sampler per platform and verified containment. Measured free less one reserve with the learned peak, host and card attribution and stop-before-reserve behavior all need proof. Removing declared sizes, budget flags and `job resize` belongs to the item 5 compatibility transition under [#2468](https://github.com/1kuna/mycelium/issues/2468). [MY-59, MY-60, MY-63 and MY-69](DECISIONS.md#my-59) |

## Inventory at the pinned ref

The [pinned audit appendix](https://github.com/1kuna/mycelium/blob/bf5ae4960/docs/cut-plan-item4.md#inventory-at-the-pinned-ref) records measured spans and typed references. Resolve the named declarations against current main before cutting and check platform-tagged callers and wire fields separately.
