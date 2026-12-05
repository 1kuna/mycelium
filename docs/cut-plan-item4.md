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

File rows give the full line count, exact base spans and the sum charged to the
slice. A partial span marks old lines to retire in a replacement. The
replacement may keep a function signature and unaffected facts.
Type-checked references came from `golang.org/x/tools/go/packages` with
`LoadSyntax`, `Tests: true`, `./...` on macOS, using
`TypesInfo.Defs` and `TypesInfo.Uses` joined by declaration position.
Reference paths without a directory are relative to `internal/myce`.
For partial structs and selectors, search the field name as well as the
function. Review build-tagged matches and distinguish homonyms by receiver.
For example:

```sh
base=010a7c51a0cd11111b44a1a3055d0f296f427d3d
git show "$base:internal/myce/deadline_guidance.go" | nl -ba
git grep -n -w -e deadlineGuidance -e DeadlineGuidanceText -e afterReleases "$base" -- '*.go'
git grep -n -w -e RAMWaits -e ramWait -e LastMemoryAdmission -e memoryLedgerGeneration "$base" -- '*.go'
git ls-tree -r --name-only "$base" | rg '/(job_hold|admission_[^/]*|efficiency)\.go$'
git grep -niE 'CREATE TABLE( IF NOT EXISTS)? [^ (]*(hold|admission)' "$base" -- '*.go' '*.sql'
```

### Slice A production lines

| File | File lines | Remove or replace these base lines | Lines | Purpose |
| --- | ---: | --- | ---: | --- |
| `internal/myce/memory_estimator.go` | 325 | 5, 11, 64-70, 76-77, 79, 88-89, 95-125, 132-133, 148-178, 196-206, 220, 222-229, 233-238, 247-315, 321 | 174 | ratio histories, foreign transfer and Rule Q |
| `internal/myce/memory_evidence.go` | 380 | 114, 139-142, 348-357, 366-374 | 24 | ratio/feedback row payloads and foreign index |
| `internal/myce/memory_pools.go` | 705 | 406-408 | 3 | feedback write |
| **Slice A** | | | **201** | |

### Slice B production lines

| File | File lines | Remove or replace these base lines | Lines | Purpose |
| --- | ---: | --- | ---: | --- |
| `internal/myce/deadline_guidance.go` | 94 | all | 94 | independent deadline advisory |
| `internal/myce/memory_shadow_queue.go` | 373 | all | 373 | queue-only shadow monitor |
| `internal/myce/memory_shadow.go` | 239 | 98-120 | 23 | shadow shortage and residual-growth adjustment |
| `internal/myce/memory_admission.go` | 243 | 4-5, 7-8, 12-39, 112-239 | 160 | retained comparison writer, types and imports |
| `internal/myce/queue_checkin.go` | 570 | 127, 209-211, 384-386, 522-524 | 10 | diagnostic capture and monitor calls |
| `internal/myce/placement_adapter.go` | 1381 | 1087-1091 | 5 | retainable comparison loop |
| `internal/placement/place.go` | 1058 | 221-229, 407, 635-637 | 13 | diagnostic-only RAM comparison side channel |
| `internal/placement/plan.go` | 175 | 16 | 1 | diagnostic-only RAMWaits field |
| `internal/myce/reservation.go` | 416 | 323 | 1 | diagnostic tap |
| `internal/myce/queue.go` | 2994 | 179-180, 227-229, 301, 1325, 1421, 2238, 2289-2294, 2311-2315, 2318-2319, 2321-2326, 2333-2345, 2353-2357 | 46 | observer fields, hold table and separate projection |
| `internal/myce/types.go` | 1058 | 530-531, 576, 612, 1024, 1027-1028 | 7 | wire fields for eliminated projections |
| `internal/myce/hold_portability.go` | 36 | all | 36 | legacy portability wording |
| `internal/myce/hold.go` | 239 | 4-5, 25-29, 33-39, 41, 50-55, 124-126, 162-214 | 77 | operator display and dead hold decorations |
| `internal/myce/variant_status.go` | 214 | 5, 7, 120-214 | 97 | variant display. Keep parity and qualification |
| `internal/myce/resource_basis.go` | 145 | 6-7, 24-35, 111-145 | 49 | admissions aggregate. Keep per-job measured resource facts |
| `internal/myce/placement_status.go` | 224 | 220-224 | 5 | synthetic unknown placement intent |
| `internal/myce/privacy.go` | 309 | 270 | 1 | synthetic placement intent call |
| `internal/myce/planner_status.go` | 189 | 14-28, 41-60 | 35 | two job wait lookups. Keep one placement result and plannerHold |
| `internal/myce/status_compact.go` | 601 | 215-218, 238-249, 455, 527-530, 575 | 22 | compact reason overrides and diagnostic copies |
| `internal/myce/status_compact_view.go` | 409 | 29, 146, 187-188, 286-288 | 7 | duplicate blocker selection and fleet holds table |
| `internal/myce/status_read.go` | 968 | 479-482, 822-829 | 12 | advice, aggregate and independent wait lookup |
| `internal/myce/status_view.go` | 515 | 178-208, 210-223, 225-341, 350-366, 402-412, 428-442 | 205 | duplicate reason selectors and formatters |
| `internal/myce/submission_advice.go` | 170 | 19-22 | 4 | deadline forecast in submit receipt |
| `internal/cli/submit.go` | 52 | 43-45 | 3 | advice stderr. Keep ID and checkpoint advisories |
| `internal/myce/schedule.go` | 77 | 5-12 | 8 | deadline-only fit with releases |
| `internal/myce/host_memory.go` | 386 | 33-35, 63 | 4 | deadline-only boolean wrapper and diagnostic generation counter |
| **Slice B** | | | **1298** | |

### Slice C production lines

| File | File lines | Remove or replace these base lines | Lines | Purpose |
| --- | ---: | --- | ---: | --- |
| `internal/myce/profile_target.go` | 482 | 225-227, 236-242, 260-265, 392-408 | 33 | parallel per-target qualification tests and shortfall |
| `internal/myce/fleet_start.go` | 302 | 271, 280-300 | 22 | parallel live fit and extrapolated shortfall |
| `internal/myce/fairness.go` | 344 | 300-339 | 40 | separate permanent allowed-machine fit |
| `internal/myce/idle_history.go` | 399 | 254-307 | 54 | separate slot eligibility walk |
| `internal/myce/cache_references.go` | 308 | 196 | 1 | parallel shape predicate in disk demand |
| `internal/myce/shared_host.go` | 260 | 120 | 1 | parallel shape predicate in preparation gate |
| **Slice C** | | | **151** | |

### Slice D production lines

| File | File lines | Remove or replace these base lines | Lines | Purpose |
| --- | ---: | --- | ---: | --- |
| `internal/myce/memory_room.go` | 195 | 158-195 | 38 | deadline-only hypothetical release room |
| `internal/myce/host_cpu.go` | 255 | 203-212 | 10 | deadline-only CPU release projection |
| **Slice D** | | | **48** | |

### Field references at the cut boundaries

| Field or catalog entry | Base references and disposition |
| --- | --- |
| `memoryEvidence.ratios`, `foreign`, `feedback` | Initialization, staging and calibration in `memory_estimator.go`. Decode and ratio-key encoding in `memory_evidence.go`. Keep the old row kind recognition at read. |
| `LastMemoryAdmission`, `memoryLedgerGeneration`, `memoryAdmissionCapture` | `queue.go:179-180,1325`, `host_memory.go:63`, `memory_admission.go:124-130,154,166,184,206,219,236`, `placement_adapter.go:1087`, `types.go:612`. Remove capture fields and writes. The legacy comparison tests in `memory_admission_test.go` and `scarce_host_yield_test.go` must assert the surviving wait/stop behavior. |
| `RAMWaits`, `ramWait` | `internal/placement/plan.go:16`, `internal/placement/place.go:221-229,407,636`, `placement_adapter.go:1088`. Remove the diagnostic map and keep `p.room` and its returned reason and device. |
| `statusAdmissions`, `Snapshot.Admissions` | `queue.go:229,2311-2315`, `status_compact.go:529-530,575`, `status_read.go:481-482`, `types.go:1024`. Remove the aggregate and its copies. |
| `Snapshot.Holds`, `CompactStatus.Holds` | `queue.go:2238,2289-2294,2318-2319`, `status_compact_view.go:29,146,286-288`, `types.go:1028`. Remove projections. `Fence.Holds` and real host/device controls stay. |
| `Portability`, `TargetLimit`, `RunsNowOn` on `Hold` | `hold.go:25-29,50-55`, `status_view.go:237-238`. Remove these legacy decorations. Resolve's separate `Portability` is still used. |
| `reservation_active`, `component_exclusion`, `device_maintenance` in `holdKinds` | Declared at `hold.go:124-126` and read by the operator hold-row builder at `hold.go:169,180,187`. Use the underlying control status fields where an action is still shown. |

### Go declaration references

Every fully removed Go function and top-level declaration, plus surviving functions that contain a replacement span (asterisk suffix). Production references include same-file callers. Test references list files. A dash records zero object references in the selected build.

| Declaration | Production references | Test files |
| --- | --- | --- |
| `internal/cli/submit.go:12 CLI.submit*` | `internal/cli/main.go:128` | `internal/cli/submit_test.go` |
| `cache_references.go:175 *Queue.pendingDiskDemand*` | `cache_references.go:167` | — |
| `deadline_guidance.go:12 DeadlineGuidance` | `deadline_guidance.go:25,36`, `types.go:576` | — |
| `deadline_guidance.go:24 *Queue.deadlineGuidance` | `status_read.go:829`, `submission_advice.go:21` | — |
| `deadline_guidance.go:81 DeadlineGuidanceText` | `internal/cli/submit.go:44` | — |
| `fairness.go:279 *Queue.validateProjectCapacity*` | `queue.go:1172` | — |
| `fleet_start.go:263 *Queue.fleetStartAdmissionReason*` | `fleet_start.go:107,174,184` | — |
| `hold.go:35 HoldTargetLimit` | `hold.go:26` | — |
| `hold.go:41 *Hold.Text*` | `hold.go:64`, `status_view.go:268` | — |
| `hold.go:162 operatorHolds` | `queue.go:2318` | — |
| `hold.go:195 sortHolds` | `queue.go:2319` | — |
| `hold.go:204 Hold.Line` | `status_compact_view.go:287` | — |
| `hold_portability.go:9 PortabilityHint` | `hold.go:25`, `hold_portability.go:18,26,34` | — |
| `hold_portability.go:18 PortabilityHint.idlePlatform` | `hold_portability.go:35` | — |
| `hold_portability.go:26 PortabilityHint.room` | `hold_portability.go:35` | — |
| `hold_portability.go:34 PortabilityHint.text` | `hold.go:54` | — |
| `host_cpu.go:203 *Queue.cpuAfterReleases` | `memory_room.go:191` | — |
| `host_memory.go:33 hostFits` | `schedule.go:7` | `measured_host_memory_test.go` |
| `host_memory.go:54 *Queue.refreshHostMemory*` | `fleet_start.go:271`, `host_launch.go:176`, `host_maintenance.go:223`, `queue.go:1532,2626,2990`, `queue_checkin.go:370`, `queue_records.go:446` | `measured_host_memory_test.go`, `queue_records_test.go`, `shared_host_test.go`, `status_read_test.go` |
| `idle_history.go:254 *Queue.idleCompatibility` | `idle_history.go:232` | — |
| `memory_admission.go:14 MemoryAdmissionSnapshot` | `memory_admission.go:113,181,185`, `types.go:612` | `memory_admission_test.go` |
| `memory_admission.go:30 MemoryAdmissionReservation` | `memory_admission.go:27,120,134,135,156,191,205` | — |
| `memory_admission.go:112 memoryAdmissionDecision` | `memory_admission.go:118,127,206` | `memory_admission_test.go` |
| `memory_admission.go:117 memoryAdmissionCapture` | `memory_admission.go:127`, `queue.go:180` | `memory_admission_test.go` |
| `memory_admission.go:123 *Queue.captureMemoryAdmissions` | `queue.go:1421`, `queue_checkin.go:386` | — |
| `memory_admission.go:134 memoryAdmissionReservation` | `memory_admission.go:158,196,199` | — |
| `memory_admission.go:153 *Queue.observeReservationPending` | `reservation.go:323` | — |
| `memory_admission.go:165 *Queue.observeMemoryAdmission` | `placement_adapter.go:1089` | — |
| `memory_admission.go:209 *Queue.retainMemoryAdmissions` | `memory_admission.go:129` | `memory_admission_test.go` |
| `memory_estimator.go:11 initialMemoryConfidence` | `memory_estimator.go:101,107,108` | — |
| `memory_estimator.go:64 memoryRatioKey` | `memory_estimator.go:76,132,200,268,286`, `memory_evidence.go:114,352` | — |
| `memory_estimator.go:85 *memoryEvidence.stage*` | `memory_estimator.go:320`, `memory_evidence.go:193,218`, `memory_pools.go:422` | — |
| `memory_estimator.go:95 *memoryEvidence.confidence` | — | — |
| `memory_estimator.go:111 *memoryEvidence.observeFeedback` | `memory_pools.go:407` | — |
| `memory_estimator.go:127 newMemoryEvidence*` | `memory_evidence.go:193,321` | `memory_expected_test.go` |
| `memory_estimator.go:148 memoryEvidenceKey.workKey` | `memory_estimator.go:220,281`, `memory_evidence.go:369` | — |
| `memory_estimator.go:153 memoryRatioBucket` | `memory_estimator.go:200,268,286` | — |
| `memory_estimator.go:168 memoryQuantile` | `memory_estimator.go:268,287,297` | — |
| `memory_estimator.go:196 *memoryEvidence.observeRatio` | `memory_estimator.go:222,223,227` | — |
| `memory_estimator.go:208 *memoryEvidence.observe*` | `memory_evidence.go:195`, `memory_pools.go:413` | — |
| `memory_estimator.go:247 *memoryEvidence.estimate` | — | — |
| `memory_estimator.go:251 *memoryEvidence.estimateWithFloor` | `memory_estimator.go:248` | — |
| `memory_estimator.go:310 *memoryPoolEstimate.applyMinimum` | — | — |
| `memory_estimator.go:317 *memoryEvidence.restage*` | `queue_writer.go:151` | — |
| `memory_evidence.go:123 *memoryEvidence.prepareWrite*` | `memory_evidence.go:198,256`, `usage.go:189` | — |
| `memory_evidence.go:340 *memoryEvidence.readMemoryEvidenceRow*` | `memory_evidence.go:333` | — |
| `memory_pools.go:371 *Queue.recordLegacyPoolEvidence*` | `memory_expected.go:341,395,420` | — |
| `memory_room.go:158 *Queue.hostRoomAfter` | `memory_room.go:192` | — |
| `memory_room.go:169 *Queue.jobRelease` | `memory_room.go:163` | — |
| `memory_room.go:189 *Queue.afterReleases` | `deadline_guidance.go:64` | — |
| `memory_shadow.go:98 MemoryShadowPool.shortage` | `memory_shadow_queue.go:275` | — |
| `memory_shadow.go:111 MemoryShadowPool.unattributedCardForecastLoss` | `memory_shadow.go:104` | — |
| `memory_shadow_queue.go:9 shadowWeek` | `memory_shadow_queue.go:190,317,329` | — |
| `memory_shadow_queue.go:11 MemoryShadowWeek` | `memory_shadow_queue.go:161,166,170,180,323,329,349` | — |
| `memory_shadow_queue.go:27 memoryShadowHost` | — | — |
| `memory_shadow_queue.go:32 shadowCandidate` | `memory_shadow_queue.go:43,57,62,69,71,90` | — |
| `memory_shadow_queue.go:38 shadowObservation` | `memory_shadow_queue.go:47,48,69,176,220`, `queue_checkin.go:127` | — |
| `memory_shadow_queue.go:47 *Queue.shadowObservation` | `queue_checkin.go:210` | — |
| `memory_shadow_queue.go:69 shadowObservation.victim` | `memory_shadow_queue.go:278` | — |
| `memory_shadow_queue.go:90 shadowCandidate.before` | `memory_shadow_queue.go:79` | — |
| `memory_shadow_queue.go:103 shadowOwnersHold` | `memory_shadow_queue.go:109,126,140` | — |
| `memory_shadow_queue.go:109 *shadowOwnersHold.observe` | `memory_shadow_queue.go:257` | — |
| `memory_shadow_queue.go:126 *shadowOwnersHold.raise` | `memory_shadow_queue.go:308` | — |
| `memory_shadow_queue.go:137 shadowPoolHistory` | `memory_shadow_queue.go:159,182,213,220` | — |
| `memory_shadow_queue.go:149 shadowRaise` | `memory_shadow_queue.go:144,213,292` | — |
| `memory_shadow_queue.go:153 shadowPoolKey` | `memory_shadow_queue.go:159,182,210` | — |
| `memory_shadow_queue.go:157 shadowQueueMonitor` | `memory_shadow_queue.go:166,176,220,323`, `queue.go:301` | — |
| `memory_shadow_queue.go:166 *shadowQueueMonitor.hour` | `memory_shadow_queue.go:233,282` | — |
| `memory_shadow_queue.go:176 *shadowQueueMonitor.observe` | `queue_checkin.go:523` | — |
| `memory_shadow_queue.go:220 *shadowQueueMonitor.observePool` | `memory_shadow_queue.go:216` | — |
| `memory_shadow_queue.go:323 *shadowQueueMonitor.week` | — | — |
| `memory_shadow_queue.go:349 *Queue.observeCurrentMemoryStops` | — | — |
| `placement_adapter.go:1074 *Queue.planPlacement*` | `planner_snapshot.go:14`, `queue.go:1540`, `start_deadline.go:159` | — |
| `placement_status.go:220 placementStatus` | `privacy.go:270` | — |
| `planner_status.go:14 *Queue.queueProjection` | `queue.go:2325`, `status_history.go:33` | — |
| `planner_status.go:41 *Queue.jobHold` | `fairness.go:221`, `resolve.go:203`, `status_view.go:283` | `disk_demand_floor_test.go` |
| `privacy.go:260 statusJobInputs*` | `privacy.go:182`, `queue_cold_records.go:76`, `read_snapshot.go:257`, `status_read.go:420,450,461` | — |
| `profile_target.go:217 *Queue.nativeQualificationRefusal*` | `placement_support.go:123` | — |
| `profile_target.go:251 *Queue.resolveQualification*` | `native_isolation_retry.go:75`, `resolve.go:415` | — |
| `profile_target.go:350 *Queue.evaluateTargetsMemory*` | `profile_target.go:312,347` | — |
| `queue.go:1231 *Queue.requeue*` | `attempt_move.go:297,337`, `entry_coverage.go:183`, `launch_capacity.go:119`, `memory_expected.go:478`, `memory_pools.go:457,465`, `queue.go:1228,2004,2010,2017,2033,2047,2049,2073,2111,2113,2115`, `start_refusal.go:59` | `checkpoint_files_test.go`, `checkpoint_local_test.go`, `checkpoint_restart_test.go`, `job_pause_test.go`, `memory_admission_test.go` |
| `queue.go:1404 *Queue.maintainPass*` | `queue.go:1377,1392`, `queue_checkin.go:387` | — |
| `queue.go:2233 *Queue.projectSnapshot*` | `queue.go:2225`, `status_history.go:84`, `status_read.go:889,920` | `status_read_test.go` |
| `queue_checkin.go:54 *Queue.processCheckinContext*` | `queue_checkin.go:46` | — |
| `reservation.go:288 *Queue.reservationPending*` | `reservation.go:195,367,395` | — |
| `resource_basis.go:26 HostAdmissions` | `queue.go:229`, `resource_basis.go:111,112,124,139,143`, `status_compact.go:529`, `types.go:1024` | — |
| `resource_basis.go:111 *Queue.hostAdmissions` | `queue.go:2314`, `status_read.go:481` | — |
| `schedule.go:5 *Queue.fits` | `deadline_guidance.go:55,65` | — |
| `shared_host.go:117 *Queue.sharedHostPreparationRecipe*` | `host_launch.go:283` | — |
| `status_compact.go:211 compactStatusJob*` | `queue.go:2335`, `status_compact.go:454,566` | — |
| `status_compact.go:238 *Queue.compactStartupReason` | `queue.go:2336`, `status_compact.go:455` | — |
| `status_compact.go:409 *Queue.compactStatusView*` | `status_compact.go:394,406` | — |
| `status_compact.go:541 trimStatusSections*` | `status_read.go:930` | — |
| `status_compact_view.go:109 newCompactStatus*` | `http.go:174,220`, `status_read.go:267` | — |
| `status_compact_view.go:242 CompactStatus.noticeLines*` | `status_compact_view.go:213`, `status_page.go:126` | — |
| `status_read.go:362 *Queue.captureStatusObservation*` | `read_snapshot.go:960,966`, `status_read.go:359` | `control_clock_test.go` |
| `status_read.go:812 *Queue.jobSnapshotCapture*` | `status_read.go:751` | — |
| `status_view.go:178 JobReason` | `client_helpers.go:193,303`, `internal/cli/run_wait.go:59,97` | — |
| `status_view.go:210 JobHold` | `status_view.go:235` | `cmd/myce/status_test.go` |
| `status_view.go:227 jobStatusReason` | `status_view.go:234,238,240,242,244,260,263` | — |
| `status_view.go:234 observeJobReason` | `status_compact_view.go:187`, `status_view.go:164,181` | — |
| `status_view.go:263 jobStatusReason.text` | `status_view.go:185` | — |
| `status_view.go:278 *Queue.statusWaitingReason` | `status_view.go:429` | — |
| `status_view.go:299 statusWaitingText` | `status_compact.go:217`, `status_view.go:296` | — |
| `status_view.go:324 statusWaitWords` | `status_view.go:317` | — |
| `status_view.go:336 statusWorkType` | `status_view.go:308,311` | — |
| `status_view.go:343 *Queue.projectJob*` | `queue.go:2344`, `status_view.go:417` | — |
| `status_view.go:402 *Queue.projectCompactJob` | `queue.go:2342` | — |
| `status_view.go:425 *Queue.projectJobDiagnostics*` | `queue.go:2355`, `status_view.go:421` | — |
| `submission_advice.go:9 *Queue.submitWithDeadlineGuidance*` | `http.go:353` | — |
| `variant_status.go:122 VariantEligibility` | `types.go:530`, `variant_status.go:135,169,211` | `disk_demand_floor_test.go` |
| `variant_status.go:135 VariantEligibility.Summary` | — | — |
| `variant_status.go:143 *Queue.variantFreshness` | `variant_status.go:169` | — |
| `variant_status.go:154 *Queue.projectVariantEligibility` | `status_view.go:440` | — |
| `internal/placement/place.go:209 *pass.place*` | `internal/placement/place.go:133` | — |
| `internal/placement/place.go:552 *pass.view*` | `internal/placement/place.go:535` | — |
