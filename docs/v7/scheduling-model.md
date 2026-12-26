# v7 scheduling and placement

> [Admission](#admission) and the placement half of
> [Waiting and release](#waiting-and-release) describe `v7/plan`, the planner kept
> as the way back. The live planner is `v7/pour`, described in
> [the spec](spec.md#24-placement-never-stuck-one-estimate-one-objective).
> [Stopping holders](#stopping-holders) covers the queue and worker under both.

The queue evaluates a consistent snapshot with an injected clock. It decides
rank, memory, placement, release and idle accounting in one pass. Workers
recheck custody and current memory before launching a grant. [v7 spec](spec.md#24-placement-never-stuck-one-estimate-one-objective)

## Admission

1. Take production first, then interactive, then the remaining policy tiers.
   Within each class band, keep the configured tier order, project weight,
   recent use, pipeline stage, front, deadline and queue age. Production
   can take room from interactive work. [MY-56 and MY-70](../DECISIONS.md#my-56)
2. Charge each attempt's expected peak to every pool it uses. Host and device
   demand add on unified RAM. Discrete cards have individual ledgers, and a
   guest lane can add a RAM pool backed by host RAM. An exclusive request or
   a lane that requires exclusive device access holds its devices whole.
   Stamp the chosen device set and charge into the grant. [Memory model](memory-model.md)
3. Estimate each pool from an exact-recipe raise after demonstrated memory
   failure, then clean exact history, clean sibling history, declared
   first-run size, the RAM family median or live reach. For an unknown
   discrete GPU peak, compute reach separately for each candidate from its
   measured free memory and the footprints of attempts that would release.
   This fits a cold job to a card's usable bytes without an exclusive grant.
   Siblings share
   the base execution recipe, including the command, environment, model
   snapshots, sidecars and isolation. Piece arguments and frozen inputs
   belong in the exact key. The queue reconstructs sibling keys from
   retained submissions when it opens. [Learning](memory-model.md#learning)
4. On each host, use one compatible card when its capacity can hold the
   device demand. A busy card keeps that width. A command that opts in can
   split an oversized model evenly across the smallest fitting card set.
   The device width, per-card charge and host charge are known before the
   grant. [GPU placement ruling](../DECISIONS.md#gpu-placement-2026-12-09)
5. Among routes in rank order, minimize expected completion time using wait,
   setup and duration divided by success rate. A tie prefers an immediate
   start, fewer conflicts with jobs that have one opening, a less scarce
   machine, CPU work off GPU hosts, fewer cards, fewer missing input bytes,
   fewer missing cache keys, a prepared
   environment and a smaller host. Use an idle card before sharing one, unless
   that stops ready work from starting now. Pack occupied hosts by tightest
   fit before opening equivalent empty ones. [Placement objective](spec.md#24-placement-never-stuck-one-estimate-one-objective)

A job with nothing to fetch is due to start when it is granted, so its end is
known from the grant. If the worker's report is overdue, the end is unknown
again. Room that a release just returned is due at the machine's next memory
reading: a known wait to weigh, though no start uses it before then.

For inputs with known sizes, estimate staging from the distinct bytes
missing on each worker and its measured staging rate. Count an archive at
its transfer size and reserve disk for expansion separately. Include
checkpoint restore bytes. For incomplete manifests, use at least the known
missing bytes and estimate any remainder from history. A known transfer
without a measured rate has unknown setup time. Ephemeral attempts fetch
every distinct input into private staging.

Prepared environments can still take time to attach and start sidecars.
Learn grant-to-start time minus staging separately for prepared and cold
grants. Use accepted attempts on the same worker fingerprint first, then
other workers on the same platform. With no launch history, a prepared
route costs only staging and a cold route has unknown setup time.

When only one machine can fit a waiting job, portable work there can
yield if it fits on another eligible machine once room frees. Both checks
include the CPU cores the machine lends, host memory and whether the model
fits on a compatible card or a supported set of cards. A job that would
restart from scratch yields only when the waiter saves more time than the
restart loses: the run it discards, its setup, and its wait for room on
another machine. After exact release,
the displaced job leaves room for the job it yielded to, even if the
displaced job queued first. Both start when they fit together. The queue
recovers the waiter from the last stop order after a restart.
[Scarce-host yield](../design-proposal.md#scarce-host-yield)

## Waiting and release

For a GPU job that shares its environment cache, the worker builds missing
main and sidecar recipes by environment key before the job can get a grant.
The ranked plan picks a compatible worker. A worker builds as many recipes
side by side as it has free cores, uncommitted host RAM and disk room for,
at background priority, so running jobs keep their speed. Jobs that need the
same recipe share its build. If RAM or disk gets tight, the least
urgent build stops first, reports why and waits for more room. If RAM
is still short after that, all the others stop together. A job over
its RAM estimate is stopped only if builds have not given back enough
within five seconds. When a more urgent job lacks only disk that builds have
reserved, as many of them stop as it needs. An isolated build that fills its
volume gets a larger one and keeps what it installed. While the recipe builds, the job has no
attempt, device charge or fence and cannot ask a running job to yield. A
grant only opens cached recipes. If one has disappeared, the worker returns
the grant so placement can try again.

Job status names the worker and whether its environment is pending, building,
ready or failed. `myce health` counts those waiting jobs by worker. Input
staging, device qualification and attempt-private environments still run in
the attempt because they depend on that attempt's inputs, device or custody.
Ephemeral jobs with a verified public lock and read-only cache support on
the target worker follow the same preparation path.

A head fences the room it needs at its earliest estimated start only if the
current readings show a fit after the required releases. A route that
needs more usable memory waits for a capacity change. Backfill
leaves that room available, fits within the forecast using a declared
execution limit and known setup, or can release room through the move path.
A movable borrower is resumable or explicitly preemptible and must still be
eligible for planned stops. Once ordinary blockers clear, the head reclaims
the borrowers and waits for their exact release. Releasing capacity can
still admit disjoint work. Learned duration forecasts inform routing and the
head's estimated start. If an attempt still holds room at its predicted
finish, its finish time becomes unknown. A waiting job can then use a free
peer, or keep its place and recheck at the next report. A backfill job's
enforced wall limit supplies its own execution bound.

Interactive work uses production's release path against lower tiers.
Only production or higher-ranked work can preempt an interactive job. A
competing batch job waits or uses another route, and disjoint work can
share the same machine. The worker gives a preempted job its full stop
grace after SIGTERM. For a job that does not save, that grace is one
control window. [Interactive preemption ruling](../DECISIONS.md#interactive-preemption-2026-12-11)

Every wait names who can clear it. A registered fleet with no statically
compatible route returns an actionable submission error. Temporary
occupancy, lending, health and room produce a wait. If a confirmed RAM stop
or a kernel kill over its grant already showed a need at or above every
compatible machine's hardware ceiling, the job fails with
`memory_exceeds_fleet`. The idle ledger uses the same pool, core and device fit as placement, and retains the slots,
opportunities and misses consumed by `myce health`.

## Stopping holders

Use the same rules for ordinary attempts, interactive servers and resident
replicas. A stop can change the expected start of a waiter, the disposition
of the stopped work, and eventually the physical ledger. Each has its own
evidence.

1. **Forecast release until the first stop's deadline.** An exact holder
   with a known stop and a fresh custodian counts as incoming room while
   `now < release_by`. Set that deadline once from the stop's start, its
   shutdown grace and one measured check-in allowance for the release report.
   A queue order includes one further allowance to reach the worker.
   The initial forecast uses one control window and any measured save duration.
   Each new checkpoint progress observation renews the release forecast for a
   control window. A stop without a save gets one control window to exit,
   including cooperative drains with no save. Immediately authorized stops
   still execute at once.
   Once overdue or custody is uncertain, keep the entire charge out of the
   forecast. Report an overdue holder as still occupying room, with no new
   release time. This prevents rolling waits and can cost an extra move if
   a cooperative holder exits late.

   For ordinary placement (#3035), the queue stores the forecast deadline on
   the attempt. The deadline is the order time plus the committed grace
   and one check-in allowance measured at the order. For a worker-local
   stop, use the first observation time and the allowance measured then.
   A local RAM stop has zero grace. Later check-in gaps and restarts leave
   the deadline fixed.
2. **Replan around overdue holders and keep the room already won.** Start
   on exact room if it fits. Otherwise prefer a route that can open within
   the waiter's start deadline, if any, with stops already in progress. Route around
   a forecast that expires or would miss an absolute start deadline. Treat
   those holders as fully occupied on the alternate route. Use existing
   rank, portability and repeat-stop protection to choose the least-cost
   fitting set of eligible live holders. The initial plan can order the stops
   needed on one route. On the alternate route order one holder to yield at a
   time. Keep that exact attempt and deadline across route changes and restart.
   Exact release or expiry of that alternate's own window permits another
   yield only if it advances a fitting route. Repeated plans with the same
   inputs order no extra stops. While assembling room, fence the selected
   device set and required shared-pool room for that waiter in rank order,
   including free cards and each partial release. Switch or drop that claim
   atomically when the route changes, becomes infeasible, or the waiter
   starts or leaves the queue. Lower ranks can use surplus room. The cost
   is idle reserved cards and serial alternate moves during the wait. This
   prevents both duplicate displacement and lower ranks taking each freed card.

   For ordinary production placement (#3035), the queue sets a replacement's
   cutoff when it commits the stop, even if the original host is below its
   RAM reserve. The cutoff is the replacement's order time plus its committed
   stop grace and two check-in windows measured at the order. The second
   window gives a late cooperative drain time to report release and refresh
   capacity. Before the cutoff, another reclaim requires both exact release
   and a fresh RAM sample from that host, newer than any sample received by
   the time of release and without the released attempt's footprint.
   With a 3 s grace and a 3 s window, the forecast expires at 6 s and the
   cutoff is 9 s. A release at 8 s can start production on that card once
   room is visible. If either report is still missing at 9 s, the next
   planning pass can reclaim another holder when a fitting route still needs
   it. A drain that takes longer than the cutoff can still cost an extra
   stop. Idle routes remain eligible throughout, and reuse requires exact
   release and measured room.
3. **Settle from the observed exit and keep the stop as separate evidence.**
   A committed cancel closes publication and spends no retry. Otherwise an
   eligible success observed before the stop took effect can settle. A proven
   refusal, command failure, wall limit, memory cap, kernel OOM or launcher
   fault keeps its own cause, even after stop delivery. Only an exit
   attributable to the requested teardown, including expected sidecar exit,
   is planned. A pure pressure move requeues without charge. An uncapped
   kernel OOM during a verified RAM-pressure move can requeue without a charge
   only if memory evidence strictly raises the next reservation for that
   recipe and pool on a compatible route. Keep the fault and peak. If the
   peak exceeds the fleet, fail with `memory_exceeds_fleet`. If the reservation
   cannot increase, charge that retry to the existing finite budget. For
   other faults apply ordinary failure policy. Deterministic faults fail
   the affected work and retryable faults spend its budget once per attempt
   or task lease, including when repeated at the same reservation.
   This preserves real failures and ends fault loops at the cost of charging
   failures that happen during teardown.
4. **Keep the original stop through cancel, escalation and restart.** Record
   the first order durably and journal the worker's first effective stop,
   origin and absolute local escalation deadline before signalling. A cancel
   takes over disposition. A second stop can add evidence or trigger an
   existing hard safety action, such as immediate RAM protection. Neither
   changes the first stop's window. Reconcile the first worker record before
   escalation, even if cancel was the first report the queue received. Carry
   the original grace and elapsed time so worker clock skew cannot turn a
   local drain into a short cancel. When a local stop preceded the order,
   derive the queue forecast once from that original local window. A
   queue-origin forecast keeps its original deadline even if delivery is
   late. Repeated directives and adoption use the remaining grace. If an
   older report omits the time, reuse any stored deadline. Without one,
   give the unknown stop zero placement credit.
   A failed journal write blocks elective signalling. When immediate memory
   protection must proceed, retain any proven exit evidence and treat missing
   stop attribution as unknown. This avoids early kills and renewed waits
   at the cost of a durable record and more conservative legacy forecasts.
5. **Release only on exact evidence.** Withdraw an unsent grant under the
   existing rule. A sent grant stays charged until exact release under the
   [custody model](custody-model.md). A fenced or lost tree with uncertain
   custody gives no forecast. After a RAM stop require a fresh RAM sample
   taken after exit. XPU teardown uses SIGTERM only, including cancellation,
   launcher cleanup, cap enforcement and stale descendants. A confirmed
   kernel kill is fault evidence. Other trees can escalate when their first
   worker deadline elapses or an existing hard safety action requires it.
   Retry a failed SIGTERM on the checked tree through the control path with
   the same deadline. This protects devices and custody. A nonresponsive XPU
   can keep its own grant indefinitely.
6. **Count stage supply by ability to take a batch.** A draining replica
   takes no new leases and supplies no stage capacity. A busy replica holds
   its grant, its batch and the batch's downstream reservations. It covers
   zero additional ready tasks while it cannot pull. Starting and pull-ready
   replicas cover disjoint batches of eligible ready work within batch and
   downstream limits. Create and admit replicas for the uncovered work
   through ordinary placement. This keeps a free card useful at the cost of
   another model load when the current batch is still busy.

On main, worker-local stops can lack a durable start and `makeRoom` counts
stopping holders without a cutoff. It dates the fence from each pass and can
order multiple victims. Replace this with fixed stop forecasts and a claim
that survives partial release. Cancel currently replaces the order and the
worker and queue can derive different grace periods. Use the original worker
deadline for escalation. Store the raw exit cause alongside the stop instead
of deriving it from the order or taking the stop branch before reading the
exit. Distinguish cap enforcement from kernel OOM and from a RAM-pressure move.
Resident task accounting needs the batch coverage rule at both replica
creation and planner admission. [#3012](https://github.com/1kuna/mycelium/pull/3012)

The same path handles mailbox drain, RAM pressure, preemption, rank reclaim,
scarce-host yield, explicit yield, cancel, leave, owner
move, maintenance and stale-tree cleanup. A freeze alone gives no release
forecast. Sleep transfers work under custody, then any returning tree uses
the same cleanup path. Worker re-exec adopts trees. Upgrade drains use
maintenance. `StopSplit` and `StopUpgrade` have no directive producer. Wall
limits, the per-attempt memory cap, mailbox errors, sidecar startup or
readiness failures, and supervisor loss are fault paths even when they
trigger the same teardown. A refusal with no tree needs no signal.

### Stop scenarios

| Review case | Expected outcome |
| --- | --- |
| r1 · Shared batch scratch | Give each task its own scratch and temp paths. A scoped receipt attests only to the verified task paths. The process and shared state are still shared. |
| r1–r2 · Silent or replaced resident | Expire and reconcile each lease under custody. A replacement fences the old lease alone. Exact whole-tree cleanup can attest to deletion after replacement. |
| r1–r2 · Stuck batch or one draining card | Close pulls and request exit without waiting for a batch result. Exact release can meet `start_by`. A stuck only card stays charged and the absolute deadline still binds. |
| r1 · Hidden spare and unsupported placement | Spare replicas never start task deadline clocks or fail unrelated work. Reject unsupported pipeline-level placement and honor the stage recipe's placement. |
| r1, r6 · RAM move with a live batch | Pure measured pressure requeues uncommitted leases without spending retries. Preserve accepted results and wait for freshly sampled RAM after exit. |
| r1 · Malformed task result | Fail only that lease. Unrelated items in the batch can finish. |
| r2, r7 · Task-only cancel in every custody mode | Fence the task result, then settle `cancel --wait` on exact scoped deletion. The resident and sibling leases continue. |
| r2 · Lease recovery with a full downstream queue | Restore a lease only if its downstream room can be reserved again in the same transaction. |
| r3 · Older drain beside a busy replica | Use the draining card's credible forecast before ordering a busy replica to yield. Reopened downstream room can start a replacement on a free card. |
| r3–r4 · Sidecar exits during SIGTERM or fails independently | Expected shutdown leaves queued tasks ready. An independent failure retains its cause. |
| r3–r4, r6–r8 · Restart, missing stop time, signal error or failed journal | Keep the first window and stop evidence through adoption and exact cleanup. Unknown stops give no new credit. A checked live tree can receive a failed SIGTERM again. |
| r4–r5, #3035 · Stalled drain or local memory stop on XPU | Route around the stop after its first window or when it cannot meet an absolute start deadline. Ask an eligible alternate to yield. Wait for exact release and a fresh memory check. |
| r4–r6 · OOM during drain or memory move | Retain the OOM and kernel peak. Only a verified RAM move with a higher feasible reservation gets a free memory retry. |
| r5–r6 · Repeating within-reservation launcher fault | Record each infrastructure loss and preserve the job ID. Both old and new reports keep the fault. |
| r6 · Undelivered stop races exit 2, a refusal or wall time | Keep the failure and its regular disposition. An unhandled order cannot turn it into a move. |
| r6–r8 · Cancel during a drain, including before its first report | Close publication immediately. Keep the original forecast and save grace across clock skew and restart. |
| r6 · Alternate route changes while a yield is pending | Keep one alternate in flight per waiter until its exact release or original deadline, even across restart. |
| r6 · Three XPU hosts and six-second control windows | A queue-ordered stop without a save has delivery, shutdown and report windows. Another live host is spared at seconds six and twelve while the first release is still forecast. |
| r7–r8 · Three-card waiter on four cards | Fence the free card and each partial release. Exclude an overdue drain and ask the remaining eligible holder to yield. Start on the first exact fitting three-card set. |
| r8 · One busy replica, one ready task and another free card | The busy batch covers zero ready work. Admit another fitting replica when downstream room exists. |

## Verification

The fake-clock scenarios exercise a 15-piece XPU job that learns after one
piece and then runs three pieces per card, safe backfill and exact release,
single-card packing and minimum-width sharding, an exclusive experiment
waiting for an interactive server's card, and planned stop grace when
production takes that card. The planner checks rank and resource invariants,
and the scenarios cover fresh grant admission and memory failure attribution.
[Scenario tests](../../v7/scenario/scheduling_model_test.go)
