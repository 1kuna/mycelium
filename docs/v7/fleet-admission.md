# How the fleet keeps an opening for waiting work

Design proposal, December 13. Extend [placement](scheduling-model.md)
and implement [capacity claims](capacity-claims.md) once. For every ready
piece ask **where can it run, what has to finish there, and would this
grant take that opening away?** Use the answer for setup, execution,
resident capacity, first delivery and explanations.

## What the queue missed

In a December 13 sample, 17 jobs ran, 76 waited and four of five workers
were available. A two-core job reported one eligible machine out of five
because of explicit targets. Two larger jobs also reported one of five,
with missing variants and placement restrictions. After about 53 GiB of
serving capacity was released, they still needed 58 and 61 GiB against
48.7 GiB allocatable. Both were behind another head. The named head
changed between reads. Separately, smaller jobs encountered zero free
cores. Releasing memory alone could never ensure a start.

The 24-hour health report showed up to 175 jobs blocked by missing
variants on one worker and zero opportunity slot-hours there. That
worker also had memory pressure. Counts overlap. Neither those counts
nor a free accelerator establish how many pieces could have moved.
Historical grant order needs replay to distinguish lawful overtakes
from a lost opening.

| Existing decision | Gap |
| --- | --- |
| [Routes](../../v7/plan/route.go) filter declared variants. `best` favors expected completion and `tieKey` counts sole openings on a machine. | The count cannot distinguish a conflicting core from an unrelated card. A flexible choice can consume the only feasible combination for another piece. A missing variant never enters this competition. |
| [Advice](../../v7/plan/advice.go) tries hypothetical edits in residual room. [Idle](../../v7/plan/idle.go) checks the highest ready fit per slot and the reason's current deadline. | Static coverage, hypothetical fits and simultaneous additional starts answer different questions. A refreshed recheck time can keep a repeated wait looking legitimate. |
| [Rank](../../v7/plan/rank.go) orders by tier, weight, usage and project ordering before age. [Placement](../../v7/plan/place.go) and [room](../../v7/plan/room.go) compute fences even for unknown ends via `awaited`. | A pass remembers a set of holders. The next pass can reconstruct it with new occupants. A changing head is a separate reason for losing precedence. Neither large size nor time queued grants priority. |
| `immovableInteractive` recognizes some indefinite holders. [Serving](../design-model-serving.md) specifies voluntary yield. | A charged resident has no natural finish. A predicted end, an idle slot or a requested unload cannot establish that the entire engine will release. |
| [Prewarm](../../v7/plan/prewarm.go) coalesces one shared recipe per worker with RAM, CPU and disk checks. [Private installs](../../v7/env/isolated_build.go), staging and qualification can run inside attempts. | One background slot does not bound concurrent foreground work or parallelism inside an installer. Free bytes cannot measure metadata contention. |
| [Planning](../../v7/plan/room.go) and [delivery](../../v7/core/worker.go) account separately, including conditional private disk charges. | Shared writes, outstanding offers and cleanup need the same accounting across phases. Parallel installs saturated a shared filesystem journal. Queue control stalled twice, once over three seconds, affecting production. A single authority made local pressure fleet-wide. |

## One admission decision

Keep the pure snapshot planner and one transactional queue. Extend its
existing route evaluation to return the hard exclusions, next required
phase, physical deficits now, deficits after identified releases, affected
earlier claims and completion estimate. Each decision carries the input
generation. Only authorized routes can produce actions.

1. **Find the work.** Expand each ready piece across declared variants,
   qualified lanes and legal device sets. Preserve policy, isolation,
   parity, checkpoint compatibility, owner limits and measured
   [pool semantics](memory-model.md). Distinguish impossible hardware
   from busy room, a cold environment and stale evidence. A dependency
   or an unbuilt shared recipe can request its prerequisite only. A
   project slot consumed by a running job is a resource too.
2. **Choose in existing rank order.** Use the [§2.4 objective](spec.md#24-placement-never-stuck-one-estimate-one-objective)
   with measured setup including staging and installer wait counted once.
   Among tied immediate routes, refine the sole-opening tie by simulating
   the candidate charge. Count ready pieces losing their last fitting
   route, once per piece, on affected pools only. Prefer fewer losses,
   then existing scarcity and packing ties. Index remaining routes by
   shared resource and invalidate on charge changes. Never score a
   hypothetical port as runnable. Keep the existing evidence requirement
   for waiting on a faster peer. A protected head takes an actual opening
   over another forecast. Preserve legal scarce-host moves and stop guards.
3. **Save one feasible opening.** Apply #3272's two fit tests. For a
   ready head without room, keep residents, external use and unknown
   custody charged. Remove only releasable portions of current one-shot
   holders in simulation. If the full vector fits, persist one route,
   generation, demand and finite set of releasing operation IDs. Otherwise
   hold zero, name the binding deficit and retry on change. A persistent
   service never becomes one-shot because of a duration sample.
4. **Fill alongside it.** Every admission must fit now and preserve all
   preceding claims together after their recorded releases. Treat the
   candidate as staying in the second test. Try other cards and peers
   before waiting. Keep disjoint work running. Re-evaluate after each
   grant, including simultaneous offers. A new shared build must also
   leave the claimed fit intact. Keep the ordinary victim set.
   A claim confers no stop authority. Replace the forecast fence for
   these decisions, with overlapping loans allowed only under #3272's
   enforceable recall contract.
5. **Commit and settle.** Atomically convert claim to grant and recheck
   before delivery and launch. Persist order, grant and phase IDs,
   session, generation and release obligations through the existing
   command path. Join reports by identity, counting each charge once.
   A failed delivery preserves the turn. Keep uncertain work charged
   until exact settlement and fresh readings. Rebind on loss of viability
   or actual start elsewhere. Clear the turn on confirmed start, pause,
   cancellation or lost eligibility. Higher rank can supersede a claim.
   Recheck after release, report, policy or readiness change and on the
   next check-in. Expose the original wait time, holder changes, bypasses,
   actual progress and next check separately from predicted start.

For example, two one-core commands occupy a two-core pool. A two-core
head can fit after both finish. After the first exit a fresh one-core
job fits physically but would leave only one core after the second exit.
Send it to a qualified peer or wait. With three cores the extra job
can run alongside the claim. If one of just two cores belongs to a
continuing service, hold zero until a credible release exists.

This guarantees progress for a continuously preceding feasible head
when the recorded work settles and launch succeeds. Unbounded commands,
persistent higher rank and missing eligibility each require a visible
explanation. Keep MY-70. Record who took a conflicting opening and why
even for a waiter behind a fence. The oldest-bypassed amendment in
#3272 needs a ruling before it can change same-tier order. Measure the
difference by replaying the same arrivals with both orders.

## Charge work where it happens

**Space and pressure have different lifetimes.** Keep remaining writes
per allocation pool under the [storage ledger](../design-fleet-storage.md#one-capacity-ledger).
Charge scratch and private copies separately, shared content once,
and retained results after exit. Return unused space only on settlement.
Reserve compute for the phases that need it. A shared build holds its
build resources only. An in-attempt install must secure setup admission
before taking a device, with its attempt's full requirements checked
together. A warm hit skips install cost after cache validation.

Extend the [storage rate leases](../design-fleet-storage.md#bandwidth-and-cpu)
with metadata-heavy phase admission per shared journal and backing device.
Resolve overlap across volumes and guests. Workers report topology
generation, active operations, measured create/unpack rates, dirty stalls,
sync latency and control health. The queue charges both ends of a copy
and all affected domains together. A byte allowance alone misses file
creation bursts. Even a single installer can flood a journal before
the watchdog reacts.

**Bound pressure at runtime.** Use the controls proven in the host's
[loaded layout trial](../design-fleet-storage.md#isolate-the-journal-and-share-the-disk).
Admit unfamiliar workloads under the same limits without a replica or
a per-recipe trial. Before the first write, confine every job, installer,
helper and descendant to the worker's aggregate I/O budget. Cover all
writable paths including temporary files, caches, logs and cleanup.
Keep bulk metadata off critical journals through filesystem isolation
on the same device or enforce a hard limit on metadata issuance before
operations reach a shared journal. A byte cap or I/O weight alone
cannot bound file creation.

Use the measured build and install concurrency, dirty writeback limits
and device scheduling settings across the whole worker. Count foreground
and background phases together, including outstanding offers. Check
available permits at grant and verify enforcement locally before launch.
Bind the trial result to the storage layout and controls. Requalify on
changes to either. If enforcement lapses, suspend new bulk admissions
until restored. Reduce admission
on contention and apply the storage watchdog's suspension and recovery
rules within the qualified limits. Preserve production preparation
priority, repair share and the existing start-window rules.

Apply this at prewarm, private install, extraction, verification, save,
cleanup and repair entry points. Reserve progress for saves and cleanup
before new starts so returning a resource never depends on a queued
build. Acquire the whole phase together or queue without partial permits.
A local gate can refuse stale or unhealthy offers before work starts.
Expiry prevents new work. A running helper remains counted through exit.

**Residency.** Charge the full engine once across its slots. Keep
#3271's on-demand load, roughly two-hour idle expiry, atomic drain and
reload exclusion. For earlier voluntary release use #3272's stricter
test on the ranked plan. No fitting peer, memory binding after one-shot
exits, and crediting only releasable model memory must make the route
fit. Among sufficient idle subsets prefer the least measured reload
cost, with stable ties. Active, reserved or pending turns protect the
engine. Confirm idleness and generation at the gateway. Hold off warm
refill through handoff or expiry. A refused or overdue drain leaves the
charge in place. Preserve ordinary priority stops and full request grace.

**Authority.** Follow [MY-40](../design-queue-consensus.md#what-a-start-commits).
Spread committed state and file service across approved members. A
majority commits one decision before delivery. Reconcile outstanding
offers and phase leases on leadership change before reusing capacity.
Protect control resources on every member, including followers.
Replication still requires healthy journals on a quorum. Snapshot under
`q.mu`, perform remote and bulk work outside it and revalidate custody
and generation before publication. Keep telemetry out of consensus
except the bounded evidence needed to reproduce a decision.

## Show the submitter what would change

Use the same route evaluation in local resolve, submit, status, wait
and project health. Keep one primary wait reason. Add a per-kind
breakdown of declared coverage, qualified coverage and fit now. Name
the exact field or missing evidence, who owns it and the next action.
For example, a target list can exclude a compatible CPU command, while
a second kind also lacks a frozen dependency and production parity.
Show both findings. Mark lock or output compatibility unknown until
checked. Keep pressure, lending and control isolation with the operator.

Offer a concrete change to `needs.platform` for a common command or
a target-specific variant, lock and smoke check for a distinct one.
Require real output comparison, production parity and tested restore
compatibility where applicable. Report measured host and device peaks
separately. Only the author can assert shardability or accept a new
backend. Never broaden a submitted job silently or ask for a machine
choice. Re-evaluate existing legal routes automatically as capacity opens.

Price an authoring change by rerunning the ranked plan on the same
snapshot with just that edit, holding policy and other requirements
fixed. Show additional simultaneous starts and displaced starts by tier.
For incomplete ports show conditional potential and remaining checks.
Group by entry and missing kind, deduplicate pieces and shared slots,
and show observed blocked time separately. Run grouped comparisons off
the grant path on versioned snapshots. Publish consumer changes with
the embedded skill, building on #3273.

## Delivery and proof

1. **Keep #3272 slice 1.** Share fit and deficit calculation between
   plan and first delivery. It gives parity alone. The first behavior
   change should carry a ready head's fixed holder set through staggered
   exits for already prepared work under current rank. Check every
   competing grant and preparation against it. Use existing reports,
   disable unproven overlapping loans and leave disjoint starts open.
   For this slice protect cores, group and project slots, RAM and device
   pools together on routes already passing the disk checks. Invalidate
   the claim if a required check fails. Progress in this slice depends
   on continued disk feasibility. Full write accounting follows in
   the next slice. Require both slice 1 traces below before rollout.
2. Extend the same calculation through worker settlement and storage
   leases. Gate unsafe shared bulk work on isolation independently of
   the planner rollout. Keep #3271's gateway lifecycle in parallel and
   connect its conditional handoff to the claim test. Retire #3270 as
   superseded. Keep its policy question solely in #3272.
3. Ship the route comparison and author feedback together. Add bounded
   borrowing only after recall tests pass. Carry all durable changes
   through command replay before activating them on replicated members.

### Slice 1 acceptance

The December 13 interval lacks paired queue state and worker readings.
Both jobs' earliest legal deliveries and the first grant whose deferral
would have preserved an opening are indeterminate. Gate rollout on a
[prospective recording](../operations.md#record-a-private-placement-replay)
using the same replay procedure and MY-71 criteria below.

1. Between staggered core releases, grant a compute-disjoint write
   that consumes the head's remaining disk headroom. Recheck before
   delivery. Require the invalid claim to release its compute hold,
   show the disk deficit and try a peer. Restore headroom in a fresh
   report and require a new fit check. Repeat with a smaller write
   leaving enough space and require the original opening to survive.
2. Replay December 13 privately from the queue state before 01:15 ET
   through the 12:23 ET resident release and subsequent head changes.
   Follow the 58 GiB and 61 GiB jobs until start or the last recorded
   sample. First reproduce the deployed planner's grants, rank changes
   and measured deficits. Then run the same events under slice 1,
   recomputing charges and rank as decisions diverge. Remove releases
   of deferred grants from the simulated history. At each check-in
   record readiness, precedence, holder IDs, disk, cores and memory.
   For each job identify the first grant whose deferral preserved a
   complete opening and the earliest legal delivery in each run, or
   show which constraint still prevented it. Report indeterminate
   intervals where missing samples or unknown counterfactual runtimes
   affect the result. A changed head or 53 GiB released alone proves
   no lost opening. Publish only aggregate results.

### Fleet acceptance

Compare qualified peer starts, utilization, production deadlines and
control latency against baseline. Require MY-71 rank, memory, production
and fill gates. On a laptop reproduce staggered exits across restart, a
permanent blocker, a surplus core, a faster peer, two jobs competing
for one alternative, a cold recipe, a stale delivery and an idle drain
racing a request. Lose the leader between grant and receipt and require
one launch. Stress many small files alongside a large copy and a save.
Require the [control gates](../operations.md#share-a-queue-hosts-disk-with-a-worker)
on the actual storage stack. Qualify each host layout and its runtime
limits once under concurrent fleet load. Run jobs, parallel installs,
builds and tests alongside a 31 GiB write. Probe through the first
burst, sustained writeback and cleanup. Every editor health check must
succeed in under one second and every queue control call in under
three seconds. Require low I/O wait and each other service's latency
budget. A missed probe, timeout or budget breach fails the trial and
closes shared admission. Track oldest
continuous ready wait and last real progress across rechecks, even
when every individual reason has a future deadline.
