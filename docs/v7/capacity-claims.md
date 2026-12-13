# Accumulating an opening for a ready head

Proposal for [placement §2.4](spec.md#24-placement-never-stuck-one-estimate-one-objective),
superseding #3270. A release of 53 GiB did little for two jobs needing
58 and 61 GiB and two cores each. Smaller jobs kept taking the cores.
The queue needs to decide both who gets the next opening and which
resources have to come free together.

## When to save room

Ask one question on each eligible route. **If the current one-shot work
finishes and the services stay up, can the head start?** Run the actual
fit test for one variant on one machine and device set. Include every
resource and admission limit together.

* If yes, protect that fit against new conflicting grants now, even if
  nobody knows when the current work will finish. Run everything that
  fits alongside it. Lend the protected part only on enforceable terms.
* If no, hold zero there. Try another route. If none qualifies, retain
  queue position, report the binding deficit and owner, and allow smaller
  work immediately. Recheck before each grant, including on service
  release. Suppress the old forecast fence for that blocked route too.

A single short job beside a permanent holder tells us nothing about
whether waiting will help. Conversely a service occupying one card need
not prevent accumulation on another.

### What counts as finishing

Carry the holder's lifecycle from its queue owner through grants, attempts
and recovery into the planner. Treat a command scheduled to run once as
one-shot, including an ordinary batch command with `WallTime == 0`.
The contract allows unbounded execution. Eventual completion and cleanup
are explicit liveness assumptions. A retry, replacement or resume needs
fresh admission. Treat continuing residency (including serving replicas
across restarts), interactive sessions by default, external use and
unknown ownership as staying. Use durable ownership to classify existing
attempts. A duration estimate, recent activity or class weight cannot
establish release. Count only resources that settlement actually returns.
For instance, retained output still takes disk.

A persistent owner can join the releasing set after accepting an
enforceable drain with a fixed confirmation deadline and reload excluded.
A failed drain, missed deadline, lost ownership evidence or confirmed
stall restores the full outstanding charge as staying. Immediately
recompute, rebind or drop the fence while retaining seniority. Persist
that disposition across restart until actual release or a new enforceable
commitment. A refreshed forecast cannot restart the wait. Use explicit
failure evidence such as a failed cleanup acknowledged by the worker.
Silence invalidates fresh placement evidence. Never credit a timeout.

There is a limit to this distinction. A healthy-looking one-shot command
that loops forever and one that exits tomorrow can have identical histories
today. Any rule that eventually refills the first free core with
non-recallable work in the former history can be made to do so just before
the second core frees in the latter, repeatedly. No timeout solves both.
An undeclared infinite command can strand room until detected. Covering
that case unconditionally requires a new execution contract, such as
mandatory enforceable yield. This proposal grants no new stop authority.

## Who owns the opening

Under [MY-70](../DECISIONS.md#my-70), use ordinary rank on every pass.
A continuously eligible head that keeps precedence gets the accumulated
opening. A higher-ranked conflict can supersede it, including after a
fair-share or weight change. Even perfect accumulation gives no individual
guarantee to a job repeatedly outranked within its tier.

**Pending maintainer decision.** After a conflicting admission bypasses a
ready waiter, give the oldest continuously eligible bypassed waiter the
next conflicting opening in its tier. Break ties by ordinary rank then
stable ID. Keep ordinary rank for the first choice, disjoint work and all
higher tiers. This can change order across project weights and stages.
It changes admission only. Existing preemption permissions still apply.

Persist eligibility time and a stable entry sequence from readiness,
separately from any claim. Record bypass in the grant transaction for
every ready waiter whose chosen route the grant consumes, including
waiters behind another fence and grants to an earlier head. Compare
against the same snapshot before charging the grant. A grant taking any
part of the required room beyond surplus counts even on an already short
route. A returning job enters anew after a confirmed start. With the
amendment, finitely many older eligible entries can go first. Each
successful start removes one, and arrivals cannot replenish that prefix.
This gives eventual precedence assuming those earlier conflicting turns
can progress or lose eligibility and higher tiers eventually leave room.
A turn with no qualifying route excludes nobody.

## How to accumulate without reserving a machine

1. Snapshot live charges and undelivered grants. Process turns in order,
   counting prior claims once. Prefer a fitting opening now for a protected
   head. Otherwise use ordinary placement among qualifying routes. Persist
   one route, its requirements, the identities of the current releasing
   holders and the claim generation. Keep a viable choice through replans
   and restart. Switch atomically for an actual start elsewhere or loss
   of viability. Rolling estimates cannot keep postponing a fitting grant.
2. Check each proposed admission twice. It must fit physically now. It
   must also leave the complete claimed placement feasible after removing
   **only the recorded holders' releasable charges** and authorized loans.
   Count the new grant as staying in this second test even if short. Never
   append a new arrival to the original set to justify its own admission.
   For a pool with capacity C, staying charges S and head demand D,
   allow at most C − S − D more ordinary units, capped by physical free.
   Recompute free room on each release. Apply the same
   test to preparation, replacements, project/group slots and delivery.
   Re-evaluate order after each grant, even within one planner pass.
   Track competing claims in order against one residual allocation so
   they cannot promise the same release twice.
3. Choose devices and victims by ordinary placement first. Check the
   whole proposal before emitting a stop. Defer conflicts without adding
   or redirecting victims. Revalidate in rank order on changes to policy,
   resource evidence or custody. Discard superseded claims together with
   their fences. A real outstanding grant always stays charged.
4. Convert claim to grant in one transaction. Recheck before delivery.
   Preserve the turn through failed delivery and await exact settlement
   before retry. Clear seniority on confirmed start, cancellation, pause
   or lost eligibility. Dependencies, incompatible routes and unready
   builds cannot hold room. Capacity shortage itself preserves eligibility.

The recorded set is finite. Every ordinary admission preserves the fit
after that set releases. Thus once its members settle, only authorized
loans can stand in the way. This proof requires a stable feasible route,
fresh reports, eventual settlement, continued precedence and successful
launch. Unmanaged growth, changing requirements or a higher-tier
interruption require a fresh feasibility check.

## Backfill and release

Accept a loan only while ordinary blockers remain and every overlapping
charge can return within a fixed window R on demand. Include setup,
execution, save, cleanup and reporting for a bounded finish. For yield,
require stop authority through every permitted rank change and stop guard.
Reject reliance on `plan.cause` continuing to favor the head. A wall limit
alone cannot bound setup or cleanup. Charge retained files throughout.
Persist borrower identities and obligations. Bound the whole recall,
including serialized cleanup, before adding a borrower.

Begin recall R before a known opening or immediately on an early opening.
Close borrowing during recall. A missed release makes the outstanding
charge staying under the failure rule above. Let T be when enough ordinary
charges have cleared to fit except for borrowers. With healthy check-ins
at most H apart, recall by T + H, grant by T + 2H + R and confirm within
another bounded launch/report window L. Without borrowers grant at the
first fresh check-in. Report any missing bound, blocker and next check.
There is no wall-clock bound from readiness with unbounded holders.

For #3238 persist the ordered named turns and queue-clock expiry before
lender drain. Apply the same fit and release rules. Expiry drops unused
claims and automatically resumes the lender even if nobody started.
Running grants retain their charges.

Idle release belongs to #3249. Request an early voluntary drain only
when the ready head has no other fitting route and memory is binding on
the chosen machine. Check the same placement twice after accounting for
one-shot releases. It must be short of memory with the model resident
and fit with only the model's releasable memory credited. The gateway
must atomically check idle, gate requests and suppress reload through
handoff or expiry. A request winning the race keeps service. Priority
preemption follows its own existing rules, including full stop grace.

## One ledger through delivery

Use one snapshot for cores, slots, unified and discrete pools, card sharing
and exclusivity, and each disk volume. Preserve measured memory floors
and credit materialized usage once. Snapshot under the queue lock, do
bulk and remote I/O outside it, then validate generation and custody under
lock before publishing.

### Disk enforcement and worker settlement

Disk available equals physical free minus floor minus remaining writes.
Join worker and queue charges by operation ID. Deduplicate shared content
per volume and charge private copies separately. Include preparation,
qualification, inputs, scratch, outputs, checkpoints and restore. Sample
free and materialized bytes together. Keep archive and extraction charges
through cleanup, crediting downloaded bytes during extraction. Retain
withdrawn operations until settled. When no route fits, request reclamation
on every eligible short volume with reclaimable bytes. Credit fresh
readings only.

Update unknown sizes at manifest discovery and defer writes that would
breach the floor. Measure growth from a pre-start baseline. On overrun
record the event, request reclamation and block fresh admissions on that
volume until headroom recovers. Let running work continue. Keep signed
recovery updates available below the floor with signature and integrity
checks.

## Adversarial traces for implementation

* **Permanent holder.** Two cores, one resident service, a two-core head.
  Even after all one-shot exits only one core is available. Cycle smaller
  jobs there indefinitely with zero fenced cores. Restart the queue.
  Assert the same behavior until real release, then protect the turn
  before any refill.
* **Warm model.** A CPU-only waiter needs another core and has ample
  memory. Even if unloading a recently idle model would free that core,
  assert zero voluntary drain requests. Repeat with enough cores and a
  binding memory deficit but a fitting peer. Then remove the peer and
  race a request against idle drain. If drain wins but misses its
  deadline, restart and verify the model stays charged until release.
* **Staggered exits.** Two one-core commands A and B, neither with a
  deadline. The two-core head records both. A exits. A new one-core C
  fits now but would leave only one core after B exits. Reject C unless
  recallable. Restart, advance beyond every estimate, then finish B.
  The head gets both cores despite continuous arrivals.
* **Weight reversal.** Reverse borrower and head weights after a bounded
  finish loan. Release still happens within R without a rank stop. Refuse
  the same loan up front when only mutable rank permits recall. Under
  strict ordering test supersession separately from loan settlement.
* **Mixed.** Four cores, a service on one and staggered commands on two.
  A two-core head can run beside the service and one surplus job. Start
  that job on the free core. Lend the first released core under a bounded
  finish, reverse weights while the turn retains precedence, then finish
  the second command. Recall and start alongside both other occupants.
  Repeat with a four-core head. Hold nothing until the service exits
  through its normal lifecycle, then record the current commands and
  accumulate.

## Independent slices

1. **Shared accounting and delivery parity.** Under current MY-70, use
   one charge calculation for placement and first delivery with existing
   reports. Replay recorded snapshots through both paths. Assert identical
   fit decisions and deficits for identical inputs, and defer delivery
   when a newer sample or competing grant consumes the remaining room.
2. **Disk enforcement and worker lifecycle.** Under current MY-70, add
   worker write tracking through settlement and enforce volume floors
   at placement, delivery and write time. Replay #3240 with partial
   downloads, extraction, warm reuse, competing grants, restart, peer
   reclamation, manifest growth and overruns. Cover all five #3032 cases:
   unrelated launches during qualification, stalled transfer releasing a
   waiting build, foreground work surviving optional timeout, withdrawn
   build cancellation through settlement, valid and corrupt recovery
   updates below the floor.
3. **Claims with disjoint work.** Run the permanent, staggered and mixed
   traces without loans. Verify retry, cancellation, scratch protection,
   exact #3239 victim IDs and counts and successive large starts. Ship
   ordinary rank independently. Gate bypass ordering on approval.
4. **Enforceable backfill.** Run the loan traces with a fake clock,
   guarded jobs, early openings, restart and missed cleanup deadlines.
5. **Timed loans.** Exercise ordered starts, expiry without a start,
   lender return and restart through the CLI. Publish the workflow in
   the embedded skill. With #3249 run the warm model trace and race
   idle drain against requests, reload and production. Verify grace and
   exact settlement.

Gate rollout on MY-71 replay for approved rank, safety and utilization.
