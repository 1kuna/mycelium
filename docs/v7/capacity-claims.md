# Proposed bounded admission on one capacity ledger

A memory release alone cannot start a job. In one unified-memory queue,
a two-core job started after a service released memory. The next head
needed two cores. Two other jobs each needed two cores and 58 or 61 GiB,
with zero cores and about 37 GiB available. Neither owned that opening.

Today `plan.place` gives a waiting head a forecast fence. A job refused
by it gets `behind_higher` and no claim of its own. Each pass ranks again.
Fair share can change before release. Age comes after project ordering.
Even perfect backfill cannot bound overtaking under strict rank.

## One protected turn

Proposed amendment to [MY-70](../DECISIONS.md#my-70) and [§2.4](spec.md):
within a tier, after one conflicting admission bypasses a ready waiter,
give the oldest bypassed waiter the next conflicting opening. Break ties
by normal rank. Order by continuous eligibility time, so new arrivals and
resumed jobs cannot jump the line. A bypass is a grant that consumes room
the waiter needs on its chosen route, including the grant to a previous
head. Track eligibility from readiness and record bypass with the grant.
Reset seniority on confirmed start or lost eligibility. Apply normal rank for
the first choice, other room and all higher tiers. This changes admission
across weights and stages and needs maintainer approval. Strict priority
under endless higher-tier demand has no finite bound.

Persist seniority separately from capacity. Before offering work, use
ordinary route choice to claim one machine and device set only if the
head fits now or a sufficient set of holders has enforceable release
deadlines. Persist the latest required confirmation deadline on the queue clock.
Replans, restarts and unrelated completions cannot extend it.

Check ordinary holders and authorized borrowers against their respective
deadlines. If the proof fails or a required confirmation is late, atomically
rebind to another proven opening or remove the claim and its fence.
Keep the waiter's place. Admit smaller work immediately. Reconsider before
each grant, but require actual release, a new enforceable commitment or
a newly fitting route to rearm. A fresh forecast cannot renew a missed
deadline. An indefinite holder therefore ties up only its own resources.

Convert claim to grant atomically. Retain seniority through failed delivery
and wait for exact release before retry. Drop the turn on confirmed start,
cancellation, pause or lost eligibility. Dependencies, incompatible jobs
and unready builds cannot hold room.

## Charge each resource once

Extend the planner's machine view with one snapshot of free capacity and
outstanding commitments. Project it now and at release. Include cores,
slots, unified or separate memory pools, card sharing and exclusivity,
and disk per volume. Hold the available portion of each requirement and
accumulate releases up to the head's full need. Recheck at delivery.
Take the queue snapshot under lock, do bulk I/O outside it, then validate
generation and custody under lock before committing.

For disk use physical free minus floor minus remaining writes. Join worker
and queue commitments by operation ID, deduplicate shared content per
volume and charge private copies separately. Count preparation, inputs,
qualification, scratch, outputs, checkpoints and restore. Pair free space
and materialized bytes in one sample. Keep archive and extraction entries
through cleanup, crediting downloaded bytes even during extraction.
Retain withdrawn work until settled. If no route fits, request reclamation
on every eligible short volume with reclaimable bytes. Credit only fresh
readings. For unknown sizes, update the commitment at manifest discovery
and defer the write if it would breach the floor.
Measure growth from a pre-start baseline. On overrun record the event,
request reclamation and block fresh admissions on that volume until
headroom recovers. Let running work continue. Keep the signed recovery
update path available below the floor with signature and integrity checks.

Choose devices and victims with ordinary placement first. Test the complete
proposal against the claim before emitting any stop. Defer a conflict,
never redirect or add victims. Higher tiers can supersede the turn through
normal placement. Charge disjoint work immediately.

## Backfill and release

Allow overlap only if every borrowed resource can return within a fixed
window R on demand, including cleanup and reporting. Count setup, execution
and save for a bounded finish. For yield, require stop authority throughout
the loan under every permitted rank change and stop guard. Reject a loan
that depends on `plan.cause` continuing to rank the head above the borrower.
A wall limit alone cannot bound setup or cleanup. Disk left behind stays
charged. Start recalls R before a known opening or immediately on an early
opening. A missed recall bound triggers the same claim release rule.

Timed loans (#3238) record ordered seniority before lender drain and claim
capacity under the same proof rule. Expiry on the queue clock removes
unused claims and resumes the lender
even if nobody started. Idle serving depends on the gateway cooldown work
under #3249 for atomic idle-only conditional drain and reload suppression.
Count a voluntary drain only once accepted with a release bound. Active
interactive work retains ordinary preemption rules and full stop grace.

Let T be when ordinary holders have freed enough for the protected head,
ignoring authorized borrowers. With healthy reports at most H apart, issue
remaining recalls by T + H, grant by T + 2H + R and confirm start within
another bounded launch/report window L. With no borrowers grant on the
first fresh check-in. This assumes continued eligibility, successful launch
and no higher-tier interruption. Report any missing bound, blocker and
next check. Only confirmed release frees actual commitments.

## Proof and rollout

1. **Ledger and delivery.** Replay #3240 and all five #3032 cases. Check
   partial downloads, extraction, warm reuse, competing grants, withdrawal,
   reclamation on every short peer, manifest growth, overruns and valid
   versus corrupt recovery updates below the floor.
2. **Protected turns with disjoint work.** Stagger core and RAM releases
   under continuous arrivals. Verify both large starts, restart, retry,
   cancellation, scratch safety and identical #3239 victim IDs and counts.
   Keep a permanent holder on the only route. Miss its promised release,
   restart and cycle smaller jobs. Assert no idle claim or recurring fence,
   preserved seniority and first eligible grant after actual release.
3. **Enforceable backfill.** Reverse project weights during a bounded
   finish and verify timely release without a rank stop. Reject the same
   overlap when only mutable rank allows recall. Exercise guarded jobs,
   early openings and missed cleanup deadlines with a fake clock.
4. **Timed loans.** Verify ordered starts, restart, expiry without a start
   and automatic lender return. With the cooldown dependency, race drain
   against a request, reload and production. Assert grace and exact release.

Gate rollout on the MY-71 replay for approved rank, safety and utilization.
