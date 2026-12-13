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

Use the existing route choice to bind one ready, feasible head to one
machine and device set. Persist the turn before offering more work or
requesting a release. Keep it through replans, restart and failed delivery.
Convert the claim to a grant atomically, retaining order until confirmed
start. On refusal wait for exact release before retry. Drop on cancellation,
pause or lost eligibility. Rebind on route invalidation or earlier actual
placement elsewhere, atomically. Dependencies, incompatible jobs and
unready builds cannot hold room. A timed ordered loan (#3238) can supply
the same claim before a lender drains, with queue-clock expiry and automatic
lender resumption. No second placement path.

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
readings. Report the binding deficit and owner.

Choose devices and victims with ordinary placement first. Test the complete
proposal against the claim before emitting any stop. Defer a conflict,
never redirect or add victims. Higher tiers can supersede the turn through
normal placement. Charge disjoint work immediately. Allow overlap only
with an enforceable release by the opening, including setup, execution,
save, cleanup and reporting, or a permitted bounded yield. Schedule yield
that far ahead. Forecasts alone give no guarantee. For unknown openings
allow only disjoint work or borrowers that can yield within one bounded
release window on demand. Recheck stop guards before lending. Disk left
behind stays charged.

## Release and bound

When an idle model's memory would close the deficit, install the turn
first. Have the gateway atomically verify idle and gate new requests
before voluntary drain, suppress warm reload until handoff or expiry,
and wait for confirmed release. A request that wins the race keeps its
service. Active interactive work retains normal preemption rules and full
stop grace. Pressure can release idle memory before the idle timer.

Let T be when ordinary blockers have released enough for the protected
head, ignoring only its authorized borrowers. With fresh healthy reports
at most H apart, issue any remaining recalls by T + H. If R bounds parallel
recall through confirmed cleanup, grant by T + 2H + R and confirm start
within another bounded launch/report window L. With no borrowers grant
on the first fresh check-in. Enforce these budgets or report the missing
bound, blocker and next check. A stale worker, failed launch, higher-tier
interruption or unbounded external holder precludes a start promise.
Never infer release from a timeout.

## Proof and rollout

1. First ship ledger accounting and delivery checks. Replay #3240 with
   partial downloads, concurrent extraction, warm reuse, competing grants,
   a reclaimable peer and all five #3032 cases. Verify the floor after
   each transition, including restart and withdrawal.
2. With a fake clock replay staggered RAM and core releases, continuous
   small arrivals and changing weights. Assert bounded turns for both large
   jobs, surplus utilization, early release, unknown duration, guarded
   borrowers, retry, restart, cancellation and loan expiry. Compare exact
   victim IDs and counts on #3239's two-card cases. Reject scratch theft.
3. Race idle drain with a request, reload and production arrival. Assert
   grace, exact release and no double grant. Gate rollout on the MY-71
   replay for rank under the approved rule, safety and utilization.
