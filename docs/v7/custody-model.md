# Attempt custody

A **machine** is the physical capacity ledger. A **session** is one worker
process. A successor names the session whose durable custody it read. An
**attempt** is a job and an increasing grant number. A **grant** commits
resources on one machine. The queue commits a start offer before replying.
A re-executed worker waits for its first reconciliation before relaunching a
pre-start record. A **tree** is the process group identified by the runtime's
durable custody.

| State | Transition |
| --- | --- |
| Granted | The planner reserves room. A check-in can offer the grant or the queue can withdraw it while it is unsent. |
| Offered | The bound session or a successor stages, runs or delivers the same attempt. A lost reply is replayed by attempt number. |
| Expired | Loss suspends a sent grant's result authority and lets a peer acquire a grant. The original still reserves its machine. |
| Settled | An outcome, a stop, or a later start offer closes the result fence. No settled attempt can become current again. |
| Released | The exact custodian accounts for cleanup, or the queue withdraws an unsent grant. Release drops the reservation. |

The loss deadline is 75 seconds after the last bound or successor check-in
arrival, with a full window from listener readiness on restart. Observed
deploy gaps reached 50 seconds and workers check in every 1–5 seconds. The
extra 25 seconds covers five slow check-ins. If a majority of two or more
machines fall silent, allow one more window for a queue-side outage. Loss
then proceeds within 150 seconds plus the queue tick. Placement freshness
uses the shorter measured report allowance. Task leases can use the same
loss transition.

A live proof is a held runtime handle whose process identity was checked.
A pending result from an observed exit also proves custody. A recovering
report proves neither. Expiry allows either proof to restore the latest
offered attempt while any replacement is still unsent. Offering a newer
start settles the expired attempt in the same transaction, even if the
reply never reaches the worker. This fence survives later unsent grants and
queue restarts. Completion checks the exact job, attempt, machine and session
before and after output verification.

An exact release comes from the owning session or its custody successor.
They report exact exit and cleanup, a refused launch, or a full custody
inventory that accounts for a dropped record. An unrelated session can
bind after loss. Only a report backed by the old custody record transfers
that attempt to the bound worker. A displaced session can reconcile its own
cleanup, and an unresolved recovery report leaves expiry provisional.
Old reservations still apply to placement across a session change. A reported
duplicate is stopped through the worker's existing stop path, with
cooperative SIGTERM for XPU. Legacy rows with ambiguous physical release
retain a reservation until the custodian accounts for it. Verified releases
and accepted outcomes survive reload. The loader translates an ambiguous legacy loss
into expiry if it can identify its prior charge and prove no newer offer.
Other ambiguous rows carry only a reservation.

Expiry leaves usage and retry accounting open while the original can
return. Restoration continues the original attempt and its runtime clock.
Closing the expired attempt posts one loss and its usage through expiry
when a start was known. Expired pre-start grants spend no infrastructure
retry. If no retry remains, expiry settles the job at once. A recovered
attempt contributes one observation when it settles. The queue commits
custody and accounting changes together, uses
the injected clock, and verifies output bytes outside the queue lock.
