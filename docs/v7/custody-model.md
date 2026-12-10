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
| Settled | An outcome, a terminal job decision, or a later start offer closes the result fence. No settled attempt can become current again. |
| Released | The exact custodian accounts for cleanup, the queue withdraws an unsent grant, or the queue accepts verified reimage evidence. Release drops the reservation. |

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
queue restarts. Checkpoints and results from the exact expired custodian
receive a retryable response while awaiting proof. The worker retains its
final save and result, and publishes the save first. Both endpoints check
the exact job, attempt, machine and session before and after verifying files.

Whole-host and device maintenance stops also attach to provisional grants.
A stop recorded after expiry survives recovery and takes the normal move
path, with a full save grace on return. Until the custodian returns, a peer
can still take a replacement. Once a replacement has been offered, the old
grant remains fenced and any surviving tree goes through cleanup, with
cooperative SIGTERM for XPU.

An exact release comes from the owning session or its custody successor.
They report exact exit and cleanup, a refused launch, or a full custody
inventory that accounts for a dropped record. An unrelated session can
bind after loss. Only a report backed by the old custody record transfers
that attempt to the bound worker. A displaced custodian can present its own
live or exit proof and regain publication authority for that attempt while
the first-offer fence is open. It gets no new launches or inventory authority.
Its restored grant uses the same loss window, measured from contact with its
own session. The queue acknowledges only the exact recovered grants, so a
restarted displaced worker can publish without resuming pre-start grants.
An unresolved recovery report leaves expiry provisional. Old
reservations still apply to placement across a session change.

If reimaging destroyed the custody ledger, the operator can attest release
of an exact expired or settled reservation. Its revision binds the old
reservation to the new session. The operator verifies on the same physical
host that the old process tree is gone and every card held by that reservation
is clear. The queue requires whole-host maintenance and a fresh empty custody
report from the new session, checks the evidence against the reservation,
and commits release and settlement together. A new session's omission
alone leaves the reservation held. Reimage evidence covers physical release
only. It carries no result or deletion receipt.

Legacy `worker/restart` endings inferred release from a session change.
Their sent grants keep a reservation and their outcome stays fenced. Legacy
`machine/lost` rows without the old reconciliation mark also keep a
reservation. The loader translates a legacy timeout into expiry only when
it can identify the prior charge and prove no newer offer. For
`duplicate_reconciled`, the release bit distinguishes an outstanding
reservation from a completed cleanup. Unsent withdrawals, verified releases,
and accepted outcomes survive reload.

Expiry leaves usage and retry accounting open while the original can
return. Restoration continues the original attempt and its runtime clock.
Closing the expired attempt posts usage through expiry and counts a loss
when a start was known and no planned stop applies. Expired pre-start grants
spend no infrastructure retry. If no retry remains, expiry settles the job
at once. A recovered attempt contributes one observation when it settles.
The queue commits custody and accounting changes together, uses the injected
clock, and verifies file bytes outside the queue lock.

## Pipeline task leases

A resident replica's grant tracks its process tree and resources. Each task
lease inside the replica has its own result fence, keyed by task attempt,
replica attempt, machine, and session. Committing a replacement task lease
closes the previous lease's fence in that transaction, even if the pull
reply is lost. It does not close sibling task fences.

A returning replica's proof identifies the exact replica attempt. It
allows the queue to reconcile that replica's outstanding task leases one
by one. An expired lease can resume under the proving session only if the
task still has that lease and no replacement lease committed. A live proof
allows a still-held lease to resume. An exit proof can admit a pending
result for an exact lease that the replica still owns. A committed task
result or replacement lease stays fenced, including across replica
recovery. Task output verification rechecks the individual fence before
commit. Releasing the replica's reservation still requires physical release
evidence for its tree and devices.
