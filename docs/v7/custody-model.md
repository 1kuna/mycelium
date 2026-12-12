# Attempt custody

A **machine** is the physical capacity ledger. A **session** is one worker
process. A successor names the session whose durable custody it read. An
**attempt** is a job and an increasing grant number. A **grant** commits
resources on one machine. The queue commits a start offer before replying.
A re-executed worker waits for its first reconciliation before relaunching a
pre-start record. A **tree** is the set of processes the runtime can prove belong to one
launch of the attempt.

## Process ownership

On Linux a delegated worker starts the supervisor directly in a fresh
cgroup v2 leaf. The leaf owns the attempt, including detached processes.
Keep its directory open, match its identity on adoption and write
`cgroup.kill` through that handle for forced stops. For cooperative delivery
pin a pidfd first and verify membership again through the leaf. Never
escalate XPU beyond TERM. The plan and custody record agree on the
attempt path, Linux boot ID and cgroup inode. Record the empty leaf
before removing it. A missing or replaced leaf without that receipt
holds custody until identity can be restored or the boot changes.

Linux workers without delegation can run all job kinds when the kernel
supports pidfds, child enumeration and subreaping. The supervisor outside
confinement is the per-launch subreaper. It keeps the launcher and any
orphans beneath one root even across setsid, double fork and worker exec.
The launcher holds each direct child waitable through its last group
signal. Only members of this private session can join those groups.

The worker pins the supervisor and verifies that it holds the launch's
exclusive record lock. For each edge, pin candidate children, read the
kernel's child list again, then verify the parent handle is still live.
Signal through the pinned handles only. A listing can miss a fork, so
emptiness is never a release proof. After the launcher exits the supervisor
collects generations through wait until the kernel reports ECHILD. Only
then can its generation-specific receipt prove drain. A setup failure before
any child starts can issue the same receipt.

A restarted worker checks the same launch identity and receipt. Losing the
subreaper without a receipt leaves no way to disprove a detached survivor.
Keep the reservation and files. Retry transient failures and withhold live
proof. Project the typed custody cause as the shared operator hold in
`myce status` and `myce health`. Include the exact attempt, machine and
next action. Keep an older copy's hold visible after another copy finishes. Restore process
control and restart the worker to retry adoption. If the receipt is lost,
drain other work and arrange an operator-approved host reboot. A changed
Linux boot ID proves every process from that launch has exited.
For a legacy launch with no boot ID the first adoption records the
observed boot against the exact custody record. An in-place upgrade
pins the old supervisor, checks that it is a waitable direct child with
the supervisor invocation and open reserved exit inode, then checks
liveness. For a legacy cgroup verify that supervisor in the pinned leaf.
Without this proof, retain the normal exit watcher, log tail and result
delivery. Withhold signals until proof is available. A completed legacy
subreaper receipt or an observed empty leaf settles natural completion.

The supervisor reserves a temporary receipt beside the pending record.
Sync the final receipt, rename it and sync the directory before publishing
the exit to the worker. Journal each attempt's active environment process
before launch, including steps in private caches. Cancellation retains
custody until exit. Worker shutdown can leave the journal for replay.
A failed WSL kill stays pending across readings until the guest confirms it.
A kernel without child enumeration can still run delegated jobs. The
worker advertises the missing capability when it has no delegation.
Without a delegated CPU controller the tree inherits its launch priority.
Resuming it uses pidfds and preserves that priority.

On macOS the kernel mark or leased job UID identifies escaped children.
The unique-ID check immediately before signalling leaves a small recheck
window. Windows uses Job Objects.

## Scope and threat model

Holders of the fleet credential are trusted fleet components. The credential
already allows submission, cancellation and fleet control, so impersonation
by a credential holder is out of scope. Worker session IDs stay out of status.

Each machine has one worker. The installer checks the existing service and
its attempt trees and refuses installation while either is running. Drain or
leave the worker first, or wait for its jobs to finish and stop the service.
Reinstalling after quiescence keeps the machine ID when the custody ledger
survives and assigns a fresh ID when it is gone. A known ID without its
ledger still receives `machine_custody_missing`. An unrelated session still
receives `machine_session_conflict` with a retry time while the bound session
has custody.
In-service binary upgrades use the existing custody handoff.

| State | Transition |
| --- | --- |
| Granted | The planner reserves room. A check-in can offer the grant or the queue can withdraw it while it is unsent. |
| Offered | The bound session or a successor stages, runs or delivers the same attempt. A fresh check-in can resend the same offer after a lost reply. |
| Expired | Loss suspends a sent grant's result authority and lets a peer acquire a grant. The original still reserves its machine. |
| Settled | An outcome, a terminal job decision, the recovery deadline, or a later start offer closes the result fence. No settled attempt can become current again. |
| Released | The exact custodian accounts for cleanup or the queue withdraws an unsent grant. Release drops the reservation. |

The [shared queue](../design-queue-consensus.md#fence-every-check-in-round)
commits a round before every start, including resends. Equal rounds cannot
repeat reconciliation. Older rounds and retired predecessor sessions
cannot prove release or refresh contact. An older worker ledger must never
be restored under the same identity.

The loss deadline is 75 seconds after the last fresh bound or successor
check-in arrival. Allow the full window from standalone listener readiness
or, on each election, from the leader's readiness to reconcile. Observed
deploy gaps reached 50 seconds and workers check in every 1–5 seconds. The
extra 25 seconds covers five slow check-ins. If a majority of two or more
machines fall silent, allow one more window for a queue-side outage. Loss
then proceeds within 150 seconds plus the queue tick. Placement freshness
uses the shorter measured report allowance. Task leases can use the same
loss transition.

A live proof is a held runtime handle whose process identity was checked.
A worker includes that proof on its first check-in after adoption whenever
the runtime can already verify the tree. Each check-in asks the runtime again.
A pending result from an observed exit also proves custody. A recovering
report proves neither. Expiry allows either proof to restore the latest
offered attempt while any replacement is still unsent. Offering a newer
start settles the expired attempt in the same transaction, even if the
reply never reaches the worker. This fence survives later unsent grants and
queue restarts. Checkpoints and results from the exact expired custodian
receive `custody_pending` for at most another 75 seconds after expiry. This
gives the worker a full reconciliation window while giving publication a
definitive answer even when no peer can run the job. The deadline settles
the loss and keeps the retry queued. Cancellation closes publication
immediately. The worker retains its final save and result and publishes
the save first. Both endpoints check the exact job, attempt, machine and
session before and after verifying files.

A stop withdraws an unsent grant. No start was offered, so an original
that proves custody can still return. Before an expired offer settles,
maintenance and leave can still order a planned stop. It spends no retry
and gets the normal save grace on return. Leave waits for non-saving work
unless requested with `--now`. Once a replacement has been offered, the old grant
remains fenced and any surviving tree goes through cleanup, with
cooperative SIGTERM for XPU.

An exact release comes from the owning session or its custody successor.
They report exact exit and cleanup, a refused launch, or a full custody
inventory that accounts for a dropped record. A successor with the bound
session's ledger can rebind immediately across a restart. An unrelated session
can bind after expiry. Recovering an older attempt still requires proof before
the first replacement offer and the recovery deadline. A single binding lets
a restarted worker use the same durable rebind for its inventory, saves and
results. An unrelated session's omission leaves older reservations held
unless its complete custody ledger has the identity recorded with the
original offer and the attempt is already settled.

The worker records the ledger identity inside the custody directory and
holds an exclusive lock on the worker state root. The ledger records the
initial session before registration, so a successor can name it even if
the first reply was lost. On rebind the worker keeps naming its predecessor
until it has saved the new session and updated the attempt records.
It journals each launch before staging and accounts for it during recovery
before checking in. A launch can leave the inventory only after cleanup.
The queue pins the ledger identity at the first start offer and
rejects a replaced ledger under a known machine ID. A worker with a fresh
machine ID has no authority over the old machine's reservations. Inventory
can establish cleanup without reopening the result fence.
The queue accepts exact reports while a ledger-aware worker cannot verify
its ledger identity. It returns unsent grants for placement on healthy peers,
and the worker waits for a complete check-in before replaying a launch.
An extension qualification uses the granted devices. Its runtime records
custody in the attempt directory before starting the check, and a successor
waits for exact exit before replaying or releasing the attempt.
For a qualification predating this journal, recovery uses the legacy Linux
cgroup or the macOS Seatbelt mark and supervisor exit. A stale directory
from before process launch carries no custody. An unmarked tree without a
reliable exit proof keeps its reservation until the operator can establish
host quiescence and preserve the legacy directory outside the active cache.

After the old ID falls silent and a peer has been offered a replacement
for every expired hold, `myce leave` can forget the old inventory. Each
reservation stays associated with its old ID and still requires exact
release if that identity returns. An exact report from a successor can
account for the predecessor's inventory. In shared mode the worker saves
the intended handoff before sending it. A crash or lost reply leaves the
successor able to account for cleanup without reviving a retired session.

Legacy `worker/restart` endings inferred release from a session change.
Their sent grants keep a reservation and their outcome stays fenced. Legacy
`machine/lost` rows without the old reconciliation mark also keep a
reservation. The loader translates a legacy timeout into expiry only when
it can identify the prior charge and prove no newer offer. For
`duplicate_reconciled`, the release bit distinguishes an outstanding
reservation from a completed cleanup. Unsent withdrawals, verified releases,
and accepted outcomes survive reload. Offers from before ledger identities
require an explicit exact report or [verified historical release evidence](../operations.md#reconcile-a-pre-ledger-linux-grant)
once they expire or settle. Session ancestry alone cannot account for an
omitted historical grant.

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
