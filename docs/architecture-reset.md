# Mycelium architecture reset

Design proposal · 17 December 2026

**An agent submits work and gets the result. Mycelium chooses the machines
and keeps filling them while useful work fits.** The agent supplies a
command or a project entry, inputs and any real constraints. It can wait
or receive completion later. Retrying the same submission key returns
the same job. Machine names, card counts for placement, queue internals
and recovery steps stay out of the ordinary request.

## Prove one job journey before dividing the work

1. Submit four different shareable jobs to one two-GPU worker through the
   normal client. Give each a measured peak that allows two per card.
   Require four overlapping running attempts. Check the worker's actual
   device assignments. A plan with four offers is insufficient.
2. Queue a fifth equal job. Release one attempt and require the fifth to
   start while the other three run. Repeat with a real constraint such as
   exclusive access. Check the reason for waiting and the event that
   clears it. A setup permit may stagger starts only during setup.
3. Lose the leader after a grant commits and before its reply arrives.
   Retry the round and restart the worker. Recover the same assignment,
   adopt the process and reject stale attempts' results. Cancel a parent
   during recovery and check that no new child starts. Lose quorum and
   verify that existing work continues while new grants stop.
4. Interrupt an output transfer. Resume it, verify the bytes, then commit
   the manifest reference, outcome and completion intent together. Retry
   delivery with the same identity. Fetch the result through the client.

Run with injected devices on a laptop, then verify real overlap and useful
throughput on qualified hardware. Compare against the existing mixed load
of 2,000 retained and 64 live jobs with concurrent transfers and a held
reader. Require check-in p99 under one second, preserved priority and
production protection, and no increase in avoidable idle capacity.
Count room for another eligible job on an occupied GPU. A busy flag can
hide three missed starts. Verify shared memory, CPU and setup costs too.

## Which decisions need agreement?

The planner ranks feasible work by the placement objective below. The
queue owns grants, stop orders and permission to publish. The worker owns
the machine's resource ledger and process tree. An attempt holds resources
until confirmed release. A model's occupancy follows that lifetime. An
operator's maintenance hold lasts until the operator clears it. Encoding
the former as the latter can strand work after the model exits.

**Experiment under [#2853](https://github.com/1kuna/mycelium/issues/2853).**
Run placement once on the leader. Have voters validate the named base,
custody, capacity and launch guards and apply one ordered set of choices.
Reject a stale base and plan again. Keep the effects that govern later
decisions. Recompute disposable rankings and explanations on demand.
Preserve atomic displacement, majority durability and shared manifest
references. Compare the code removed from replay and planner history
with the code added for validation, encoding and recovery.

In a CPU replay with 256 children sharing a 34 MB manifest, the 767 bytes
of encoded grants and stops lost other committed effects. A 3,340-byte
record reproduced the original state. That exceeds the approved 1,024-byte
descriptor. These are example sizes. The experiment needs a defensible
bound for every supported pass, including large fan-outs. Reject it if
it strands a valid pass, copies shared inputs, duplicates placement policy
or requires another paging protocol. The [existing replication contract](design-queue-consensus.md)
governs releases until the integrated proof passes and a change is approved.

## What the idle machines told us on 15 December at `7cc164d4b`

At 2:31 pm ET on December 15, a read-only `myce status` sample showed
4 running, 44 waiting and 19 paused. Of the 44 queued rows, 26 reported
needing eight cores with four free, ten required exclusive CUDA access,
three awaited a producer and two reported no usable route. Three had other
reasons. One failed qualification appeared alongside missing variants.
`myce health` reported an oldest ready wait over 26 hours and zero hours
classified as a placement defect on every machine over the preceding day.

Those numbers describe the planner's own account. A reason on the preferred
machine says little about the alternatives. An idle XPU cannot run a
CUDA-only command. Equally, the planner could have put portable work on
the CUDA machine earlier and **caused** the shortage. We need to replay
the earlier choice as well as the current wait. The sample establishes
neither how busy the silicon was nor how many jobs could have moved.

For that queue I want an agent to be able to ask, for each idle device,
“Which waiting work could use this now, and what one change would let
more through?” Show the first feasible job in rank order, or the actual
obstacles on that device. Distinguish an untested backend, a measured
shortage, a dependency, a protected start and a scheduling mistake. If
several changes are needed, say so. Never recommend lowering eight to four
from free capacity alone. Measure core use and honor real minimums.

## Why fixes keep colliding

There were 67 first-parent merges from the start of December 14 ET through
the revision above. Only some were fixes. Four sequences explain
why a green fix can be followed immediately by another incident.

| Structural problem | What happened | Missing guarantee |
| --- | --- | --- |
| Two kinds of deletion know too much about each other | Every replicated decision published a generation. Superseded pages accumulated until writes hit the projection's disk budget. Collection landed in [#3444](https://github.com/1kuna/mycelium/pull/3444), was withdrawn in [#3448](https://github.com/1kuna/mycelium/pull/3448) and returned in [#3450](https://github.com/1kuna/mycelium/pull/3450). [#3449](https://github.com/1kuna/mycelium/pull/3449) explains the missing facts. Expiry had removed some migrated attempt slots, then the next pass tried to reconstruct the attempt from them. Cancel could also follow a piece to an expired parent. | Every published intermediate state must be readable by **all** operations. The evidence establishes missing records during expiry and blocked cleanup. It does not establish that collection erased accepted output files. |
| Every caller pays for unrelated work | [#3453](https://github.com/1kuna/mycelium/pull/3453) traced 40–78 second check-ins to cold collection reads and durable writes of disposable planner scratch. [#3455](https://github.com/1kuna/mycelium/pull/3455) reduced syncs and weighted disk traffic. [Publish still calls reclaim](../v7/core/executor.go#L424) while owning the writer turn. [#3454](https://github.com/1kuna/mycelium/issues/3454) reports a stalled upload holding a checkout lock for over nine minutes. | Moving work outside a mutex helps only if the next decision can actually proceed. Separate the wait for durable agreement from waiting for housekeeping or a transfer. |
| Time and repetition stand in for evidence | [#3437](https://github.com/1kuna/mycelium/issues/3437) inventories fixed cutoffs. [#3438](https://github.com/1kuna/mycelium/pull/3438) separated sample freshness from reply latency. [#3439](https://github.com/1kuna/mycelium/pull/3439) removed the default start window. At this revision, background builds were killed after two hours. Commit `29e9514e` fixed isolated volume growth, a different problem from slow verification. | A retry, a stale sample, a full build volume and an invalid lock need different actions. A clock alone cannot tell them apart. |
| The control users need sits at the wrong level | [#3451](https://github.com/1kuna/mycelium/pull/3451) records MY-78. [Rank and displacement](../v7/plan/rank.go#L27) still use project weight. Agents have resorted to pausing other work. Similarly, [reinstall refuses busy hosts](../v7/install/worker_idle.go#L23) even though [binary handoff](../v7/worker/handoff.go) exists. [#3435](https://github.com/1kuna/mycelium/pull/3435) moved qualification off the live queue, while [approval](../scripts/v7-deploy.py#L217) still needs it. | Agents need a job control. Operators need to see which part of an update is pending. A safe refusal to replace a service unit is correct. It shouldn't be the routine route to a new binary. |

The overengineering is in the number of places that can independently
decide to give up, reserve room, or reconstruct partially removed state.
The missing piece is a test of the **whole sequence** under contention,
interruption and retry. Checking a collector on its own would miss cancel
during expiry. Checking a release on an idle host would miss the update
problem.

## The proposed system

Keep one binary and three responsibilities. The queue records promises.
A pure planner proposes where work should go. One worker per machine
executes and reports facts. Preparation, file transfer and updates use
those same responsibilities. They need no separate scheduling authority.

### 1. Queue — agree only on what must survive

Keep the [replicated command contract](design-queue-consensus.md) and
SQLite on each voter. One leader orders changes. Two of three voters
must durably hold the recovery data, then the leader applies before
acknowledging or issuing a start. Preserve membership barriers, verified
snapshots, request-sized replication and deterministic replay. Losing
one voter must preserve the queue. Losing quorum stops new grants.
Running workers keep their work and buffer reports. A second authority
during an outage would make duplicate starts possible.

Persist job intent and key, dependencies, priority, custody, accepted
files and saves, learning totals, release intent and delivery receipts.
Keep large immutable inputs shared by reference. Rebuild estimates,
candidate lists and explanations from facts. A status page can show its
revision and age. An authoritative read still needs a leader barrier.

- **Before the writer turn**, stage bytes, verify content and compute a
  plan on a snapshot. Coalesce changes. Recheck all inputs affecting rank,
  capacity and custody at commit. Discard stale proposals. Keep remote
  calls and bulk reads outside `q.mu` and the writer turn. Required durable
  I/O still costs time. Measure waiting, quorum, apply and sync separately.
- **During the turn**, commit one decision with its receipt. A new round
  may change custody. A retransmission returns the recorded decision.
  Keep bounded streaming for large operations. Give check-ins and releases
  preference before ordering work, never reorder committed commands.
- **Between turns**, give the existing single store owner resumable local
  cleanup work. Remove the call from publication. Schedule it even when
  idle and increase its share as unreclaimed bytes grow. Keep pins and
  recheck reachability before freeing. Budget from free space, worst-case
  pending writes, snapshots and observed reclaim rate. Slow new bulk
  admissions before they consume room needed to finish, release or clean
  up. A physical disk floor still applies. Expose the blocked resource
  and resume on space recovery.

Separate logical expiry from physical reuse. At seven days after finish,
once release, deletion receipts and live references permit it, atomically
detach the expired record from live lookups and save a cleanup cursor
with everything required to finish. A family still needed by a piece
stays reachable. Fold observations once, keyed by accepted transition.
A crash leaves either a readable record or a resumable deletion. Local
collection only recovers unreachable bytes. Finished files have their
own three-day lifetime and live-reference protection.

Keep the paged representation for now. It solves real fan-out, recovery
and memory problems. Replacing it with one giant SQL transaction would
restore unbounded work under the writer. Revisit the format only if a
measured retention cycle still cannot keep up after removing housekeeping
from publication.

### 2. Planner — one order, one fit calculation, one explanation

Keep [Plan(snapshot)](../v7/plan/plan.go) and the [placement objective](design-proposal.md#how-the-queue-decides).
Use the same result for launch, preparation, moves, status and health.

**Proposed interpretation of MY-78.** Add `--priority urgent|normal|low`
to submission and allow the owner to change it on a live job. Existing
jobs default to normal. Production stays protected, then interactive
serving, then ordinary work. Within each group, priority wins across
projects. Ordinary class labels describe work and constraints. They
cannot bury an urgent test behind a low experiment. Equal priority uses
recent fair share across projects, then ready downstream stages within
a project, real deadlines, age and stable ID. Pieces inherit their
parent's priority. Reprioritizing changes the next plan, without changing
the submission key or duplicating work.

This replaces the older project-weight ordering in MY-68. Move any
intended preference to the affected jobs explicitly at cutover. Keep
authorization, lending and production eligibility separate. Urgent
cannot confer production privileges. Low means the work can yield on
demand. Require a tested save or explicit restart permission for it.
Explain that choice at submission. Equal-priority fairness alone never
interrupts running work.

For each ready job in order:

1. Enumerate every qualified variant on every lent machine. Check parity,
   restore compatibility, actual cores, storage, device sharing and
   measured peaks. Count unified RAM once. Keep owner reserves. Pack
   models on one card and batch shared requests. Shard only when one
   card cannot fit and the command supports it. CPU needs explicit opt-in
   for GPU work.
2. Compare time to an **accepted result**, including queue, transfer,
   setup, compute and any move. Preserve scarce routes for jobs with
   fewer options when estimates overlap. A portable job goes to the
   free XPU if that frees the only CUDA route at comparable cost. Wait for
   a faster route only with evidence it clears the relevant backlog sooner
   and a specific start to recheck. Unknown speeds favor trying a legal fit.
3. Protect only the resources the higher job will need. Fill disjoint
   room now. Borrow overlapping room only if work can finish or yield in
   time. Reclaim low work as soon as needed, preserve interactive stop
   grace, and move portable resumable work when that opens a scarce route.
   Charge the old reservation until release is proven. Use the same rank
   comparison for all of these choices, including build and I/O priority.
4. Return the chosen action or one reason with owner, next action and
   clearing event. Derive per-device alternatives from the same pass.
   Recheck when the evidence changes. A missed prediction triggers a
   fresh comparison and updates the estimate.

The independence check belongs in replay. On small snapshots enumerate
legal assignments, including swaps, and compare the planner against the
best rank-preserving fill. This catches blind spots in its own idle report
without putting a combinatorial search on every live check-in.

### 3. Worker — own the process until release

Keep native execution, kernel credential isolation, device supervision,
the durable launch journal and [check-in handoff](../v7/worker/handoff.go).
One committed attempt names the job or piece, session, devices and attempt
identity. Journal before launch, recheck mutable safety conditions locally,
then report started, saved, finished and released against that identity.
After restart reconcile the journal with actual process trees and the
queue before admitting another launch. Fence stale results and saves.
Silence means uncertain custody. Use measured contact evidence and the
[custody protocol](v7/custody-model.md) for loss and recovery. A delayed
reply alone grants nobody permission to start a second copy.

At submit, report all knowable errors together. At launch, refresh a
suspect reading. Wait on a real shortage. Retry transient infrastructure
work on changed evidence, keeping its ID. Surface repeated lack of
progress with the last successful step and responsible operator.
Fail a proven owner error once with the fix. Preserve explicit deadlines
and cancellation. Commit terminal state and completion intent together,
retry delivery with one stable delivery ID and deduplicate at the receiver.
Moves and retries send no terminal wake.

### 4. Environments and files — prepare once, pay for actual resources

One adapter describes commands, variants, frozen dependencies, inputs,
checks and outputs. Keep the existing environment builders, including
npm, and the same [agent workflow](../skills/mycelium/SKILL.md). An
extension is another adapter entry. The queue can place only variants
the author supports. Give the author missing-target evidence.

Use one preparation record per compatible recipe, target, trust boundary
and machine. All interested jobs share its progress and highest current
rank. Keep private and attempt-only builds isolated. A warm image is a
verified input to preparation. Both advance preparation and immediate
launch enter the same [prepare operation](../v7/worker/attempt.go#L492).

- Charge downloads, unpacked bytes, temporary build growth, verification
  and final publication against the worker's storage reservation. Reclaim
  unused cache first. Grow from actual usage within headroom. Report
  download, install, verify and device check separately. Measure bytes,
  process activity and last completed step to diagnose slow checks.
- Hold CPU, RAM and disk during installation. Charge a device only for
  a step that uses it. Reuse verified immutable content and qualification
  only while lock, platform, driver, checks and trust still match. Recheck
  mutable launch prerequisites. A failed variant leaves other qualified
  variants eligible.
- Drop the invented build timeout and retry count as verdicts. Preserve
  explicit absolute deadlines and the existing relative-window pause for
  evidenced required installation. A silent installer needs diagnosis
  and proven cleanup before releasing its resources. Keep owner-set
  policies visible.

Stage digest-verified bytes locally from an approved nearby copy. Keep
redundancy, background repair on awake storage nodes, accepted checkpoint
generations and verified result fetch. Keep file bytes outside consensus.
Use measured disk pressure to yield speculative transfers and builds to
queue commits and host services. Pace dirty writes at source and retain
relative I/O weights. A fixed bandwidth cap can leave a large write
backlog blocking a shared filesystem journal. Protect the service while
continuing to lend the machine's GPUs.

### 5. Install and update — one desired release, explicit pending work

Keep one-command join, signed artifacts and the [release driver](../scripts/v7-deploy.py).
Initial install establishes identity, permissions and service configuration.
Routine update changes the executable. Compare installed configuration
with desired configuration and report differences separately.

1. Build and qualify the exact revision using CI and native platform
   evidence independent of queue availability. Publish immutable signed
   artifacts. A healthy authority records one approved target. If it is
   down, report where approval stopped and use the [recovery runbook](operations.md)
   to restore authority before approval.
2. Update the queue first, preserving quorum and transferring leadership
   as needed. Workers verify and stage their own artifact, hand off
   between launches, reconcile active attempts and report the running
   digest. Repeating the command resumes the same target. Returning
   machines converge on check-in.
3. Apply safe service changes in place where supported. For a change
   requiring a stopped worker, record the exact pending diff, arrange a
   safe maintenance opening with production coverage, and apply when
   custody clears. Keep the busy guard. Never interrupt production for
   routine convergence. Show binary and service status separately,
   including offline members. A partial rollout stays visible.

Keep previous-release interoperability only for rolling fleet upgrades.
A failed verification leaves the running executable in charge. Stop an
unhealthy rollout, preserve custody and follow the operator's recovery
procedure. Keep one runtime and fix forward. Agent-facing commands and
the embedded skill can switch together.

## What the release review caught

At `4c51102d6` the new first-save rule could interrupt a healthy save
before its first visible write. An older worker could read the same
instruction as a hard deadline. A transient launch refusal could leave
the only eligible machine excluded until its session or software changed.
All three passed the checks for their individual changes.

For each decision, trace one job from submission through recovery. Ask
who knows the fact, who acts on it, and what code can now be deleted.

| Decision | Owner and simplification | Sequence to prove |
| --- | --- | --- |
| Can work start here? | The planner charges a start and reverses a preview. A caller should never have to restore a forgotten permit. Delivery rechecks against fresh facts. | Try a placement, reject it to protect earlier work, then offer the next job. Compare every remaining resource and grant with a run that skipped the rejected offer. |
| Can a build use this disk? | The worker measures the volume and enforces the reservation at write time. The planner accounts for promised bytes once. Remove independent guesses about recovery. | Fill the cache volume, free space on a different volume, then free the cache. Withdraw an optional build during recovery and verify the foreground job can start. |
| Did launch fail? | The worker reports whether a process could own the attempt. Once absence is certain, a transient refusal can influence route preference without permanently excluding it. | Refuse a start, try another executable, then recover on the original machine without restarting. Repeat with an alternative machine and with a lost launch reply. Only one process may own the attempt. |
| Can a save be stopped? | The queue knows whether another job needs the room. The worker knows about the running process and its files. A quiet interval alone establishes neither failure nor exit. | Delay the first write, hash, flush, and finish while another job waits. Repeat across worker versions and a lost reply. Verify the saved result and the exact release before reuse. |

Measure the reduction by listing the decisions, stored fields and code
paths removed, alongside the net production code change. Keep the tests
that demonstrate each promise through the public entry point. A shared
helper that leaves every caller making its own decision buys little.

## Ship in this order

Each row is independently releasable. Keep the current authority and data
in place. For a changed replicated command, first deploy readers to all
voters, then activate the new encoding at an agreed log position. Prove
restart and snapshot restore across that boundary before retiring the
old reader. No permanent second writer or live shadow grants.

| Step | Ship and remove | Proof before proceeding |
| --- | --- | --- |
| 1. Capture the failure sequence | Record decision wait, sync, apply, cleanup, check-in round and resource evidence by revision. Use existing replay and fake-clock tools. Keep private traces local and use reduced anonymous fixtures in CI. | Reproduce slow disk plus a lost reply, expiry interrupted at every step plus cancel, and portable work blocking a scarce route. Record current outcomes and latency distributions before changes. |
| 2. Shorten the writer turn | Move local collection to separately scheduled turns on the same store owner. Remove publish-time collection. Independently narrow the submit lock to local key and receipt updates, with atomic same-key reconciliation. | Under simultaneous staging, cold reads and sustained writes, check-ins advance, reclamation catches up, and two submits survive a stalled upload with one job per key. Compare against step 1. |
| 3. Make expiry restartable by construction | Replace partial live-row teardown with atomic detachment and resumable cleanup. Finish existing partial deletions using their surviving control facts before retiring that path. | Interrupt every boundary, change leader, restore a snapshot, cancel a family and retry a completion. Verify every live reference, accepted digest, release and learning total. Age through repeated retention cycles and show reusable space stabilizes under steady input. |
| 4. Make updates repeatable under load | Separate binary convergence from pending service work. Remove reinstall from routine upgrade instructions. | Update a busy worker, lose a reply, retry approval, reconnect an offline worker and reject a bad signature. Same running process, one accepted result, accurate pending unit state and healthy quorum. |
| 5. Give jobs their place | Replay the proposed order, then switch submit, reprioritize, planning, preemption, health and skill together. Delete project-weight priority and independent displacement rules. | An urgent job overtakes low work across projects. Disjoint work continues. Replay real snapshots and swaps with no rank, memory or production violations and at least today's fill (MY-71). Verify full interactive grace. |
| 6. Unify preparation and failure handling | Route warm and cold setup through the same resource accounting. Remove duplicated checks on unchanged immutable content and retire each arbitrary failure rule in #3437 as its evidence-based replacement lands. | Slow valid build, full volume, changed driver, broken lock, delayed sample and interrupted upload each take the intended path. Other work uses the free GPU. One actionable wake for a terminal error. |

The projection's WAL still uses SQLite automatic passive checkpointing.
A released SQL snapshot lets a serving commit backfill and recycle
frames. Application generation pins normally span separate bounded SQL
read steps, so retaining an application generation does not by itself
hold a long SQL snapshot. The 1,024-frame checkpoint trigger, 8 MiB journal size target after reset
and 16 MiB disk reserve guide normal sizing. A held SQL snapshot can prevent recycling, and a background
checkpointer can keep up in frames without catching the tip under sustained
commits. A hard bound at the writer would need backpressure or a change in
where durable writes land. Mandatory sync still depends on device latency,
and WAL size remains conditional on checkpoint progress.

Use focused laptop regressions on each change, the release batch suite
and required independent review for custody, data and concurrency.
Verify the shipped revision against normal CLI and worker entry points.
Keep tests for observed failures. Delete superseded implementations and
their internal-only tests when the replacement covers the behavior.

## How to tell whether this worked

Baseline the following before step 2. Compare weekly and per release at
similar offered load, job mix and lent capacity. Use folded counters for
longer trends within the retention ruling.

| Question | Evidence |
| --- | --- |
| Are fixes staying fixed? | Count repeats by violated guarantee, emergency reverts and follow-up fixes per release. Target zero repeat incidents, lost accepted results, duplicate launches and duplicate logical completions. Count outages even when telemetry is missing. |
| Can the queue keep up? | Track check-in and submit p50/p99 and longest wait by phase, worker losses caused by queue delay, oldest cleanup work, live versus reusable bytes and disk pressure. Under sustained comparable load, backlog drains, bytes plateau across retention cycles and housekeeping causes zero false losses. |
| Are we using the fleet? | Track MY-52's idle device-hours with runnable work waiting (toward zero), unjustified pins (zero), and non-production GPU busy share (rising). Measure actual device activity beside reservations. Separate missing variants and true shortages. Report oldest ready wait, urgent time to start, moves and lost compute so churn cannot masquerade as utilization. |
| Are agents and updates simpler? | Count manual cross-project pauses, repeat builds of unchanged verified recipes, terminal failures caused by internal cutoffs, routine reinstalls, interrupted attempts and pending service changes by age. Expect zero manual priority workarounds and zero routine update interruptions. Check fresh running versions after every rollout. |

A faster check-in bought by starving cleanup fails the test. So does a
busier GPU bought by delaying production or restarting the same work.
Call the reset successful when the incident replays stay clean across
releases **and** live traffic shows the same improvement through repeated
expiry cycles.
