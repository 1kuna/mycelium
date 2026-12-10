# Mycelium v3: product spec

This is the approved design. It says what Mycelium does. [Decisions](DECISIONS.md)
holds the maintainer's rulings by MY number. How each behaviour is carried out
lives in the guides and the [operations runbook](operations.md) linked from each
section, and in the code and tests. Laptop tests establish behaviour; native
qualification and deployment need their own evidence (MY-10).

**The rule above all others: every feature is easy to use and easy to test on a
laptop with no GPU.** A feature that can't meet that bar waits. v1 tried to do
too much at once, was too heavy to run and too hard to test; v3 exists because
of that.

## What it is

One open, general-purpose cluster for any project and any kind of compute
(MY-11, MY-52). Agents submit jobs; Mycelium keeps them running on the machine
that makes the most sense and returns the results to whoever submitted them. It
creates no work of its own. No machine sits idle because its "own" project is
quiet. Nothing in it is specific to one deployment: production windows, host
roles and project holds live in the queue's own policy database, never in code
(MY-01, MY-29).

One mycelium is the cluster; a **hypha** is one machine, with its CPU, RAM and
accelerators as components (MY-06).

| Part | Where it runs | What it does |
|---|---|---|
| Queue | One always-on machine | Holds jobs in one SQLite file, decides what runs where, serves a small HTTP API and one web status page. |
| Worker | Every participating machine | One process per machine. Reports inventory, runs exact attempts, sends logs and results. |
| `myce` | Anywhere | `join`, `leave`, `run`, `status`, `wait`, `result`, `cancel`; operator tools under `myce host`. |

## Product decisions

1. **CPU and accelerator work share one queue.** Applications keep their own
   file watching, submission and publication.
2. **The queue owns GPU work.** Apps submit commands rather than keeping their
   own GPU processes between jobs. A model server runs as a native sidecar of
   the job that uses it ([services](services.md)).
3. **Progress can move.** A job that saves progress continues on another
   compatible machine from its last accepted save. Results are attempt-specific,
   so stale executions are rejected, and output writes must be safe to repeat.
4. **One local network, one queue authority.** No peer network or replicated
   registry. The approved [shared-queue design](design-queue-beyond-one-host.md)
   (MY-40) moves that authority to a NAS database with a renewable coordinator
   turn; until its stage 3 cutover the single SQLite queue is authoritative.
5. **One machine is one hypha.** One worker owns the machine and shares its CPU
   and RAM once ([one machine, one worker](#one-machine-one-worker)).
6. **Plain native commands.** Native processes, environments and sidecars are
   the one runtime. Docker is not required. Managed Docker input receives the
   generic unknown-field error (MY-13, MY-49).
7. **One version of each feature** (MY-64). Duplicate ways of doing the same
   thing are removed; the web status page and npm environments stay.
8. **One binary.** The queue survives restart with queued and running batch jobs
   intact; workers wait and reconnect.

All machines are on one local network. Workers use a configured queue address or
authenticated joining; discovery finds addresses but grants no trust. Job data
stays on the fleet's own machines.

## Jobs

A job is a plain command, an entry in the project's instruction file, or a
qualified extension. Start with [START-HERE](START-HERE.md); the
[jobs guide](jobs.md) lists every field and command.

- **Needs, not hosts.** A job states the CPU, memory and accelerator it needs and
  which software variants exist, never which machine to use. It names a host or
  platform only for a hard requirement, as one reasoned `advanced.pin`
  (MY-27, MY-31, MY-69). Pins are an optional,
  situational feature.
- **A few up-front fields, the rest advanced.** Everything else sits under
  `advanced`, where Mycelium picks defaults that change only when needed (MY-54).
- **No GPU-to-CPU fallback** unless the job opts in explicitly (MY-54).
  Unsupported hardware is reported, never silently replaced.
- **Classes.** `production` work is never stopped for a lower class and can stop
  `experiment` work, the default. `interactive` lets serving jobs make room
  ahead of other non-production work. A batch job that needs an interactive
  resident's room earns a protected turn after sustained contention.
  [MY-76](DECISIONS.md#my-76) · [v7 scheduling model](v7/scheduling-model.md)
- **Results.** Only outputs from an attempt that passed its checks become the
  result. `myce result` verifies each file's size and SHA-256 as it downloads.
- **Saving progress.** The queue gives each attempt `MYCE_CHECKPOINT_DIR`. A job
  that saves through the [checkpoint helper](files.md#resumable-jobs) can move and
  loses at most one save interval. Agents are told to save progress and told the
  restart risk if they don't (MY-56).

### Submission identity and cancellation

- A submission may carry a `submission_key`, unique within its project. The
  queue persists key, spec and job ID before replying. Repeating an identical
  request returns the same job, even a finished one, and never reruns it; a
  different spec under the same key is refused with HTTP 409.
- Cancel by ID or by key. Cancellation is idempotent and returns
  `will_not_run: true` once committed. `release` stays `pending` until every
  known attempt of the job is proven released, then becomes `confirmed`;
  `not_applicable` means it never ran. Cancelling a key the queue has never seen
  reserves it as cancelled.
- Cancelling a fan-out parent aborts every piece and registered dependent;
  callers cancel the parent once.
- Nothing promises exactly-once external effects.

## How the queue decides

When a worker asks for work, the queue considers only jobs that fit that
machine's free memory, devices and policy, then picks:

1. the highest owner tier (production first, then interactive, then the configured tiers);
2. within the tier, the project with the higher policy weight (MY-68, MY-70),
   then the project furthest below its fair share of recent use (24-hour
   half-life);
3. within the project, work whose earlier stages are complete before new root
   work, and a loaded or cached model before a cold one;
4. then the earliest deadline and the longest wait.

A head keeps the room it needs. Eligible backfill uses disjoint room, finishes
within the fence, or yields when the head can start. Within a tier, fairness orders admission, and project weight (MY-68) can
also interrupt: a higher-weight project's job that has waited at least one
production start window, and at least what the move costs, moves lower-weight
resumable work through the ordinary move path. Work that can't save is never
stopped for it.

- **Least valuable machine that fits** (MY-18). Among eligible machines, rare
  capability (large accelerator memory, a unique accelerator) is kept free for
  work only it can do. An idle scarce machine still runs work when cheaper ones
  are busy.
- **Production priority covers only what production needs** (MY-50, MY-30).
  On a GPU host it claims the devices and memory it needs, never the whole
  machine; the host's other CPU and memory keep serving other work. No machine
  is hard-reserved, and there is no idle production cooldown.
- **Making room** (MY-56). When higher-tier work needs capacity, the queue
  pauses or moves lower-tier work on one chosen host, preferring idle capacity
  anywhere. Saving jobs move from their last save; non-saving lower-tier work
  may restart from scratch. Production waits for exact release, never for
  elapsed time. Planned stops spend no retries.
- **Data stays where the project allows.** A project machine allow-list applies
  at every priority.

The [scheduling guide](scheduling.md) covers the priority policy and API.

### Scarce-host yield

When ready work has a hard requirement that exactly one physical machine can
meet, portable work already running there moves to another qualified machine
through the ordinary move path (MY-18, MY-26). Only saving work with verified
progress, or experiments explicitly marked disposable, can yield; production
never yields to non-production. A save is only resumed on platforms its author
declared and tested in `resume_compatibility`.

### Never stuck: one estimate, one objective
<a id="measured-work-and-completion-aware-placement"></a>

Design for [#2847](https://github.com/1kuna/mycelium/issues/2847); an agent
design, not a ruling. The maintainer's goal (2026-12-08): no work gets stuck,
and the fleet's machines are used as intelligently as possible, starting simple
and learning what works on this fleet.

Mycelium is a cluster batch scheduler in the Borg and Slurm mould, not a request
load balancer: long, stateful, checkpointed jobs on a handful of unlike machines.
The planner already has that shape. One pass weighs every ready job against
every machine, waiting heads fence their room, shorter work backfills, and
preemption moves saving work. What it lacks is one model of what each choice
costs, so it grew a rule per incident instead: timers, back-offs, exclusions
and tie-breaks. Three things replace them.

**1. Nothing waits without an owner.** Every job that isn't running has one
reason with a code, an owner (you, the machine's owner, the operator, the policy
owner or Mycelium) and a clearing condition. Every resource withheld from
waiting work names its holder the same way: a live attempt, a fence for a named
head, or a paused job and its owner.

- A Mycelium-owned reason also carries `by`, the time it should have cleared,
  derived from measurements: a release grace, the next check-in, a build's
  expected time, a head's expected start. A reason Mycelium can't bound isn't
  allowed. It is either a constraint someone else owns, with their next action,
  or a defect.
- A job says "can't run anywhere" only when every machine rules it out.
  Otherwise its reason is the one on the machine where it is nearest to starting.
- **Idle while waiting is a defect.** A slot (a card or a CPU pool) that has room
  while a ready job that could use it doesn't start there counts as
  idle-while-waiting under the blocking rule's code. That time is legitimate only
  under a reason another owner holds, or a Mycelium reason still inside its `by`.
  Everything else is a defect. Status shows it live as MY-52's first number, with
  the rule named. A defect that survives a pass after the machine's next fresh
  check-in raises a health alert.

**2. One estimate per (work, variant, machine).** This generalizes the last
comparable duration and memory peak. *Work* is the existing work-observation
identity (command, entry or extension digest), *variant* is the target and its
card count, and *machine* is the host.

| Term | Learned from | With no history |
|---|---|---|
| Duration: decayed mean and spread | accepted attempts' run time | unknown |
| Peak RAM and card memory | memory v2's rule, unchanged and computed where it is today (MY-60) | the first-run floor |
| Success: accepted ÷ finished | attempts that ended for a job or machine cause | 1 |
| Setup: build, qualification, staging | measured build seconds per recipe and machine; uncached input bytes over the machine's measured staging rate | zero when prepared, else unknown |
| Confidence | effective sample count per term | zero |

- With one sample, a term's spread is taken as the sample itself.
- A missing key falls back to the same work and variant on the same platform
  (OS, architecture, backend, memory layout), then for memory only to the family
  (R6), then to nothing. A job's own attempts outrank its kind's.
- Decay lets estimates follow new drivers and data. A hardware or driver
  fingerprint change resets that machine's setup term.
- No benchmark, sweep, probe or forecast feeds it (MY-49). Duration and peaks
  come only from accepted attempts. Success also has to count failures, so it
  counts every attempt with an attributed job or machine cause. Planned stops
  and cancellations teach it nothing.

**3. One placement objective.** Rank stays a hard order, not a weight: heads are
taken by tier, project weight, fair share and age, as now (MY-70). Within that
order, each head takes the route with the least expected time to an accepted
result:

`T(job, route) = wait + setup + duration ÷ success`

Here `wait` is zero for a route that fits now; otherwise it is the earliest
start the fence already computes.

- **Ties keep today's order.** Two routes whose `T` differ by less than their
  combined spread tie. Today's order then decides: fewer jobs whose only
  opening is there, the least scarce machine (MY-18), CPU work off card
  machines, a warm cache, an existing environment, the smaller machine, then
  the ID. With no history every spread is unbounded, so the objective is exactly
  today's order. It departs from that order only where the evidence is clear.
- **A slower machine takes the job** unless faster routes are expected to finish
  it, and the comparable backlog behind it, first. In that case the job waits as
  `faster_elsewhere`, bounded by that start. This is today's tail rule, applied
  to every kind of work.
- **Backfill.** Lower-ranked work may start past a head's fence when the upper
  bound of its duration ends before the head's start, or when it leaves the
  head's room free. Work with an unknown duration backfills by room only, as now.
- **A failed route stays a route.** Its lower success makes it costlier, so the
  job tries elsewhere first, and returns when that route is the best or the
  only one. A job stops trying only through its retry budget or `give_up_at`,
  which is a clearing condition, not a wait.
- **Preemption and moves keep their rules** (MY-26, MY-30, MY-56, MY-70) and are
  costed with the same estimates: a move costs the measured save plus setup at
  the destination.

**What it replaces.** This inventory covers `internal/placement` and the
queue's hold and admission code in r6.77.

| Rule today | Where | Verdict |
|---|---|---|
| Tier, project weight, fair share, age; within a project, finished stages first, then deadline, front, age | `next`, `compareQueueOrder` | Stays: rank order (MY-68, MY-70) |
| Route preferences: measured faster, warm inputs, no preparation, fewer cards, prepared variant | `better`, `variantBefore` | Subsumed by `T`; kept as the tie order |
| Openings and static scarcity | `better`, `scarcities` | Stays as the tie order (MY-18) |
| Completion-aware tail idle | `completion_placement.go` | Subsumed: `faster_elsewhere` |
| Host cooldowns after a command exit, startup device OOM, checkpoint or staging interruption or shared-host stop, doubling on each repeat | `host_avoidance.go`, `AvoidUntil` | Deleted: success and measured room decide |
| A job that faulted a card is barred from that host for good | `deviceFaultHostExcluded` | Deleted: success decides. The card itself stays out through the off-limits switch and its probe |
| Production preemption back-off | `production_admission.go` | Deleted: folds into the one guard below |
| Stay off a host while a production stage there is pending; "waiting for production to finish starting" | `productionGapReason`, `production_admission` hold | Subsumed: the pending stage is a head and its claim fences the room |
| A mover stays off the machine it left | `Yield` in `fit` | Subsumed: the demand's claim keeps that room |
| Rank-reclaim guard (fixed 30 minutes to 2 hours), two-stop run window, production repeated-stop protection | `fences.go`, [Moving work](#moving-work) | Merged into one guard: after two planned stops, a job runs for at least its measured move cost before another priority stop |
| Transient build retry timer | `waiting_for_builder` | Deleted: the build route's success. A deterministic failure stays "needs you" |
| One build per worker | `build_turn` | Deleted: a build charges the cores, memory and disk it's measured to use |
| Device setup waits for all accelerator work on the worker | `build` | Deleted: setup holds only its card, unless its recipe asks for the host (#2832) |
| Qualification kept as a stored record | extension reports | Derived from the environment being present, the fingerprint matching and the check passing. A missing part is preparation Mycelium owns, costed in setup, never a hold |
| Per-cache size caps; paused jobs pinning cache entries | caches | Deleted by #2845: caches share the volume, and paused work alone does not hold a cache entry |
| Reservations | `reservation.go` | Deleted: `advanced.exclusive` ([MY-69](DECISIONS.md#my-69), item 13) |
| Memory, card, core, slot and disk-floor room; pool custody while a size is unknown; memory stops | `room`, `stops.go` | Hard: measured physical limits (MY-34, MY-59, MY-60). Custody clears with the first accepted run |
| Pin, target, isolation, backend, variant, environment, host requirement, parity, capability | `views`, `viewBar` | Hard: the job's own needs (MY-19, MY-23, MY-27, MY-51, MY-54) |
| Project limits and fan-out caps | `ProjectHold`, `fanOutCapHold` | Hard: owner or consumer policy, cleared when a run finishes |
| Machine or card off, maintenance, silent machine, shared-host owner pressure | `fit`, `viewBar` | Hard: another owner's, or bounded by the loss allowance and fresh readings (MY-62, MY-65) |
| Attempt release, startup release, launch refused, no fresh memory reading, one offer per check-in | `placementBar`, `viewBar`, `room` | Hard: safety under uncertainty, each bounded by a release or a fresh reading |
| Checkpoint target, checkpoint and storage roots, file-store room | adapter | Hard: correctness and the storage owner. "Can't run anywhere" once no such target remains |

Checked against the stuck cases of 2026-12-07 (#2829, #2832, #2843):

- **"Can't run anywhere" scoped to the wrong machine** while the job's earlier
  attempts ran on a capable one: the invariant forbids it, because one machine's
  reason isn't "can't run".
- **Memory and storage cooldowns that doubled** to 85 minutes and 30 hours on
  the only capable host: no timers remain. Success and measured room decide, and
  an idle slot behind a cooldown would have shown as a defect at once.
- **A fixed cache cap refusing a 71 GB build** with 150 GB free, and **weeks-old
  paused jobs pinning cache**: the disk floor governs admission across the volume (#2845). A
  withheld resource must name its holder, so a paused pin shows up as one.
- **A qualification still marked current after its environment was evicted**:
  qualification is derived, so eviction turns it into costed preparation.
- **Device setup waiting for the whole host** while its card was idle: setup
  holds only its card.

**Implementation split.** All of this is built at once, in four slices. A
lands first and is small. B, C and D then run in parallel, and no two slices
share a file. Before C starts, #2846 merges as the base and the
t3/2829-general-placement loop stops; C owns its planner and adapter area from
then on. Memory sizing (MY-60) is out of scope: the planner's expected peak
stays where it is, and the estimate carries only duration, success and setup.

- **A. The shared types, the invariant and the live metric.**
  - *Owns:* `internal/placement/plan.go`, `properties_test.go`, a new
    `invariant.go`; in `internal/myce`, `hold_catalog.go`, `placement_wait.go`
    and the idle files (`idle_slots.go`, `idle_slot_report.go`,
    `idle_history.go`, `efficiency_utilization.go`); `docs/status.md`;
    `skills/mycelium/SKILL.md`.
  - *Shared interface, created here and then handed over:* `Reason` gains
    `Owner`, `Clears` and `By`. A new `internal/placement/estimate.go` holds
    `Estimate{Duration, Spread, Setup time.Duration; Success, Samples float64}`.
    `Job` gains one field, `Estimates` keyed by machine; after that, C owns
    `facts.go`. A new `internal/myce/estimate.go` holds
    `func (q *Queue) estimate(j *Job, m *Machine) placement.Estimate`, which
    returns today's values (last accepted duration, measured build seconds,
    success 1); after that, B owns it.
  - *Replaces:* the hold catalog's separate owner table, now folded into
    `Reason`, and the idle ledger's cause list, now the blocking code plus
    legitimate or defect. It also adds the invariant check on each pass and the
    defect alert.
  - *Check:* a placement property test that every waiting job has an owner, a
    clearing condition and, for Mycelium, `by`, and says "can't run anywhere"
    only when every machine rules it out. Release replay: offers identical to
    deployed, with the 2026-12-07 cooldown and cache cases listed as defects.
- **B. Learned estimates and the timed replay.**
  - *Owns:* `internal/myce/estimate.go`, `work_history.go`,
    `attempt_history.go`; `scripts/release-replay.go.txt`,
    `gate-release-perf.py`, `test-gate-release-perf.py`; the replay section of
    `docs/development.md`.
  - *Replaces:* the last accepted duration with a decayed mean and spread, plus
    success counts and setup (build seconds and staging rate), all from
    attempts as specified above. It also replaces the gate's exact-offer failure
    with MY-71's checks and the timed numbers.
  - *Check:* fake-clock unit tests that the estimate converges, that planned
    stops and cancellations don't count, and that a fingerprint change resets
    setup. Replay: the timed leg reports idle-while-waiting, completion time and
    estimate error for deployed and candidate.
- **C. The objective.**
  - *Owns:* `internal/placement` apart from A's files, so `place.go`,
    `fences.go`, `room.go`, `stops.go`, `facts.go`, `testdata` and their tests;
    in `internal/myce`, `placement_adapter.go`, `host_avoidance.go`,
    `production_admission.go`, `production_hold.go` and
    `completion_placement.go`.
  - *Replaces:* every table row marked deleted or subsumed outside caches,
    reservations and qualification. That means the cooldowns and `AvoidUntil`,
    the production back-off, gap and admission hold, `Yield`,
    `completion_placement.go`, the three guards (now one), `build_turn`, and the
    host-wide device-setup check in `build`. The device-fault bar's call site
    goes too; its function in `device_fault.go` follows once #2835 merges. C
    adds `T` with the spread tie, `faster_elsewhere`, the backfill upper bound,
    and the adapter filling `Estimates` from `q.estimate`.
  - *Check:* extended `TestScenario` placement and rank paths. A job that failed
    on one machine runs on another, and with no timer reruns on the same machine
    when it's the only one. The tail case and the backfill bound are covered.
    Replay: defect hours about zero and no higher than deployed, completion time
    no worse, and MY-71's checks pass.
- **D. Preparation and qualification as ordinary work (#2832).** These are
  Mycelium-owned waits that must clear themselves. D starts now. It stays out
  of storage and cache eviction, which #2845 owns.
  - *Owns:* in `internal/myce`, `extension_qualification.go`,
    `extension_local.go`, `host_launch.go` and `worker_preparation.go`.
    `environment_failure.go` joins once #2845 merges, because #2845 changes one
    line there.
  - *Replaces:* the stored qualification, now derived. After a fingerprint
    change, setup and check run on demand, with the fingerprint's components
    recorded (#2832). The transient build retry timer goes, so the planner
    retries by success. The worker launch gate's worker-wide accelerator check
    becomes the card only, unless the recipe asks for the host.
  - *Check:* fake-runtime scenarios. A fingerprint change requalifies with no
    command, and status names the changed component. An evicted environment
    becomes preparation, not a hold. With C, a setup runs on an idle card beside
    sibling-card work. Replay: no preparation reason outlives its `by`.

**How improvement is measured.** Today the release replay replays one snapshot
for seconds and fails when a deployed offer disappears, arrives later or moves,
which would block every learned improvement. Under MY-71, slice B changes it:

- **Timed leg.** Take two private backups a day apart. Starting from the first,
  simulate the day on a fake clock. Submissions arrive at their recorded times.
  An attempt lasts its recorded duration where it really ran on that machine;
  elsewhere it lasts the estimate, so counterfactual routes are modelled, not
  observed. Deployed and candidate face the same durations.
- **Numbers.** Idle-while-waiting slot-hours, split into legitimate and defect,
  with the top codes. Queue completion time: when every job queued or submitted
  in the window has an accepted result. The estimates' mean error against the
  attempts accepted in the window.
- **Pass.** Defect hours are about zero and no higher than deployed, completion
  time is no worse, and MY-71's rank, memory and production checks hold. A
  changed offer is reported, not failed.
- Live, the same split is MY-52's first number in status. See
  [accepted work measurements](status.md#execution-elapsed-time-last-accepted-duration-and-application-progress).

## Moving work

Every planned interruption takes the same path: owner return, sleep, leave,
preemption, scarce-host yield, shared-host pressure, upgrade drains and explicit
critical maintenance.

- A saving job is asked to save and exit. Its grace is its own measured save
  time. The worker allows a control window to reach the payload's safe boundary
  and observe the previous save's acknowledgement. A local-file attempt with no
  timing sample gets a default sized for a large first save, then is killed and
  resumes from its last accepted save; XPU attempts stay cooperative. The worker publishes the final save
  after the process exits, and the next machine resumes from the newest accepted
  save.
- Non-saving CPU work stops at once and restarts elsewhere.
- The job keeps its ID and key and spends no infrastructure retry or loss. After
  two planned displacements it gets a minimum run window before another
  priority stop.
- A completion seen before the stop wins over the stop; cancellation wins over
  both. Elapsed time never proves release: capacity is reused only after exact
  cleanup.

**On a personal machine, owner return freezes instead** (MY-65). The job's
process group is frozen at once and the owner gets the machine back. If the owner
steps away within their usual pause the job simply continues. If they stay, a
saving job thaws at background priority, saves and moves; a job that can't save
stays frozen until the owner leaves. When macOS announces sleep, the job resumes
elsewhere from its last accepted save straight away.

## Machines joining, leaving and loss

**Joining.** `myce invite` on any fleet machine prints one line; pasting it on a
new machine installs a verified worker and waits until the fleet sees it (MY-08).
A battery or laptop chassis makes it a personal machine automatically, and a
personal machine joins without a NAS, using the queue's verified file transport. See
[onboarding](operations.md#4-add-each-other-machine).

**Lending.** A personal machine lends while its owner is away, it is on external
power and it is cool; a plugged-in lending Mac stays awake (MY-65). While lending
it offers what is actually free, with no authored budget (MY-63). A dedicated
machine lends whenever it is up.

**Leaving.** `myce leave` stops new work at once and moves running work through
the [move path](#moving-work). For work that can't save, it asks whether to wait
or to stop and requeue; `--now` stops everything. Workers pull jobs, so no
per-machine waiting list needs cleaning up.

**Sudden loss** (unplugged, asleep without notice, network drop). After a measured
check-in allowance with no contact, the queue stops assigning the machine work.
Existing grants stay with that worker until it reports their fate. If it confirms
the tree is gone without a result, saving jobs resume from their last save and
others start over. Experiments and deadline jobs fail after three
counted infrastructure losses; production requeues at most twice, then fails
with `infrastructure_retries_exhausted`. Planned stops count toward neither.
See [adaptive worker loss](status.md#queue-restart-grace)
and [retries and start windows](scheduling.md).

**Power and network loss are normal.** Nothing durable is lost and uncertainty
is never treated as release.

- The queue's database is fully on disk before it confirms anything. After a
  restart, a worker's silence leaves its attempt custody intact.
- A restarted worker adopts its trees. It reports unresolved custody when it
  cannot adopt a tree or verify that it exited.
- A worker that loses the network keeps running its jobs, keeps their logs and
  results, starts nothing new and sends everything on reconnect.
- If most workers go quiet at once, the queue treats it as a network problem and
  waits rather than requeueing everything.
- A network split can briefly leave one job on two machines. On reconnect the
  copy with the newest complete save (or the current attempt) keeps running and
  the other stops.
- Unreachable storage holds jobs that need it, with a status reason; local-only
  progress never passes for portable progress.

**Work no machine can run** stays queued with a plain reason ("needs metal"). A
job may set `give_up_at` to fail instead of waiting forever.

## One machine, one worker

The physical machine is the hypha: one host ID, one worker session, one CPU and
RAM ledger (MY-30). A second inventory-bearing worker on the same machine is
refused. A multi-GPU host is one machine: Mycelium runs one job per card, fills
idle cards with experiments, or gives one job several cards of that host,
whichever serves the running projects best. A job no single card holds gets
several cards of one host from its declared memory; one job across several
machines stays deferred (#69).

## Capacity

Limits are measured or physical, never arbitrary (MY-34). No queue-owner
approval is needed to run what a host can run (MY-44).

- **Memory** (MY-60, MY-63). Discrete accelerator memory and host memory are
  separate needs; a unified-memory machine has one pool, never counted twice
  (MY-29). Admission uses live available memory minus a small measured margin
  and the measured use of programs outside Mycelium. A job's
  size is learned from its own clean runs; declared figures are estimates. A run
  can be stopped at an explicit opt-in limit, a card's capacity or the worker
  slice's ceiling. Where the OS can't fence an attempt's memory, the worker stops
  an attempt that grows past its expected peak while the host is inside its
  reserve, at once and in any tier (MY-59). Design:
  [memory v2](design-memory-v2.md); fields: [memory reference](scheduling.md#unified-host-ram-admission-and-pressure).
- **CPU** (MY-61). A job is charged the cores it actually uses, learned from
  comparable clean runs; with no history it is charged what it declared.
  CPU-only jobs run on GPU-less Linux and macOS workers.
- **Disk** (MY-58). Admission keeps about 40 GiB free. Every cache and store
  shares the room above the floor. Worker maintenance also frees idle cache
  to target 20% free, up to 150 GiB, with the admission floor as a minimum.
  Running attempts, queued jobs and registered production environments keep
  their cache entries. Queue results follow their own retention window.
- **Ruled exceptions.** The agents' workstation keeps its small slice (MY-45,
  MY-62) and the CUDA node a 4 GB owner reserve (MY-48). Host roles keep the
  always-on services host light so its GPUs stay schedulable (MY-45).

### Shared interactive host profile

A shared host such as the agents' workstation lends a small measured slice for
light CPU work, including tests and CI (MY-62), at background priority and only
when ordinary hosts can't take the work. Its owner outranks every tier: measured
memory pressure or scheduling latency moves its jobs off through the move path.
Setup and limits: [personal and shared hosts](operations.md#shared-interactive-hosts).

## Native job isolation
<a id="amendment-minimum-native-job-isolation-177-219-248"></a>

Jobs never see the fleet token, and `MYCE_TOKEN` never reaches a payload (MY-23).
Every attempt gets a managed work and temp directory and a filtered environment.

- New extension registrations run inside a kernel sandbox by default: rootless
  bubblewrap namespaces on Linux (with a narrower Landlock and seccomp fallback
  only when namespaces are refused by policy), and Seatbelt on macOS. Sandboxed
  stages are offline unless the job declares `needs.network: true` and a capable
  host exists; otherwise submission is refused at once.
- An extension or entry may declare `isolation: unsandboxed` with a nonempty
  reason (MY-24). Plain native jobs default to credential protection and opt
  in to broader restrictions with `isolation: sandboxed` (MY-25). The macOS
  credential boundary uses Seatbelt in every mode (MY-23). macOS rejects a
  second Seatbelt profile.
- Unsandboxed stages keep token and environment filtering, managed directories,
  device binding, cgroups, launch authorization and exact cleanup.

This is not hostile multitenancy. The guarantee table, limits and options are in
[native isolation](native-isolation.md).

### Threat model for the public package cache

The operator's trusted projects submit fleet jobs, as in the fleet custody
model. Plain jobs run as the worker's user under MY-24 and MY-25. Deliberate
same-user cache tampering is outside the cache's threat model. The worker
checks direct wheel type, byte count and SHA-256 on every use of a cached
wheel, then discards and fetches invalid entries again. It checks installed
paths and metadata and samples file hashes before reuse. It rebuilds an
invalid install once its active holders release it. Ephemeral deletion covers
the managed attempt tree and custody payload. Job-generated data belongs in
the attempt's writable directories.

## Software: one instruction file, environments, extensions

Any software plugs in when an agent writes one file, `.mycelium/adapter.yaml`
(MY-17, MY-22, MY-20). It is strict YAML with named entries: command, needs,
targets, environment, source, inputs, outputs, checks and optional pieces.
Profiles and extensions are the same kind of file. `myce run --entry NAME --wait
--out DIR` freezes the committed source, submits, waits and downloads verified
outputs; a repeat with the same code and arguments returns the same job. See
the [adapter guide](adapter.md).

- **Extensions wrap existing software** (MY-12). Their author owns packages,
  variants and correctness; Mycelium provides environments, qualification and
  placement, never application rewrites. A variant names an exact OS,
  architecture and backend with its own environments, needs and checks, with no
  inheritance or fallback between variants.
- **Integration.** Applications keep their own setup and connect through submit
  and wait or the model endpoint. Features are proven on Mycelium's own
  workloads before a consumer integrates (MY-09).
- **Qualification.** A variant runs useful work on a machine only after that
  machine's own preparation and native check match the bundled baseline. The
  first demand triggers this automatically; no SSH or manual setup is involved.
  Hardware facts or benchmark timing alone never qualify.
- **Sidecars.** A job can run helper processes beside its main command, sharing
  its resources and loopback ports. See [services](services.md).

### Project-supplied environments

A project's uv, Pixi or npm lock travels with its instruction file, with no
operator registration or queue restart (MY-44). Each worker builds and verifies
its own copy from the exact locked recipe. A build that fails on one worker
excludes only that worker and target; others still build and run the job. When
every compatible builder has failed, the job fails with one finding and one
action. See [environments](environments.md#project-lock-files).

## Portability and production approval
<a id="portability-advice-and-variant-eligibility"></a>

Agents can run any software on any machine except under hard requirements, and
Mycelium does as much of the porting work as it can (MY-26, MY-27).

- `myce portability` reads live inventory and the job's metadata and says which
  targets work, which lack a recipe or qualification, and when adding a variant
  would widen placement or relieve a scarce machine. Advice never runs, qualifies
  or moves work.
- Status and job GET show each variant's eligibility against current machines.
- **Production approval** (MY-19, MY-51). A variant joins production, or a split,
  only after its outputs match the reference within the project's accuracy
  criteria on a machine of that kind. The project then approves that kind of
  machine (OS, architecture, accelerator platform), never a named host. Known
  parity failures exclude a variant from every class.

Interfaces and evidence limits: [scheduling](scheduling.md#live-portability-advice)
and [status](status.md).

## Files, checkpoints and inputs

- **With or without a NAS.** The queue stores SHA-256-identified files and serves
  resumable transfers. Explicit NAS roots stay supported for model snapshots,
  shared files and checkpoint mirrors. One store is not a backup.
- **Inputs are processed from local disk** (MY-36). Every input is copied to the
  executing machine first, whatever its size; shared read-only inputs are cached
  and verified per machine.
- **Outputs and saves are published only after verified transfer**, from the
  attempt the queue accepted.
- **Checkpoints.** A save is a monotonic generation written whole, then accepted
  by the queue. Resuming uses the newest accepted generation; clocks and file
  times never decide progress. Checkpoint status comes from the executing worker
  (MY-43).
- **Retention.** Finished jobs' files are kept 3 days, then reclaimed (MY-47).
  With `advanced: {worker_data: ephemeral}`, the worker deletes its copy
  of the attempt's data once results are accepted and verifies the deletion.
  An environment built solely from SHA-256-pinned public wheels and its
  package downloads can be reused. The caches follow ordinary disk retention.
  The deletion receipt reports the observed public environment and any
  retained direct wheel downloads associated with that recipe.

See [files](files.md).

## Pieces and dependencies

Splitting follows measured capability and output parity (MY-07, MY-19).

- A job can declare up to 256 independent pieces and a concurrency limit. Each
  piece is an ordinary job with its own attempts and accepted outputs. The caller
  supplies the pieces and owns the reduction.
- A job can depend on one piece of an earlier fan-out, on the whole of one, or on
  an ordinary producer, mapping that producer's accepted outputs to its inputs.
  It waits as `queued` with a dependency reason, fails with `upstream_failed` if
  its producer fails, and is aborted when the producer is cancelled.
- There is one producer edge per job: no general workflow language.

See [declared pieces](jobs.md#plain-command-pieces) and
[dependencies](jobs.md#start-a-consumer-when-one-piece-is-accepted).

### Per-piece accepted-output dependencies

A consumer of one piece becomes ready as soon as that piece is accepted, without
waiting for its siblings. Blocked jobs create no placement or preemption demand,
and a production start window begins at readiness.

## Models and services

A job declares the model weights it needs as `model_snapshots` and runs its
model server as a native sidecar, which lives and dies with the attempt. The
queue-hosted model catalog and `/v1` endpoint were removed (MY-69). See
[services](services.md).

## Host maintenance

`myce host off`, `on` and `status [--wait]` are the operator's whole-host
commands. Use `myce host off|on HOST DEVICE` for one device. Queue
maintenance survives restart and rejoin. A host that is off takes no new
placement. `myce host off --stop` also stops current work through the move
path.
Worker binary upgrades preserve running work (MY-55). `status --wait` succeeds only when fresh worker
reports show no known work or cleanup left. See the
[runbook](operations.md#day-to-day-controls) and
[queue maintenance reference](operations.md#hosts-and-devices).

## Upgrades and state formats

- **One runtime** (MY-03, MY-42). Only the previous release interoperates, for
  rolling upgrades. Pre-v3 state is refused, not converted: each state root
  carries a `.myce-format` marker and an unmarked non-empty root stops startup
  with `legacy_state_present`. Fix forward.
- **Updates keep running work** (MY-55). Replacing Mycelium's binary on a host
  never stops or waits for its running work; the new release takes it over.
- **Fleet release convergence** (MY-21, MY-35). The signed release approved
  with `myce release approve` is the fleet target. The queue updates first.
  Workers fetch and verify their own artifact when they check in and can
  preserve execution custody. Only Mycelium's own binary is replaced.
  An urgent update may use explicit host maintenance to checkpoint work
  (MY-39).
- **Open production work.** Planned drains keep at least one host able to start
  each queued production stage, including stages waiting on `after:`.

Procedure: [rolling fleet upgrades](operations.md#rolling-fleet-upgrades).

## Status, health and efficiency

`myce status` and the web status page show every machine, job and the reason
each waiting job waits. Default output stays small; heavy history is shown on
request (MY-43). Agents wait on many jobs with one batched call. The queue
derives health alerts from check-ins, maintenance and attempt outcomes and can
deliver them to a local hook, never with the fleet token. See [status](status.md)
and the [health contract](status.md).

## Testing

Laptop tests cover queue policy, races between start and cancel, queue and worker
restart, stale or missing reports, unknown release, memory limits, stop, recovery,
results, files and privacy, using injected clocks for queue decisions. `myce dev`
runs the real API and command runner with fake GPU inventory. Daemons, GPUs,
memory enforcement and reboots need separately authorized native acceptance. See
[development](development.md).

## Scope and later work

Implemented: plain batch commands,
software environments, fair sharing, memory ceilings, native sidecars,
authenticated joining, personal-machine lending, qualified extensions, measured
placement and verified file transport.

Later: one job across several machines (#69), wider resource vision (#17, #22),
automatic dependency detection for arbitrary projects, and the
[shared-queue](design-queue-beyond-one-host.md) stages (MY-40). Joining and
leaving keep improving under the [seamless-membership design](design-seamless-membership.md)
(MY-65).
