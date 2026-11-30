# Mycelium v3: product spec

This is the approved design. It says what Mycelium does. [Decisions](DECISIONS.md)
holds the maintainer's rulings by MY number. How each behaviour is carried out
lives in the guides and [reference pages](reference/README.md) linked from each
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
2. **The queue owns GPU work.** Apps submit commands or model calls rather than
   keeping their own GPU processes between jobs. An idle model unloads after its
   [idle interval](services.md#scheduling-draining-and-recovery) or when
   higher-priority work needs the memory.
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
   the one runtime. Docker is not required, and a request for managed Docker is
   refused at submission (MY-13, MY-49).
7. **One version of each feature** (MY-64). Duplicate ways of doing the same
   thing are removed; the web status page and npm environments stay.
8. **One binary.** The queue survives restart with queued and running batch jobs
   intact; workers wait and reconnect. In-flight model calls are not replayed;
   callers retry them.

All machines are on one local network. Workers use a configured queue address or
authenticated joining; discovery finds addresses but grants no trust. Job data
stays on the fleet's own machines.

## Jobs

A job is a plain command, an entry in the project's instruction file, or a
qualified extension. Start with [START-HERE](START-HERE.md); the
[jobs guide](jobs.md) lists every field and command.

- **Needs, not hosts.** A job states the CPU, memory and accelerator it needs and
  which software variants exist, never which machine to use. It names a host or
  platform only for a hard requirement, with the reason in
  `advanced.requirement_reasons` (MY-27, MY-31). Pins are an optional,
  situational feature.
- **A few up-front fields, the rest advanced.** Everything else sits under
  `advanced`, where Mycelium picks defaults that change only when needed (MY-54).
- **No GPU-to-CPU fallback** unless the job opts in explicitly (MY-54).
  Unsupported hardware is reported, never silently replaced.
- **Classes.** `production` work is never stopped for a lower class and can stop
  `experiment` work, the default. Owners order classes and projects into tiers.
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

Wire contract, retention table and schemas:
[submission identity and cancellation](reference/submission-and-cancellation.md).

## How the queue decides

When a worker asks for work, the queue considers only jobs that fit that
machine's free memory, devices and policy, then picks:

1. the highest owner tier (default order: production, deadline, everything else);
2. within the tier, the project furthest below its weighted fair share of recent
   use (24-hour half-life);
3. within the project, work whose earlier stages are complete before new root
   work, and a loaded or cached model before a cold one;
4. then the earliest deadline and the longest wait.

Work that doesn't fit never blocks backfill. Strict higher tiers may starve lower
ones; fairness is about admission, not interruption.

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
  at every priority and to model calls.

Policy format and API: [scheduling](scheduling.md). Room-making mechanics:
[scheduling mechanisms](reference/scheduling-mechanisms.md#making-room).

### Scarce-host yield

When ready work has a hard requirement that exactly one physical machine can
meet, portable work already running there moves to another qualified machine
through the ordinary move path (MY-18, MY-26). Only saving work with verified
progress, or experiments explicitly marked disposable, can yield; production
never yields to non-production. A save is only resumed on platforms its author
declared and tested in `resume_compatibility`. Mechanism:
[scheduling mechanisms](reference/scheduling-mechanisms.md#scarce-host-yield).

### Measured work and completion-aware placement

Mycelium learns from its own accepted attempts (MY-07, MY-31). It keeps the last
comparable duration and memory peak for each kind of work and target. When
several ready machines can serve the same fair winner, a shorter measured
duration can win over least-valuable fit. For a backlog of comparable CPU
commands, a slower worker may stay idle when a faster one is expected to finish
the whole tail first. Missing measurements keep the ordinary order. Throughput
sweeps, the onboarding benchmark, calibrated forecasts and batch planning were
retired (MY-49). See
[measurement mechanisms](reference/measurement-mechanisms.md).

## Moving work

Every planned interruption takes the same path: owner return, sleep, leave,
preemption, scarce-host yield, shared-host pressure, upgrade drains and explicit
critical maintenance.

- A saving job is asked to save and exit. Its grace is its own measured save
  time. The worker allows a control window to reach the payload's safe boundary
  and observe the previous save's acknowledgement. A local-file attempt with no
  timing sample can exit cooperatively. The worker publishes the final save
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
elsewhere from its last accepted save straight away. Details:
[personal and shared hosts](reference/shared-and-polite-hosts.md#personal-machines).

## Machines joining, leaving and loss

**Joining.** `myce invite` on any fleet machine prints one line; pasting it on a
new machine installs a verified worker and waits until the fleet sees it (MY-08).
A battery or laptop chassis makes it a personal machine automatically, and a
personal machine joins without a NAS, using the queue's verified file transport. See
[onboarding](reference/onboarding.md) and
[enrollment mechanisms](reference/enrollment-mechanisms.md).

**Lending.** A personal machine lends while its owner is away, it is on external
power and it is cool; a plugged-in lending Mac stays awake (MY-65). While lending
it offers what is actually free, with no authored budget (MY-63). A dedicated
machine lends whenever it is up.

**Leaving.** `myce leave` stops new work at once and moves running work through
the [move path](#moving-work). For work that can't save, it asks whether to wait
or to stop and requeue; `--now` stops everything. Workers pull jobs, so no
per-machine waiting list needs cleaning up.

**Sudden loss** (unplugged, asleep without notice, network drop). After a measured
check-in allowance with no contact, the queue marks the machine gone and requeues
its work: saving jobs resume from their last save, others start over. Queue delay
alone never counts as loss. Experiments and deadline jobs fail after three
counted infrastructure losses; production requeues at most twice, then fails
with `infrastructure_retries_exhausted`. Planned stops count toward neither.
See [adaptive worker loss](reference/scheduling-mechanisms.md#adaptive-worker-loss)
and [retries and start windows](jobs.md#scheduling-and-results).

**Power and network loss are normal.** Nothing durable is lost and uncertainty
is never treated as release.

- The queue's database is fully on disk before it confirms anything. After a
  restart it waits for workers to report before requeueing what nobody reported.
- A restarted worker cleans up leftover job processes before reporting in.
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
machines stays deferred (#69). See
[worker mechanisms](reference/worker-mechanisms.md).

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
  [memory v2](design-memory-v2.md); fields: [memory reference](reference/memory-mechanisms.md).
- **CPU** (MY-61). A job is charged the cores it actually uses, learned from
  comparable clean runs; with no history it is charged what it declared.
  CPU-only jobs run on GPU-less Linux and macOS workers. See
  [host capacity](reference/host-capacity.md).
- **Disk** (MY-58). Every fleet machine keeps about 40 GiB free; workers trim
  their own rebuildable caches to hold it.
- **Ruled exceptions.** The agents' workstation keeps its small slice (MY-45,
  MY-62) and the CUDA node a 4 GB owner reserve (MY-48). Host roles keep the
  always-on services host light so its GPUs stay schedulable (MY-45).

### Shared interactive host profile

A shared host such as the agents' workstation lends a small measured slice for
light CPU work, including tests and CI (MY-62), at background priority and only
when ordinary hosts can't take the work. Its owner outranks every tier: measured
memory pressure or scheduling latency moves its jobs off through the move path.
Setup and limits: [personal and shared hosts](reference/shared-and-polite-hosts.md#shared-interactive-hosts).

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
  reason (MY-24). Plain native jobs are unsandboxed by default in v1 and opt in
  with `isolation: sandboxed` (MY-25). Status, job GET and a once-per-attempt
  worker warning show which applies.
- Unsandboxed stages keep token and environment filtering, managed directories,
  device binding, cgroups, launch authorization and exact cleanup.

This is not hostile multitenancy. The guarantee table, limits and options are in
[native isolation](native-isolation.md) and [native execution](reference/native-execution.md).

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
  resumable transfers. Explicit NAS roots stay supported for models, shared files
  and checkpoint mirrors. One store is not a backup.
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
  A job can opt into `advanced: {worker_data: ephemeral}` to have its worker-local
  copies removed as soon as results are accepted.

See [files](files.md) and [retention](retention.md).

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

See [declared pieces](jobs.md#declared-independent-pieces) and
[dependencies](jobs.md#start-a-consumer-when-one-piece-is-accepted).

### Per-piece accepted-output dependencies

A consumer of one piece becomes ready as soon as that piece is accepted, without
waiting for its siblings. Blocked jobs create no placement or preemption demand,
and a production start window begins at readiness.

## Models and services

Catalog models load on demand on a worker, verified by size and SHA-256 from a
local cache, and unload after their idle interval. Jobs can call them through
the queue's OpenAI-compatible endpoint; long-lived servers and shared server
entries are supported. Streaming calls interrupted by preemption return a typed
error and are never replayed. See [services](services.md) and
[models](reference/models.md).

## Host maintenance

`myce host drain`, `disable [--stop]`, `resume` and `status [--wait]` are the
operator's tools. Queue maintenance is the only host admission authority: it
survives restart and rejoin and blocks new placement across the host. Drain
lets started work finish; `disable --stop` also stops it through the move path.
Worker binary upgrades never need either (MY-55). `status --wait` succeeds only when fresh worker
reports show no known work or cleanup left. See the
[runbook](operations.md#queue-maintenance) and
[queue maintenance reference](reference/queue-maintenance.md#host-maintenance-contract).

## Upgrades and state formats

- **One runtime** (MY-03, MY-42). Only the previous release interoperates, for
  rolling upgrades. Pre-v3 state is refused, not converted: each state root
  carries a `.myce-format` marker and an unmarked non-empty root stops startup
  with `legacy_state_present`. Fix forward.
- **Updates keep running work** (MY-55). Replacing Mycelium's binary on a host
  never stops or waits for its running work; the new release takes it over.
- **`myce fleet upgrade`** (MY-21, MY-35) replaces only Mycelium's own binary and
  service on enrolled hosts, one at a time, for a signed release approved with
  `myce release approve`. Workers fetch and verify it themselves; no SSH, no
  driver, OS or package changes. A failed health check stops it advancing. An
  explicit critical update may stop work to apply at once (MY-39).
- **Open production work.** A project can hold an expiring lease that keeps at
  least one host able to start its production work during planned drains.

Procedure: [rolling fleet upgrades](operations.md#rolling-fleet-upgrades) and
[fleet upgrades reference](reference/fleet-upgrades.md).

## Status, health and efficiency

`myce status` and the web status page show every machine, job and the reason
each waiting job waits. Default output stays small; heavy history is shown on
request (MY-43). Agents wait on many jobs with one batched call. The queue
derives health alerts from check-ins, maintenance and attempt outcomes and can
deliver them to a local hook, never with the fleet token. See [status](status.md)
and the [health contract](reference/status-behavior.md#incident-health-alerts).

## Testing

Laptop tests cover queue policy, races between start and cancel, queue and worker
restart, stale or missing reports, unknown release, memory limits, stop, recovery,
results, files and privacy, using injected clocks for queue decisions. `myce dev`
runs the real API and command runner with fake GPU inventory. Daemons, GPUs,
memory enforcement and reboots need separately authorized native acceptance. See
[development](development.md).

## Scope and later work

Implemented: plain batch commands, queue-managed model calls and servers,
software environments, fair sharing, memory ceilings, native sidecars,
authenticated joining, personal-machine lending, qualified extensions, measured
placement and verified file transport.

Later: one job across several machines (#69), wider resource vision (#17, #22),
automatic dependency detection for arbitrary projects, and the
[shared-queue](design-queue-beyond-one-host.md) stages (MY-40). Joining and
leaving keep improving under the [seamless-membership design](design-seamless-membership.md)
(MY-65).
