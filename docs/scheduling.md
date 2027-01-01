# Scheduling and placement

Jobs state requirements; the queue picks the machine. The design is in
[the spec](design-proposal.md); this page covers what owners configure and
what users can rely on.

## Declare requirements, let Mycelium place

State the work, the platforms it supports, its environment and any hard
minimum. Use a reasoned pin when work needs a specific host, device or target.
The queue ranks jobs by class band, job priority and recent
fair share. Within a project, ready downstream stages precede new roots,
then deadlines, age and stable ID break ties.
A job runs on any machine type its platform, lock and tools allow; `myce portability` and
`myce spec check --resolve` show where ([portability](#live-portability-advice)).

### GPU variants

Declare and test a variant for each GPU platform the job supports. Mycelium
chooses among those variants based on available machines, their environments,
and placement estimates. Use [exact-reference outputs](jobs.md)
or [extension qualification and parity](services.md) to check a platform.

For a command that supports several backends, list them in
`needs.platform` and read `MYCE_DEVICE` in the program. For PyTorch,
`torch.device(os.environ.get("MYCE_DEVICE", "cpu"))` also works locally.
Include CPU only if the workload can use it. The [run-anywhere example](examples/run-anywhere)
uses one locked entry across accelerators.

#### Run a CUDA PyTorch script on a Mac

Opt in to CUDA-to-Metal translation for a single plain command with a lock
that supplies PyTorch for Apple silicon:

```yaml
needs: {platform: metal, translate: cuda}
environment: {lock_file: requirements.txt, python: "3.12"}
run: {command: [python, evaluate.py]}
```

Use public or synthetic inputs. Production jobs, private or customer data
and projects with data residency rules cannot use this route. Use `metal`
in platform selectors.

Before relying on translation, compare against a known-good native CUDA
result from the same input. For an exact result:

```sh
myce run --needs '{platform: metal, translate: cuda}' --lock requirements.txt \
  --qualify --reference answer.json=../known-good.json --summary -- python evaluate.py
```

For numerical outputs, run the translated command and use the project's
comparison with tolerances measured on representative inputs. Repeat the
comparison after changing the program, model, input lock or backend.

#### Historical GPU translation

Older releases could translate a job for another GPU and record trial results.
Existing job records still show that provenance in `rebuilt_by`. If a recorded
proof refused a form, `myce status` identifies affected results and says how
to rerun the job as written. Production rejects historical translated and trial
results, including results derived from them, with `result_rebuilt`. For a
fan-out it checks each piece separately. Rerun the source on an authored platform
with `--platform` and a fresh `--key`.

### Placement estimates

Placement learns duration and peak memory from comparable jobs per target.
The `pour` planner sizes a job nobody has measured by what others of its kind
have needed, and after one is stopped for memory, by twice what that one had,
or by the most a machine has if that is less but more than it ran out at.
Each later success of the kind halves that raise. Production is sized only by
its own runs. First runs have wide timing uncertainty. When verified routes can start
now and tie on rank, contention and machine scarcity, Mycelium prefers the
lower estimated time to a result, including setup. Equal estimates favor
fewer cards. A job no single card holds gets
several cards on one host from its `memory_gb`. A hard requirement that only
one host meets can move portable work off that host
([scarce-host yield](design-proposal.md#scarce-host-yield)).

## Unified host RAM admission and pressure

Memory is admitted on measured use. A first run starts from its hint or the
host's measured room; later comparable runs are charged what they used plus
measured spread and growth. Use `needs.host_memory_gb` (or
`needs.memory_gb` for a CPU job) to give the planner a starting estimate.
For a hard host RAM cap, set `memory_limit_gb`. The worker rechecks physical
free memory at launch. Under memory pressure, the worker can stop lower-priority
work through the normal save path to free RAM. CPU is
admitted the same way: comparable runs are charged their measured average
cores. After `memory_over_expected`, the same job can requeue with a larger
reservation. If it fails with `memory_exceeds_fleet`, shrink its working set.
For recurring kernel kills or pressure stops, check the attempt's peak and
granted envelope and reduce the batch size or let it use a machine with more
RAM. If measurement confirms a higher minimum, declare it on the next
submission. A device-side allocation failure is reported by the application.
Status shows each job's charge, limit and basis
([status](status.md)). The [memory model](v7/memory-model.md) has the full rules.

## Job priority and owner policy

Production runs first, interactive services second, then ordinary jobs.
Within each band `myce run --priority urgent|normal|low` applies across all
projects. Existing and unmarked work is normal. Low work must be resumable
or explicitly permit restarting from scratch with `--preemptible`.

Three names look alike:

| Where | Name | Values | Means |
|---|---|---|---|
| Job file, project entry, submitted spec | `class` | `production`, `interactive`, `deadline`, `experiment` and [others](jobs.md) | What kind of work it is, which sets the band |
| Job file, project entry, submitted spec | `job_priority` | `urgent`, `normal`, `low` | The order inside the band. `--priority`, `myce priority` and the priority endpoint below set this one |
| Job file, project entry, submitted spec | `priority` | `urgent`, `normal`, `low`, or the legacy class names `production`, `deadline`, `experiment` | The value determines whether it sets the scheduling level or class. Use `job_priority` or `class` for clarity |

Change a live job and its pieces with
`myce priority JOB_ID --project PROJECT --priority urgent`. A running one gets
its new share of the processors at its worker's next check-in.
The API accepts `job_priority` on submission and
`POST /api/jobs/{id}/priority` with `{"project":"example","priority":"urgent"}`.
Use the parent ID. A retry with the submission key returns the existing
job at its current level. The next plan considers the change.

Project policy controls eligibility. Older documents can still contain tiers,
weights and project concurrency or memory limits. Set priority on individual
jobs and use a fan-out concurrency limit to cap its active pieces.

```yaml
version: 1
projects:
  example:
    classes:
      production:
        allowed_machines: [approved-worker]
      deadline:
        allowed_machines: [approved-worker]
```

Set `projects.PROJECT.classes.CLASS.allowed_machines` to restrict a single
job class. Use a supported job class and a nonempty list of machine IDs.
Omit a class rule to use the project's usual eligibility for that class.
An eligible worker must pass the class list, any nonempty project-wide
`allowed_machines` list, and the job's authored constraints.
If these restrictions leave no common host, placement is refused.

Set `projects.PROJECT.stored_on` to a list of machine IDs to say which other
machines may keep the project's files as second copies. The queue's own file
store is always allowed. An empty list, `[]`, allows only the queue's store.
Omit the list to allow any eligible [storage worker or lent disk](files.md#two-kept-copies-with-or-without-a-nas).
Production files stay with the queue unless `stored_on` names an eligible
machine. Files of jobs with `worker_data: ephemeral` always stay with the
queue. A file that several jobs or projects use goes only where all of them
allow it, and an uploaded file gets no worker copy until a job names it.
A current copy on an allowed worker or lent disk lets the queue release a
disallowed copy.
Without a NAS, its local copy is enough. With a NAS, the queue requires its
local copy and a verified NAS copy, or a recent NAS readback if the share
alone must take custody. If only disallowed machines have a file, the queue
fetches it back first. Use `allowed_machines` to control where jobs run.
A machine that ran a job can still have its files cached until it needs the room.
An earlier release didn't note whose files are whose. The queue finds that in
its jobs when it starts, and leaves the rest as uploads that nobody named.

### Agent hosts

With `myce host profile HOST --agents=true`, ordinary jobs prefer any
unmarked worker that can take them now, even a slower one. When the others
are busy, the planner allows the larger of two scheduling cycles or a tenth
of the estimated run on the agent host. Time already queued counts against
that wait. It still honors a nearby opening it promised, up to its original
due time. If no other worker fits or the wait is too long, the agent host
can take the job when it has room. Production and live interactive jobs
keep their usual priority and placement.

Use `myce status JOB` to see why a job waits or where it started.
Use `myce host profile HOST --agents=false` to remove the preference.
The installed role, memory reserve, preparation and storage rules stay in
effect. A [shared profile](operations.md#shared-interactive-hosts) can still
make this machine a last choice after you remove the mark.

### Machine and queue restrictions

To say which job classes a machine takes, for every project, including one no
policy names, add a `machines` rule:

```yaml
machines:
  MACHINE:
    classes: [production]
```

The machine starts no job of another class, and prepares no environment or
files for one. The rule adds to the project rules and never loosens them. A
job pinned to that machine is refused when it is submitted. One already queued
waits, and `myce status` and `myce spec check --resolve` name the rule. A
machine without a rule takes every class its projects allow. Extension checks
follow the rule too, by the class they run as.

With [a queue that survives its own machine](design-queue-failover.md), other
machines hold full copies of it. A `queue` rule limits that:

```yaml
queue:
  never: [MACHINE]
```

A machine under `never` holds no copy, and gives up one it has. The queue's
home always keeps its own.

A release from before `stored_on`, `machines` or `queue` opens the queue
without them: it starts jobs and keeps files as it did before, and setting a policy there
drops the rules. The next release that knows them applies them again.

Export policy with `myce policy get --yaml` and apply edits with
`myce policy set POLICY.yaml --if-revision N`.
The queue applies the current policy to queued jobs, fan-out pieces, retries,
and worker preparation, prefetch and launch offers. Attempts that already
received a start permit keep custody. Policy updates preserve submitted specs
and submission keys. Earlier preparation or prefetch may already be
underway. A worker may retain bytes from previously authorized work, and
existing file API permissions still apply.

Production reclaims just the cards, memory and cores it needs and waits for
exact release. Other work keeps using the rest of the host.

For a preemption, look at the `stopping` event in
`myce status JOB_ID --history`. A checkpoint request only records that
the stop asked for a save. Check the accepted generation before counting
that progress.

### Production approval by kind of machine

A project approves, per work identity, the kinds of machine whose outputs
matched its reference. Keep production targets explicit and
limited to approved kinds. Production
jobs using a registered extension with several variants require an approval
for the actual execution kind. A missing approval can leave the job queued
with `parity_required`. Check the project, extension and kind, then record
the comparison and repeat `myce wait` with the same IDs. Removing approval
protects future starts while running attempts finish. Single-variant
extensions and plain commands still rely on
authored target restrictions (#3123).

`myce spec check --resolve` checks this approval before offering a
production target. When approval is the missing step, the report names the
execution kind and returns a `parity_required` hold. Approval can change
after preview. The queue checks it again before delivery.

```sh
myce parity add --project transcribe --work extension:asr --evidence JOB_ID              # the kind it ran as
myce parity add --project transcribe --work extension:asr --kind cuda --evidence JOB_ID  # a broader kind
myce parity list --project transcribe
myce parity remove --project transcribe --work extension:asr --kind cuda
```

Kinds are words (`cuda`, `mac`, `linux,x86`, `arm,metal`) or `os/arch/platform`
with `*` for any part. Use a successful comparison job from the same project
or a check for the same registered extension. The queue records the full job
ID and uses the accepted attempt's `execution_target` by default. An explicit
kind must include that target. For a fan-out, supply the physical child that
ran the comparison. Only approve after verifying output against the project's
reference. A completed run alone establishes execution.

## Sharing GPUs and fairness

At equal priority, projects with less recent use go first. Fair share
alone never interrupts work. Higher-priority jobs reclaim the room they
need immediately from saving or restartable lower work. Running production
keeps its room regardless of the priority of a waiting job. A planned move
spends no retry.

When several hosts can make room, the planner protects higher-priority
holders first, just as it does between cards on one host. It compares
save and setup costs next. If those tie, it prefers to discard less
observed command time on jobs that must restart. Time spent waiting
for a command to start does not count.

If the selected worker is refreshing memory or disk readings while
giving up room, a temporary gap in those readings can delay a second
stop for the same request. The original release deadline still applies.
Fresh idle capacity remains available immediately.

For shareable single-card work, the planner compares solo and shared
run times on the same machine. When the slowdown exceeds the measured
variation, it prefers fewer neighbors if the same ranked jobs can start.
Two jobs can still share the only eligible GPU, including a unified-memory
GPU. The placement reason reports both timings and the peer count at
placement. See [GPU work](../skills/mycelium/references/gpu.md).

New production offers on unified CUDA reserve at least the observed peak of
comparable completed work. A partial measurement can raise the reservation
without qualifying the work for concurrent use of the card.

When two jobs share a unified CUDA device, the worker needs enough RAM
immediately free at launch. Clean file cache counts once
[the worker may drop it](operations.md#let-the-worker-drop-file-cache). It does
so only when a job fits that way and no other, and reads memory again before it
starts the command. If the room still isn't there, the job waits a minute or
more before that computer tries again, and loses no attempt. The planner keeps that room available while a
shared launch is pending. Even a CPU job can briefly wait for this reason.
Once the commands start, CPU jobs can again use reclaimable file cache.

On the unified-memory CUDA route, the worker can start an NVIDIA MPS server
for each job. Interactive jobs and exclusive jobs run without it. A GPU fault
can affect every process sharing that server. Finish and synchronize each
process before it exits. For profiling tools such as `cuda-gdb` or code that
requires CUDA dynamic parallelism, clear `CUDA_MPS_PIPE_DIRECTORY` inside the
command, for example `env CUDA_MPS_PIPE_DIRECTORY= python profile.py`. The
worker sets this variable after applying `run.env`. A job that loses its
server twice can start without one.

## Usage and idle time

```sh
myce status --sections usage --json
myce status --sections idle --json
```

Usage reports allocated device-hours per project and machine, machine busy
percent and idle hours over the last seven days. The idle section shows why compatible work waited during idle time.

## Live portability advice

`myce portability` and `myce spec check --resolve` report per target the
authored eligibility, applicable project and class machine policy, lock coverage
and parity, and what each blocked target needs. Check an entry with the same
project and class as the intended submission. These commands only read
queue state. A lock covers dependencies, not your program's correctness on a new target; the first
real run there is the proof.

```sh
myce portability --all --summary
myce portability --all --json
myce run --resolve --entry report --input data=orders.csv -- --month 5
```

Preview with the intended input paths, arguments, platform and scheduling
options. For a different file pass `--adapter FILE`. A malformed entry in
`--all` exits nonzero and prints its error alongside any valid reports.
Read `targets[].reason` for exclusions and `targets[].resource_wait`
for current capacity holds on otherwise eligible routes. Preview sends
metadata and locks without uploading the inputs or creating a job. An
already queued job keeps its frozen requirements. For a registered
extension, see [per-device checks](adapter.md#install-and-qualify).
