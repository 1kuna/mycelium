# Scheduling and placement

Jobs state requirements; the queue picks the machine. The design is in
[the spec](design-proposal.md); this page covers what owners configure and
what users can rely on.

## Declare requirements, let Mycelium place

State the work, the platforms it supports, its environment and any hard
minimum, never a host. The queue ranks jobs by class band, job priority and recent
fair share. Within a project, ready downstream stages precede new roots,
then deadlines, age and stable ID break ties.
A job runs on any machine type its platform, lock and tools allow; `myce portability` and
`myce spec check --resolve` show where ([portability](../skills/mycelium/references/portability.md)).

### GPU forms

A PyTorch job written for one maker's GPU also gets a derived variant for each
other maker (`.../gpu-from-cuda`, `.../gpu-from-xpu`). The worker keeps the
locked package versions but takes the builds for its own GPU, then runs the
unedited program behind a layer that gives it the GPU it was written for. No job
uses a derived variant until a check has shown it gives the right answer:

```
myce check JOB_ID [--on metal]
```

One check covers the job's kind of work. While a job waits and another maker's GPU
that the check would open stands idle, `myce status JOB_ID` prints this command.

1. The check is an ordinary low-priority job that may be stopped and started
   again, charged to the project like any other. Its pieces run the job's
   program as written, rebuilt, and rebuilt with noise five times.
2. In the rebuilt pieces each kind of GPU operation is also redone on the CPU the
   first time it runs, and compared with the exact (64-bit) answer. [What that
   finds and what it can't](#what-the-check-of-each-gpu-operation-promises) is
   below.
3. When all pieces have ended, the queue compares the output files. Text and
   whole numbers must be equal. Other numbers that differ must stay within
   three times the movement that rounding-sized noise causes, judged from at
   least three of the noise runs together, and from up to five if three don't
   settle it. In CSV and TSV tables that includes whole numbers the noise also
   moves, such as an area. Black-and-white masks are judged by the share of
   pixels that flips, with the noise measured over a numbered set of them.
   Small numbers are judged apart from large ones beside them.
4. The check succeeds if a form matched, and `myce wait` prints what it found
   for each GPU. A form that gives another answer is refused, and so is one
   whose answer can't be judged: noise alone moves it by 1% or more, or it differs
   and the job draws random numbers. An answer that says next to nothing, or a
   run that did nothing on the GPU, settles nothing.

From then on jobs of the same project and kind of work may run in a form that
matched on that kind of GPU, priced from its measured setup and run times. There is no schedule of further
comparisons: whole programs are compared once for each kind of work, because every rebuilt job goes on
checking drawn operations itself, which meets a rare error far sooner than comparing one job in five would. What only a whole
comparison shows, such as an operation nothing can judge, belongs to the program and shows in the first. That
stands until `myce check JOB_ID --withdraw`, or until the program, the translation, the kind of GPU
or its driver changes, or on a Mac the macOS version, because Apple's GPU math ships with macOS; then status names the command again. A kind of work is one
program with its words, option values, precision, settings files, environment
and models. Plain numbers, such as a seed or a count, and data files may differ.
Pieces of one run that do different work are different kinds. A job runs under
the version of the translation it was placed for; if its worker is updated
before it starts, it is placed again.

Every job that runs rebuilt also checks its GPU operations as it goes: each kind
the first time it is used, until those first checks have taken a minute, and after
that one drawn operation now and then, with the data of that moment, in about 1% of
its time. The operations it saw the program use get their turn in random order before
any comes again, so one that runs once in a step is checked about as often as one
that runs a hundred times. A wrong one ends the process at once, whatever its threads
or error handling do, and the worker ends the rest of the job. The form is refused,
nothing goes on from what the job had saved in it, and the job runs again as
written. That also holds if it was just being paused, stopped or cancelled.
A check that would take too much memory or time is left out and counted, and
`myce status JOB_ID` says how much was checked. What a process saw is written down as it happens, so it
counts whatever ends the process. If something could not be written, as on a full disk, the run shows
nothing either way and the job runs again. [How long that takes to find an error](#checks-in-every-rebuilt-job) depends
on the program.

A job that fails in a rebuilt form for any reason runs again as written, never in
another form, and the form is refused if that succeeds. Running out of time or
memory says nothing about its answers and refuses nothing. One refusal holds for
the whole kind, and jobs still running in the form go back to run as written.
Work whose result a production job is waiting for runs as written, and is sent
back if it had started rebuilt, even if it finishes before it hears. Production's
own work, work that uses its results, directly or through others, and work with
`worker_data: ephemeral` is never checked and never runs rebuilt.
A checkpoint belongs to the form that wrote it. A rebuilt run may go on from one
written as written, and saves its own beside it, but a run as written goes on only
from its own last save, or starts over. Each rebuilt form keeps its own save, so a
job that moves from Apple to NVIDIA and back goes on from where Apple left it. A
rebuilt save is dropped when its form is refused, also while the job lies failed,
when production comes to wait for the job, or when it has got as far as written.

When a form is refused after jobs have finished in it, those results are marked.
`myce status --project PROJECT` lists them, `myce status JOB_ID` says why, and both
say how to run the job again as written. Jobs that took such a result are listed too.
Each reply's `rebuilt_by` names the forms behind a result, refused or not. Job records
expire, and the marks go with them.

#### What the check of each GPU operation promises

A number counts as judged only if a wrong one would have shown:

- **Room comes from the number's own formula, never from a neighbour.** It may be off by three times what
  right rounding does to it: rounding the number itself, rounding what it was made from, or what the CPU loses on it in the same
  number format. How much its inputs matter is measured by moving them a tiny bit, whole numbers included, so a huge number
  beside it, or an operation that jumps to the next whole number, gives it no extra room.
- **The answer itself is the measure.** Where an error of more than a tenth of an answer could pass, that answer
  isn't judged, however large the numbers on the way were.
- **Where terms cancel, the operation is judged without signs.** The gradient of a bias before a batch norm is zero apart from rounding, so nobody can
  tell a right one from a wrong one. The same operation is then run on the same tables without their signs, where nothing cancels. If that
  can't be judged either, the output isn't.
- **An answer that is one number all over says nothing,** such as only zeros. It doesn't stand in the way by itself. The kind of
  operation is looked at again, up to eight more times and then each time its calls have doubled. If it gives anything else
  in between, it counts as unjudged until a check has judged that.
- **Each output counts by itself.** One that can be judged doesn't speak for one beside it that can't.
- **All that an operation may change is compared:** what it returns, what it writes in place, also in each table of a
  list, as optimizers do, up to 64 MB of memory on either side of a part it writes, and its other inputs, which must stay as they were.

A few formulas add up numbers far larger than their answer, such as
e^x - 1 for a small x. They get the room those numbers need, and then the error
must look like rounding: one that is too large or too small by the same share all
over is wrong. Infinity, minus infinity and NaN are three different answers.
Positions, as from `argmax` or `sort`, are judged by the values found there. The
GPU measures its own rounding at the start of the run, for each number format,
so a new kind of GPU needs no setup.

A test plants errors in the ordinary operations, their gradients and the usual optimizers: all numbers 15% or
100% too large, negated or zero, the smaller half or tenth of them 50% off or zero, the smallest 50% off, the rounding of the largest number added to all, or every number
moved one place on. The inputs have small numbers beside large ones, zeros, whole numbers and terms that cancel, in each number format. On an Apple and on an NVIDIA
GPU none of these errors may count as judged. Training is held to the same rule as everything else.

The smallest error it always caught, measured on GPUs of all three makers
with lists of 1,000 to 200,000 numbers:

| Operation | Where | 32-bit | float16 | bfloat16 |
|---|---|---|---|---|
| Average, matrix product, multiplication, SiLU | every number off | 0.0003% | 0.17% | 1.7% |
| | only the largest off | 0.005% | 0.5% | 3% |
| Softmax | every number off | 0.0005% (1,000 numbers), 0.02% (200,000) | 0.17% | 1% |
| | only the largest off | 0.03% | 3% | 30% |
| Log-softmax | every number off | 0.001% | 0.1% | 1% |
| | only the largest off | 0.003% | 0.3% | 3% |

A smaller error passes the check of the operation. It then has to pass the
comparison of the whole program's answer.

What it doesn't promise:

- **Small differences can grow in long training.** A check's length counts for
  the program it ran, and plain numbers such as a step count don't make a new
  kind of work. A short check therefore also lets a much longer run through.
- **A GPU's own random numbers aren't tested.** During a check they are drawn on
  the CPU.
- **Only the first calls of each kind are checked:** the same operation, formats,
  number of dimensions, rough sizes and options such as `dim`. Up to eight more
  are checked if a decimal option, the order of the numbers in memory or the start of a slice differs.
- **What runs outside the check is unproven, not clean.** The check lives in PyTorch, inside Python. A Python started with `-E`, `-I` or `-S`, or without
  the job's `PYTHONPATH`, runs without it. That is noticed in the job's command, in scripts the command names, and in whatever a checked Python starts, and
  then the form stays unproven. It isn't noticed when a script starts another script that does it, or when a compiled program uses the GPU by itself.
- **Later jobs are only sampled.** An error that only other inputs trigger, such as
  larger numbers than the checked job had, can reach the results of later jobs of
  the same kind before a drawn check meets it. They are marked once it does.
- **A few functions lose very small answers on any GPU:** `expm1`, `erfc`,
  softplus, log-sigmoid, ELU, mish and the far tail of GELU add or subtract 1 on the
  way. Below about 0.000001 their answers aren't judged in 32-bit.
- **An LSTM's or GRU's gradient on NVIDIA** is only held to 0.006% of the largest number in the same table, because that library works out
  tanh and sigmoid to about 0.00001. In float16 an LSTM's on Apple is held to 0.15%, and in bfloat16 to 1.2%, because that is worked out in the program's own format. A small number beside a large one can be further off.
- **64-bit numbers are held to 32-bit rounding.** Apple's GPU has no 64-bit numbers.
- **Numbers too small for their format say nothing.** Training in float16 without a loss
  scaler gives gradients below what float16 can hold, and a right GPU then loses
  part or all of them, as the original one would. The check works out how much can be lost in each
  call. Where that is more than a tenth of an answer, the answer isn't judged. Later calls get the chance to
  show it. For attention over 1,000 positions in float16, with
  gradients of 0.0001, an error of up to 6% in the query's gradient still counts as checked;
  with gradients of 0.00001 on NVIDIA nothing does.
- **Some operations nothing can judge:** sparse tables, tables with rows of
  different lengths, `lstsq`, eigenvalues of matrices that aren't symmetric, an LSTM
  that also drops values at random, and in `myce check` anything over 1 GB. (Of a longer list, as an optimizer has, as many tables are checked as fit.) A checked job that calls one, or that has an
  answer no call could judge, never proves its form, even if its files match: the form
  stays unproven, and the reason a job waits names the operation. Operations that
  only ever gave one value, such as zeros, did agree with the CPU and don't stand in
  the way; the reason names them if the form is refused.
- **Long running sums differ between makers.** NVIDIA adds up a `cumsum` over any dimension but the last one number
  after the other, so rounding adds up too: by up to 0.05% over a million numbers in 32-bit. The check measures that for the call's own
  length and layout, and leaves unjudged what only such adding explains. In 16 bits NVIDIA's
  long running sums are off by 0.1% to 100% where Apple's are right, so a form that uses them is refused.
- **Apple gets some operations wrong,** measured on an M4 with PyTorch 2.16: group norm of numbers that are much alike (2.5% off), histograms of
  16-bit numbers, `lgamma` of small numbers (0.0007%), `digamma` (0.0000016 off, whatever the answer), and fused AdamW in float16. A form that uses them so is refused.
- **NVIDIA gets some convolutions wrong.** Its library works out some 5 × 5 convolutions of
  small images, as in AlexNet, in a faster way that is typically 0.1% off, and up to 4.5% in single numbers. The
  same card is right without that library. Such a form is refused.
- **Matrices taken apart have several right answers.** SVD, `eigh`, QR and LU are
  judged by whether their pieces make the matrix again, have right angles, and
  give the right singular values or eigenvalues. That finds errors above about
  0.0001% of the largest number for each row the matrix has: 0.01% at 64 rows.
- **An inverse or a solution is judged by whether it solves the equations.** Where a matrix nearly has none, right answers
  differ widely, also between processors.

#### Checks in every rebuilt job

How long an error lasted before a drawn check met it. Each row is one or two operations made 2% wrong
during 15 minutes of training a small image network or a small transformer:

| Wrong operation | Apple: average, 90% within | NVIDIA, on a shared machine |
|---|---|---|
| Image network, once a step | 0.5 minutes, 1 minute | 1.5 minutes, 3.5 minutes |
| Image network, a convolution, only with large inputs | 1 minute, 2 minutes | 3.5 minutes, 7 minutes |
| Transformer, once a step | 1 minute, 2 minutes | 2 minutes, 4 minutes |
| Transformer, one of four calls a step | 4 minutes, 8 minutes | 2 minutes, 5 minutes |
| Transformer, layer norm, only with large inputs | 2 minutes, 3 minutes | 6 minutes, 10 minutes |

- **Read them as sizes, not limits.** Apple's rows rest on 2 to 32 finds, NVIDIA's on 1 to 8.
- **What decides it is the processor,** where the comparison runs, and the number
  of kinds of operations. A round of all kinds took about a minute of run time on Apple and 3 to 4 minutes on
  the NVIDIA machine. When other work there wanted twice the cores it has, a round took up to
  half an hour. A larger program needs longer. So does an error in only one call of many.
- **Calling a right operation wrong is rare, but happens.** Of about 65,000 drawn checks, in 32-bit, float16 and
  bfloat16, one did: one number of a convolution's gradient, on Apple. Its cause is fixed. The job then runs again as written.
- **The cost** on Apple was 0.3% (give or take 1.2) for the image network and 1.1% (0.2) for the transformer.
  First calls come on top: up to about a minute of checking at the start.
- **A program told to stop comes first.** Its own handler for the signal runs as soon as the step of the check it met has ended,
  and for a minute after that nothing is checked. One check takes at most 10 seconds for a first call and 30 later, and a step is a fraction of that.
- **No check may cost the job its memory or much time.** One takes at most half of the
  memory the job was granted and doesn't hold at that moment, and no longer than 1% of the time the job
  has run so far. Both are estimated before it starts, and a call that would need more is left out. So a job
  with little memory to spare, or with very large tables, has less of its work checked.
- **Status says how much was checked:** once a run has ended, `myce status JOB_ID` gives the calls that were
  checked, those left unchecked, and how many of the kinds of operations it was seen to use were
  never judged, with the first twenty names (`checks` in JSON). Random numbers and answers that are all one value count as
  never judged. It can't count what it never saw: between checks nothing watches, and of
  a job that is killed the last few counts may be missing, though never an error or an operation nothing could judge.
- **An operation far rarer than one in 5,000 is seldom drawn.** A drawn check waits for that many
  operations at most. Its first call is checked if it comes before the first minute of checking is used up.
- **A real error:** PyTorch 2.11 gets Apple's `layer_norm` wrong by about 4% for numbers around
  0.001. A small test program that comes to such numbers later was stopped 11 to 22 seconds
  after they began. PyTorch 2.16 is right.
- **Short jobs get little from this.** The first calls of most kinds are checked, but a job
  that ends before a round has gone by has seen only some operations again: a few minutes for a
  small program on a free machine, half an hour or more for a large one or a busy machine.
  Many short jobs of a kind add up. The first to meet the error refuses the form for all, and
  those that finished before are marked, but their results may already be in use. Where the
  numbers of short jobs matter, run a sample of them again as written (`--platform`
  and a new `--key`) and compare, or run all of them as written.

Production never gets a result that was made in a rebuilt form, or
from one: submitting it `after` such a job fails with `result_rebuilt`, and the
message says to run that job again with `--platform` and a new `--key`. Each
piece of a fan-out is judged alone. Services and other work without an end
are not checked. All of this needs the [`pour` planner](operations.md#compare-or-switch-the-planner).
The queue setting `rebuild_for` says which GPUs jobs are rebuilt for: none unless listed
(`cuda`, `metal`, `xpu`). `rebuild_projects` limits it to the projects it names. The job may be written for any of the three. `torch.compile` is ignored in a rebuilt form, and `torch.jit` doesn't join operations into one, in checks and in real
runs alike, so both run the same code.
Production jobs, jobs with a pinned card, a `reference` or
`verified_only`, runs narrowed with `--platform`, compiled extensions of one maker (Triton
kernels, FlashAttention, Mamba), pipeline stages, Pixi and `pylock.toml`
environments get no derived variant.

A registered extension gets one when it has a single variant for that maker's
GPU, a qualification check, no setup command, and PyTorch locked in every
environment it uses, sidecars included. All of them are rebuilt. Its own check
and recorded baseline decide, on each card, as they do for the variant its
author wrote: the rebuilt piece runs that check first, and a pass shows the form. Files
the extension expects on the machine but does not declare are not moved, so its
check fails where they are missing. Production still runs only the authored variants, on
the kinds in `myce parity list`.

Placement learns duration and peak memory from comparable jobs per target.
The `pour` planner sizes a job nobody has measured by what others of its kind
have needed, and after one is stopped for memory, by twice what that one had,
or by the most a machine has if that is less but more than it ran out at.
Each later success of the kind halves that raise; for a rebuilt program only
its own successes do. A rebuilt program gets at least what others of its kind
needed in that form, even if it used less as written. Production is sized only by its own runs. A rebuilt
program does not start on a machine that lends less than it has needed, or no
more than it ran out at.
First trials have wide timing uncertainty. When verified routes can start
now and tie on rank, contention and machine scarcity, Mycelium prefers the
lower estimated time to a result, including setup. Equal estimates favor
fewer cards. A job no single card holds gets
several cards on one host from its `memory_gb`. A hard requirement that only
one host meets can move portable work off that host
([scarce-host yield](design-proposal.md#scarce-host-yield)).

## Unified host RAM admission and pressure

Memory is admitted on measured use. A first run starts from its hint or the
host's measured room; later comparable runs are charged what they used plus
measured spread and growth (MY-31). A typed `host_memory_gb` (or CPU
`memory_gb`) is an enforced limit (a cgroup ceiling on Linux, an RSS guard on
macOS), not a reservation. The worker rechecks physical free memory at launch.
When a host runs short, the lowest-tier job lending memory yields through the
normal save path (`memory_overcommit_yield`) before the host runs out. CPU is
admitted the same way: comparable runs are charged their measured average
cores. Status shows each job's charge, limit and basis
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
| Job file, submitted spec | `priority` | `production`, `deadline`, `experiment` | The old name for `class`. It never sets urgency. Write `class` instead |

Change a live job and its pieces with
`myce priority JOB_ID --project PROJECT --priority urgent`. A running one gets
its new share of the processors at its worker's next check-in.
The API accepts `job_priority` on submission and
`POST /api/jobs/{id}/priority` with `{"project":"example","priority":"urgent"}`.
Use the parent ID. A retry with the submission key returns the existing
job at its current level. The next plan considers the change.

Project policy controls eligibility and concurrency. Older documents can
still contain tiers and weights. Move intended preferences to individual jobs.

```yaml
version: 1
projects:
  example:
    max_concurrent: 2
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
store, its disk and its NAS, always keeps them. An empty list, `[]`, leaves only
that. Leave it out to let any machine that lends storage keep them, except
files of production jobs: those stay with the queue unless `stored_on` names a
machine. Files of jobs with `worker_data: ephemeral` always do. A file that
several jobs or projects use goes only where all of them allow it, and an
uploaded file goes nowhere until a job names it. A kept copy that isn't allowed,
or no longer is, is dropped once the one on the NAS was read back, or two others
count. Without a NAS it is dropped once the queue has one, so **files that must
stay with the queue then have only that one copy**. If only machines that may
not keep a file have it, the queue fetches it back first. The rule doesn't
change where jobs run: use `allowed_machines` for that. A machine that ran a
job can still have its files in its cache until the cache needs the room.
An earlier release didn't note whose files are whose. The queue finds that in
its jobs when it starts, and leaves the rest as uploads that nobody named.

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

### Production approval by kind of machine

A project approves, per work identity, the kinds of machine whose outputs
matched its reference (MY-19, MY-51). Keep production targets explicit and
limited to approved kinds. Production
jobs using a registered extension with several variants require an approval
for the actual execution kind. A missing approval can leave the job queued
with `parity_required`. Check the project, extension and kind, then record
the comparison and repeat `myce wait` with the same IDs. Removing approval
protects future starts while running attempts finish. Single-variant
extensions and plain commands still rely on
authored target restrictions (#3123).

In v8, `myce spec check --resolve` checks this approval before offering a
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

While programs on such a machine stall on memory, a CPU job starts only if it
fits in RAM nothing uses, not even file cache. GPU jobs wait until the
stall has passed. At the RAM reserve nothing new starts.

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
