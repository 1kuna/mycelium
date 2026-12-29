# Waiting

A field your queue doesn't return is unknown, not false.

## Wait

**Timed machine hold.** Keep submitting normally. Status names the hold and its end. Operators can [set or lift a hold](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#hosts-and-devices).

For a known scratch minimum, set `advanced.disk.min_scratch_bytes` in the
job file. On a worker sharing the queue's volume, a job waiting only for
disk can automatically free space from files already verified on cold
storage. The worker still leaves its disk floor free.
For a shortage inside a worker's reservation, check its kept bytes with
`myce file holdings`. The queue releases redundant kept copies after it
verifies the copies that can stay. See the [storage reservation settings](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#v7-worker-storage-reservation).

A job submitted with or attached to a [completion receiver](../t3-binding.md)
sends it one wake; a job with pieces sends one after its pieces settle. Without
a receiver, nothing wakes you, so wait on the job.
When a job is still active, `myce wait` says it will report the outcome.
For one job, `myce wait ID` and ordinary project commands also show a short
waiting line and a running line if they see those stages. Progress goes to
stderr. `myce wait --summary` and multi-job waits skip the individual stages.
An attached `myce run` and `myce logs ID` show the recorded reason for each retry.
Failed commands include the cause, exit code, available last output and
next step. `myce wait --summary` prints outcome counts on stdout.
For production jobs and jobs with `worker_data: ephemeral`, summary reports
give the cause and exit code on failure, with a `myce logs ID` command when
logs are enabled. Jobs with `logs: none` have no log excerpt.
Save each ID as it is printed, even if that submission then reports an error.
Use `myce wait JOB_A JOB_B` for one outcome after the named jobs settle.
The wait tells you how to fetch retained outputs on stderr.
Add `--out DIR` to fetch verified files for any succeeded jobs. One ID puts
files directly in `DIR`; several put them under `DIR/JOB_ID/`. Fan-out
outputs add the piece key to the path. Use `--verbose` for status, retry
notices and a wait that continues through holds.

Waits recover through queue stalls and restarts. `myce wait` exits 0 on success,
1 on failure or cancellation, 2 on a usage, API or download error, 3 on
`--timeout`, 4 on interruption and 5 when it finds `needs_you`,
`parity_required` or `cant_run_anywhere`, the holds a submitter fixes. For an
actionable hold, resolve it and repeat the wait with the same IDs. After
timeout or interruption, repeat the same wait in the background. Leave off
an explicit `--timeout` to wait until the outcome. A wait ending early
leaves the jobs in the queue. Once the jobs settle, a log read cut short
leaves their verdict intact. An interrupted file download can still end the
wait early.

It also exits 5 once every job still pending has stalled, with the counts,
each stall's evidence and the finished jobs' failures in one report. Jobs that
share a cause share a line. Other running jobs keep the wait open. The
stalled jobs keep running: cancel and resubmit them, or pass `--verbose` to
wait through. Read `myce logs ID` to see the last output.

`myce run` returns the command's own exit code, or 1 for another failed or
cancelled job. 125 means starting, waiting or downloading failed, which can
happen after the command succeeded. 126 means it stopped waiting and the job is
still there. Both print how to continue.

### Stalled or slow

`stall` in `myce status ID --json` and wait replies means a running command
showed no sign of work for more than twice the longest finished run of the
same project and job name, or `20/n` times it while only `n` runs are known.
Signs of work are disk and GPU activity, output, progress-file updates, saves,
and CPU use above a twentieth of the command's own average, since hung
processes often poll. It clears if the job works again. A job waiting on
a stalled upstream names it, and a fan-out stalls when all its unfinished
pieces have.

A job is never called stalled without a finished run to compare with, in the
`interactive` class, or on a GPU whose activity the worker can't
read (Metal, and CUDA through WSL). `quiet_seconds` in job status still says
how long a measured command has been silent. A hung job that keeps printing or
computing isn't detected; put a time limit in the command if you know one.

Jobs that outrank others get the processors first. Time in which other work
kept a job from a processor isn't silence and doesn't count toward its
`wall_time`. Job status gives it as `waited_seconds`. Once it exceeds the same
bound as silence does, the job is reported like a stalled one, but there is
nothing wrong with it: it goes on as the others finish.

While a granted job still installs its environment or repeats its extension's
check, `reason` says what it sets up, for how long, and how long a check has
shown no sign of work. That is never called a stall, and nothing ends the check
by itself: if it is silent for longer than it should take, cancel the job and
resubmit it. A silent check can still be working, for example on a slow read.

### Find the outcome later

`myce status --project PROJECT [--since DURATION]` prints one line of counts
for the project's retained jobs, then what failed or stalled and what to do.
It also lists finished jobs that `must not be used`: they ran rebuilt for another
GPU maker, and a later check found that form wrong. Run them again as it says,
then whatever used their results. In JSON, `rebuilt_by[].refused` says why.

If a guest lane fails to answer a PATH check, the worker retries automatically.
Check the guest service from the worker account if the failure persists.
Keep the queued job and its ID. A successful probe can resume placement.

Python `client.wait(id)` and `client.wait_many([...])` return full terminal Job
records in input order. Pass `verbose=True` for progress and retry notices
or `stop_on_intervention=True` to raise `WaitIntervention` with the affected
rows and the original IDs. `client.download_results(job, destination)` accepts
a returned successful Job, including a fan-out parent.

Other reads, keyed submissions and idempotent cancellations retry a queue
restart until the caller cancels or its deadline expires. Results resume from the received offset and
verify size and SHA-256 before publication. Reuse the same submission key
after an unconfirmed submit.

## Holds

For why a job hasn't started, use `myce status JOB_ID`. Add `--json` for
placement details. `hold.owner` says who clears the hold and
`hold.next` is their next action. When Mycelium owns the wait, let it continue.
Scheduled machine returns are shown when there is one.
`hold.detail` can name the measured requirement or the job it waits behind.
Read `variant_advice` beside the hold for possible changes or a predicted
opening. For a fan-out, check `piece_holds` for the remaining pieces and
their next actions. Check recorded pause reasons before resuming any work.

`portability` reports `eligible_machines` out of `fleet_machines` under the
project's placement policy. Each `blocked` entry names a `machine`, `cause`
(`missing_variant` or `restrictive_pin`) and execution `targets`. A
`placement` entry names the selector `field` and carries `unreasoned: true`
when the selector has no reason. `idle: true` indicates a current opportunity
observed by the planner.

| Code | Owner | Meaning and next step |
| --- | --- | --- |
| `starting` | mycelium | Placed; the launch is in flight. Wait. |
| `preparing` | mycelium | Staging inputs, building the environment or running its check. The detail says whether the environment is being built, is next to be built, or what its build waits for. Wait. |
| `waiting_for_room` | mycelium | First in line for RAM, card memory or cores; the room is fenced for it. |
| `behind_higher` | mycelium | A higher-ranked job needs the same room first. `hold.detail` names it. |
| `faster_elsewhere` | mycelium | A faster route is expected to finish it sooner than a free slower one. |
| `releasing` | mycelium | A stopping attempt still holds resources. The queue is waiting for exact release. |
| `machine_silent` | mycelium | The only fitting machines missed check-ins. Assigned attempts keep their numbers through deploy gaps. After 75 seconds without contact, or 150 seconds during widespread silence, a reachable peer can retry from the last accepted checkpoint. |
| `waiting_for_memory_reading` | mycelium | A fitting worker is checking in. Placement waits for a current host or card memory reading. A job with a saved place keeps its turn during a memory or disk refresh and can still start elsewhere. |
| `memory_headroom` | operator | A worker could not allocate RAM. It can retry when a fresh reading shows more usable RAM or that memory pressure cleared. |
| `disk_headroom` | operator | A worker could not allocate disk space, or the job needs more than it can free now; the detail gives both sizes. The job starts when a fresh reading shows room. |
| `retrying` | mycelium | Requeued after an attempt ended, or a machine could not start the job, including a failed package build. Mycelium tries that machine again after a minute, then waits twice as long each time in a row it fails, up to 32 minutes. A launch that works or a restarted worker clears the delay. Other eligible machines can take the job sooner. |
| `launch_failure` | operator | This machine can't install the job's packages, or its environment build needs repair. `hold.next` names the fix. An eligible peer can take the job. |
| `waiting_on_upstream` | mycelium | Its `after:` producer isn't accepted yet. Check the producer. |
| `paused` | consumer | Resume it when ready, or wait for the pause to expire. |
| `needs_you` | consumer | Fix the spec, inputs, lock or recipe that `hold.detail` names. |
| `parity_required` | consumer | The project hasn't approved this kind of machine. Compare outputs with the reference, then [record approval](portability.md). |
| `cant_run_anywhere` | consumer | No computer attached now can run it, and the reason names what is missing. It starts by itself when one that can joins. To run it sooner, use `myce spec check --resolve`, then add a variant or drop a requirement. |
| `darwin_job_repair` | mycelium | Plain macOS accounts are withheld. Wait for the worker’s next automatic repair. |
| `darwin_job_cleanup` | operator | The same repair step failed again. Give the operator the job ID and hold. |
| `machine_off` | operator | Host or device maintenance. Wait, or ask the operator. |
| `extension_device_hold` | operator | The operator excluded this extension digest from the fitting card. It clears when another eligible device opens or the operator removes the hold. |
| `custody_unconfirmed` | operator | An earlier attempt's reservation lacks exact release evidence. Send the operator the machine and attempt IDs from the hold. |
| `owner_busy` | operator | The owner's machine is switched Off, or the owner's use leaves no room. |
| `project_limit` | operator | The fan-out has reached its `max_concurrency`. A slot opens when a running piece finishes. |
| `storage_unavailable` | operator | A declared NAS root is unreachable. Tell the operator. |

Holds clear themselves or by their owner's action, and send no completion.
Keep the same job and key through every hold. Send holds owned by someone
else to that owner with the job ID, attempt and kind.

An installer cleanup hold retains its RAM until the tree exits. If the
host reports `installer_stop_failed` for a foreground or background
installer, give the operator the host hold so they can drain the worker,
inspect the failed stop, and confirm cleanup before resuming.

The compact machine status counts ended or expired attempts awaiting release
under `release_pending`.

## Why an attempt ended

Use `myce status JOB_ID --history` to trace repeated grants. A grant
withdrawn before delivery spent no execution retry. Read its reason before
attributing time to setup or the command.

`execution_cause` names the operation, class and `code`; `reason` says
what happened. “No command start recorded” means the queue saw no
command start. An attempt can be granted and fail in setup before its
command starts. For a failed parent, read its pieces or stages.

- **Memory stop** (`memory_over_expected`): the attempt went over its
  reservation while the machine's RAM was at its reserve. The job moves with
  the same ID, spends no retry and requeues with double the reservation.
  When no machine has that much, it gets the most one has, if that is more
  than it ran out at. A job that ran out with all the largest machine can give
  fails with `memory_exceeds_fleet`; shrink the working set. A job the kernel
  killed inside its reservation keeps its size and runs again. Each kill in a
  row doubles the wait before the next try, up to 64 minutes. If the hold says the kernel killed
  it several times in a row, it probably needs more than it was given: cancel
  it, then lower its memory use or batch size, or state a larger `memory_gb`.
  Card memory never triggers a stop; an allocation past a card fails inside
  your program.
- **Room for more important work:** On a machine that ran out of RAM, the
  worker stops the least important job, even one inside its reservation. It
  spends no retry and starts again where all of it fits. After three such stops
  in a row there, other programs leave it too little room: it waits longer
  before each next try, up to 64 minutes, and other work is rarely stopped for
  it. Allow a machine with more memory, or make the job smaller.
- **Refused launch:** With logging enabled, `myce logs JOB_ID` shows the build output, then
  `mycelium: launch refused (CODE): ERROR`. A device, tool, storage or
  generic build failure is the machine's: the job runs again elsewhere with no
  waiting period. A missing or invalid save (`checkpoint_floor_missing`),
  input, source, lock or working folder is the job's: it ends `failed`.
- **Your command's exit:** Check `exit_code`. A command ended by a signal has
  no exit code; the reason names the signal. With logging enabled, a
  failed command can include a hint about Python or Node imports, native
  libraries or accelerator support. Confirm the cause in `myce logs JOB_ID`.
  A command that redirects its output can leave the log empty.
  When the failed command kept diagnostics,
  `myce wait` and the completion webhook give the same next step. Run
  `myce result JOB_ID --attempt N --out DIR` for that attempt and
  inspect [the files under kept/](results.md#keep-files-on-failure).

## Classes and preemption

| Class | Use |
| --- | --- |
| `production` | Work a person or customer waits on. Explicit targets, on machine kinds with accepted output parity. |
| `interactive` | A server used live: a live-hardware service, or a local model server for agents. Never batch work. |
| `deadline` | A real owner-set date: `--class deadline --deadline RFC3339`. |
| `experiment` | The default: research, previews, sweeps. |
| `ci`, `test` | Builds and test suites. |
| `batch`, `rollout`, `eval` | Bulk work for dedicated machines. |

Production comes first, then interactive services, then all other classes.
Within each group, `urgent` precedes `normal` and `low` across projects.
Use `myce priority JOB_ID --project PROJECT --priority LEVEL` for a live job.
Its pieces inherit the change, and a running one gets its new share of the
processors within seconds. Submission retries recover the original job.

Free capacity is used first. Low work must support tested saves (`resumable`)
or permit restarting from scratch (`--preemptible`). It yields immediately
when needed and requeues without spending a retry. Production can also
interrupt ordinary work that loses progress. Running production keeps its
room regardless of a waiting job's priority. Disjoint work keeps running.

Read the `stopping` entry in `myce status JOB_ID --history` for the
requesting class and priority at the time of the stop. A `checkpoint requested`
entry records the request only. Verify the saved generation before counting
progress. Repeated `stop: rank` entries with `restart from scratch` mean
the command can lose progress on each interruption. Keep the queued ID
and use [checkpoints](execution.md#checkpoints) for future long runs.

The highest-ranked waiting job fences the room it needs. Lower work
backfills that room only when it finishes first (a learned duration or
`advanced.wall_time`) or can move; the head reclaims movable borrowers when
it starts. Other room stays open to anyone.

On SIGTERM, an interactive job gets its full stop grace to finish its current
request and exit. A job that does not save gets one control window based on
the worker's check-in interval. At equal priority, projects share by recent use.
Ready downstream stages within a project precede new roots, then earlier
deadlines and older submissions win. Fair share alone never interrupts work.

Production with a `start_window` or an absolute `start_by` must start within
it; production without either has no start deadline and waits for room like
any job. Waiting for busy capacity or a
host or card an operator turned off pauses the relative window. So does
waiting for Mycelium to prepare its environment, from the wait for room to
build it through every phase of the build and any retry, and so does the setup
of a grant that still installs its environment or repeats its extension's
check. A machine that has gone silent, or any other granted start that is slow,
uses the window. `start_by` and `give_up_at` never pause.
When a worker withdraws verified wheel-image support after a launch refusal,
protected image grants wait for the worker to prove that capability again.
After an attempt reports a disk allocation refusal, that worker waits for a
fresh reading that shows more disk room. Other workers can still pick up the job.
If an environment setup or installer exits without a specific recovery signal,
the affected worker reports the last completed step. Inspect the build log and
restart the worker after repair. Other eligible workers can still build the recipe.
For a cold isolated Python build, `myce status` shows the bytes needed
and the bytes available above the disk floor. If it reports a larger staging
reservation (`build_reservation_grew`), the installer filled its temporary
volume. Keep the same job. It can retry once the larger build fits, without
spending an infrastructure retry. A separate allocation refusal on the cache
volume waits for a fresh reading with more space.
Infrastructure interruptions requeue work under the same job ID and record
the loss in its history. A command failure still ends the job.

## Job reply fields

`myce status --json JOB` describes the current attempt:

- `spec.job_priority` gives the job’s effective scheduling priority
  (`urgent`, `normal` or `low`). It replaces `priority_policy` in full job replies.
- `attempt`, `machine` and `allocated_devices`: where it runs.
- While a model downloads ahead of a grant, `hold.detail` shows the bytes
  received and an estimated time left once the worker measures a rate.
  A paused job can reuse partial files until disk reclamation evicts them.
- After a result, use `worker_setup.staging_seconds` and `staged_bytes` for
  checkpoint and input staging, including local waits from grant receipt.
  `worker_setup.preparation_seconds` covers the rest of setup until the worker
  records process custody. Queue delivery and later sidecar startup fall
  outside both intervals. Missing timing means unknown.
- For a run slower than usual, compare `disk` (what the job itself moved and,
  on Linux, its `stall_seconds`) with `beside` (busy cores and disk traffic
  from everything else on the machine during the run), and see in `cpu` how
  much processor time it got and how long it waited for more.
- `device_exclusive`: `true` when it holds those devices alone, `false` when
  it can share them; absent before a grant.
- `release_confirmed: true`: the attempt provably released its machine.
  Absent is not proof. The cancel reply's `release` (`pending`, `confirmed`,
  `not_applicable`) covers every attempt of a cancelled job.
- `extension` (`name`, `version`, `digest`): the registered extension it runs,
  from its first grant. It stays after the job succeeds, fails or is cancelled;
  cite this `digest` as the exact extension a finished job ran.
- `environment_preparation`: the worker preparing the next missing recipe
  and its state. A route needs its main and sidecar images ready before it
  can receive a grant. If a worker loses build isolation, the job can use
  ordinary preparation without spending a retry. If the installer fails,
  `execution_cause.detail_code` and `execution_cause.reason` give the
  classified failure and installer exit code. With logging enabled, `myce logs JOB`
  shows the last 4 KiB of installer output. Fleet-token holders can read job logs.
  `package_platform_unsupported` means a package has no build for that machine's
  platform. The job goes to another machine, or fails if none can run it. Use a
  version that supports the platform and resubmit.
  `packages_unsolvable` means the packages can't be installed as pinned on any
  machine, so the job fails on its first try. Change the pins or the Python
  version, update the lock and resubmit.
  `build_lock_timeout` means the installer timed out waiting for a cache lock.
  An installer that exhausts its background RAM allocation can retry when a
  fresh reading supports a larger allocation.
- `memory_attempts[]`, one per attempt in order:
  - `memory_peak`: `host_gb`, `device_gb`, `pools_gb` per pool, and
    `combined_host_gb` on unified memory. Declare from these.
  - `memory_envelope`: what the grant charged, with `source` (`declared`,
    `learned`, `doubled`, `platform_median`, `capacity`, `whole_device`) and
    `pools` (`gib` and `source` per pool).
  - `stop`: `kind` (such as `memory`, `preempt`, `owner`), `outcome`,
    `cause`, and `readings` (the pool sample behind the stop).

For a command with new checkout contents, a RAM `guess` can use retained
runs of the same command. The room wait explains when it does.

Mycelium learns each job's disk use; give hints or a hard `min_scratch_bytes`
in `advanced.disk`. The machine keeps the declared disk for the job until its
command ends.

## Failed jobs

A failed job carries `diagnostic_code` and a `reason` that lists every known
problem; its completion adds `next`. Fix everything listed, then resubmit with
a new key ([submit](submit.md#source-and-keys)). A pieces parent fails once
every piece settles and lists each distinct piece error.

## Portability gaps

`myce status --sections idle` shows the latest plan's cards and CPU pools
with room beside waiting jobs, including occupied cards with usable shares.
`opportunity: true` marks room a job could use after an authoring change.
Read the slot's `owner` and `next`. For Mycelium waits, check `clears` and
`by` when present. Use `myce status JOB_ID` if the queue omits the action.
The fleet summary shows
only the first action and may be reporting a different job or host.

- `missing_variant` — Run `myce portability --all --summary` from the project
  root. Add the missing target, lock its dependencies and test on that kind
  of machine. Check output parity before production use.
- `restrictive_pin` — Relax a job selector only when the work is portable
  and its data can run there. Project policy still applies.
- A declared RAM peak above the available budget calls for measurement.
  Lower the declaration only if a representative peak fits. This advice
  alone does not establish usable room or count as an idle opportunity.

Recheck the changed entry with `myce spec check --resolve --entry NAME`.
The accepted job keeps its submitted requirements.

`myce health` reports how long each CPU pool or GPU sat idle beside ready
work, by reason. Add `--since 72h` for a longer period, or `--until TIME` for
an earlier one. Records go back 7 days. For the same period it counts the jobs
Mycelium itself delayed or broke, by cause.

`myce health --project PROJECT --json` reports each machine's
`blocked_jobs` by cause and `project_opportunity_hours`: the hours a compatible
variant or a relaxed pin would have opened. Hours summarize recorded spans once per slot within
the project. Projects can have
opportunities on the same slot.

## Set priority

Ordinary jobs use `normal`. Set `job_priority` on a job, project entry or whole pipeline in YAML. An explicit `myce run --priority` overrides the entry for a new submission. Use `--priority urgent` when the result is urgent and `--priority low` for spare capacity. Low work needs tested saves or `--preemptible` if starting over is safe. A long suite loses its progress each time, so leave it at `normal`. Change a live job with `myce priority JOB_ID --project PROJECT --priority urgent`. Reserve `--class interactive` for live services.

In Python, pass the same scheduling options to `run_command` or `run_entry` for preview and submission. Use `priority="low", preemptible=True` for safe restarts on spare capacity. Use `class_="deadline", deadline=...` with an owner-set RFC3339 time. A wait timeout only detaches the caller.

## Read what happened

- **Failed.** Follow `next` in the completion event or `myce status JOB_ID`, then use `myce logs JOB_ID` for details. If a background build fails before attempt 1, check `execution_cause.code`, `detail_code` and `build_seconds` in `myce status JOB_ID --json`. An owner-fixable launch refusal fails the job, and the log ends with `mycelium: launch refused (CODE): ERROR` when logging is enabled. Fix all reported causes before resubmitting. Attached runs return the command's failure code when available. `myce wait` exits 1 for failure or cancellation and 5 when the wait stops for a fix or a stall. After fixing a hold, wait again with the same IDs.
- **Stalled.** The job has shown no CPU, disk, GPU, output or saved progress for far longer than finished runs of the same project and name took. It keeps running. Read `myce logs JOB_ID`. If it hangs, cancel it, fix the cause and resubmit. If it is working, continue with `myce wait --verbose IDS`. Give different commands different `--name` values so each is judged against its own history. Queueing, staging and waiting for room never count.
- **Timing.** In `myce status ID --json` a physical attempt’s `started_at` is queue receipt and `worker_started_at` uses the worker clock. Use `worker_setup` for elapsed staging and preparation. Clocks can differ.
- **Queued.** Keep the ID and key. Refresh `myce status JOB_ID` before reporting a delay. Read `hold.next` and `hold.owner` in `--json`. For an `after:` job, `dependency.ready_at` marks when the queue bound the upstream outputs. Compare it with `queued` and `assigned_at` to separate dependency wait from time awaiting a grant. Act on consumer holds, send operator holds to the operator and let Mycelium clear its own holds.
- **Idle hardware with waiting work.** Run `myce health --summary` for grouped queue waits, individual repairs and device obstacles. Use `myce status --sections idle` for each slot's owner and next action. Only a verified capacity change shows what could start now. Respect project and class restrictions.
- **Worker launch busy.** The job stays queued. Mycelium prefers another eligible worker and can retry a sole eligible route on a normal placement pass. Operators can see worker launch refusals in `myce health`.
- **Paused.** Follow the status reason before using `myce resume JOB_ID`. An interrupted wait leaves the job running.
