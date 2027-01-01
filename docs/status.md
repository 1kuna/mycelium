# Seeing your mycelium

`myce status` shows current work, machines, holds and health. For one job:
`myce status JOB_ID`, `myce wait JOB_ID`, `myce logs JOB_ID`. `status` and
`wait` take several IDs.

<a id="watching-it-work"></a>

## Watching it work

`myce watch` opens a live picture of every computer as one body. Each cell is a
computer, sized by its processor cores and filled to how busy they are, with a
ring for memory and a small cell for graphics. Every dot inside a cell is a job.
You see work arrive, get a place, move and finish, and the whole grow or heal
as computers come and go. Below it the same facts are plain lists, with why
anything waits. It only looks: it can't change anything.

- `--phone` lets a phone on your network open it too. Anyone with the printed
  address can look while the command runs.
- `--no-open` prints the address without opening a browser.
- Names start hidden, since they can say whose work it is. **Show names** on the
  page turns them on until you close it.

This is the queue's web page: it is served at `/` (user `myce`, password the
fleet token) and draws `/api/watch`. The queue notes its state for it at least
once a second, so looking never takes the queue's lock.
A reading nobody takes is shown as not measured, never guessed. The comparison
with one computer uses finished runs only, and credits the quickest computer
with the most jobs it ever ran at once. Its history starts when the queue does.

<a id="reading-myce-status"></a>

## Reading `myce status`

For an [interactive service](services.md#placement), `myce status` shows the
service name, parent ID, worker and device. The queue reports `loading` during startup,
`loaded` once the main process starts after sidecar readiness, and
`draining` through release. The relay can still be connecting.
Check the gateway’s `GET /v1/deployments` for model readiness and requests
waiting or being served. Each engine ID opens with `myce status JOB_ID`.

- The first two lines summarize the fleet. The first is the state (`ok` or `attention`),
  the counts of running, waiting and paused jobs and available hyphae, and
  the first thing that needs someone; the second is `next:` and its action.
- Status and wait show the current holds and the last published plan.
  In full fleet status, `plan.at` gives the plan time and `now` gives the
  read time. Host fences appear in machine availability and in
  `myce host status HOST`.
- In a project's folder, plain `myce status` shows that project's jobs and only
  counts the others.
- Jobs that wait for the same reason share one line, and workers on the same
  release share one. A long queue shows its first 12 reasons, and
  `--sections jobs` has every row.
- `myce status JOB_ID...` prints one line per job: its state, for how long or
  how long ago it ended, the attempt and machine, then the reason and any hold
  action. A waiting job also says how often its command really started, since an
  attempt can be refused before that. A failed command adds its own error, so
  `myce logs` is only for the whole log. With `--json` it prints one document
  per line.
  For a `needs_you` pause, fix what the hold names, then resume. If its reason isn't enough, read `myce logs JOB_ID`.
  For failures, stderr gives the same next step as the completion webhook.
- Fleet `--json` returns compact job and machine rows.
  `--sections jobs,machines` selects those sections and includes detailed
  current machine rows. `release_pending` counts ended or expired attempts
  that still await confirmed release. Fleet `--history` includes retained
  compact job rows, the plan, idle slots and detailed machine rows.
- `myce status JOB_ID --history` prints the job's retained event ledger as
  one JSON document.
- `myce status JOB_ID --json` includes the submitted start constraints in
  `spec`, the job's `hold`, grouped `piece_holds` for fan-outs, and
  `application_progress` and `memory_attempts` when available.

For physical attempts, `started_at` records when the queue first learned the
command had started. `worker_started_at` records command start on the worker
clock when available. Clocks can differ. Use queue timestamps for queue
latency and worker durations for setup. A short command may first report
its start with its result.

After the current attempt reports a result, `worker_setup` splits the worker's
own elapsed time at the end of input staging. `staging_seconds` covers grant
receipt through checkpoint restore and input staging, including local waits.
`staged_bytes` counts restored and staged bytes. `preparation_seconds` covers
the remaining setup through recording process custody, including any
foreground environment work. The sum excludes queue delivery and subsequent
sidecar readiness. Older records and attempts without valid timing omit the
object.

`disk` counts what the attempt's processes read and wrote on physical disks.
Linux workers with the I/O controller add operations and the seconds the
attempt was stalled on disk. `beside` is what everything else on the machine
used during the run: busy cores, and disk bytes per second where the host
counts them. It includes staging, builds and services as well as other jobs.
`cpu` is the processor time the command received (`seconds`) and how long it
stood ready while other work had the processors (`waited_seconds`); a failed
job's status says it in words. Use all three to tell a slow job from a busy machine. The last few seconds before
exit can be missing, and very short runs omit `beside`.

On a machine that moves jobs, `stays_why` says why a running job can't move to
another one, for example because it uses the network.

The same hold appears on batch and single-job waits, in health’s `waiting`
rows and on `give_up_at` completions. A parent’s `piece_holds` pairs each
distinct hold with its `count`. The job’s own time limit is independent of
the hold’s automatic action deadline. The existing `kind` and `by` fields
mirror `code` and `deadline`. After expiry, the saved holds describe the
last wait. The job, batch wait and completion carry recovery guidance in
the top-level `next` field.

For an `after:` job, compare `dependency.ready_at` with queue and assignment
times to separate waiting for upstream files from waiting for a worker.
Read `variant_advice` for possible routes, and use
[placement preview](scheduling.md#live-portability-advice) to check a change.

- `device_exclusive` describes a granted device. If absent, check for a grant.
- Cite `extension.digest` for the exact registered extension that ran.
- For pending model downloads, `hold.detail` can show bytes and an ETA.
- In `memory_attempts`, `memory_peak` is measured use,
  `memory_envelope` is the reservation with its source and per-pool GiB,
  and `stop` gives the reason and readings behind an interruption.
- For recipe failures use `environment_preparation` and the
  [installer diagnostics](environments.md#cache-placement-and-failures).
  A background build can fail before attempt 1. Check `build_seconds` for
  build time and `started_at` for evidence that the command started.

On a Mac worker, `myce status` also reports a local route failure (for
example a blocked Local Network permission) even when the queue is down.

<a id="execution-elapsed-time-last-accepted-duration-and-application-progress"></a>

## Progress and duration

`runtime.elapsed_seconds` is the current attempt's run time and
`runtime.last_accepted_seconds` how long this kind of work took last time (or
a `reason` it is unknown). Mycelium doesn't predict completion.
`application_progress` echoes what the job wrote to `MYCE_PROGRESS_FILE`
(stage, counts, `stale`). Checkpoint `progress` counts saved generations, not
percent. `stall` means a running job has shown no sign of work for far longer
than finished runs of the same project and name took. The job keeps running.
Before the command starts, `reason` says what it is setting up and for how long.

Write progress by atomically replacing the file named by `MYCE_PROGRESS_FILE`.
For example:

```json
{"stage_index": 1, "stage_count": 2, "completed": 10, "total": 100, "unit": "records"}
```

### Stalled or slow

Check `myce logs JOB_ID` and the CPU, disk and progress fields. The stall
signal accounts for CPU, disk and GPU activity, log output and progress
or checkpoint updates. It needs comparable history, so use an entry or a
stable `--name` for the workload. Interactive jobs, jobs with logging
disabled, and GPUs without activity readings cannot report a silence
stall. A hung command that keeps computing or printing may look active.

Read `quiet_seconds` alongside `cpu.waited_seconds`. A running job
waiting for CPU can also report a stall when its wait exceeds the
threshold. A downstream job can report a stall in its upstream job. A
fan-out parent reports a stall only when every unfinished piece has stalled.
Setup time appears separately in `reason`. If compact wait
exits 5 for a stall, use `myce wait --verbose JOB_ID` to keep following it.
See the [stall contract](v7/spec.md#22-jobs) for thresholds.

### Find the outcome later

`myce status --project PROJECT --since 24h` counts a project's jobs and lists
what failed or stalled, and the results whose [rebuilt form](scheduling.md#historical-gpu-translation)
was found wrong later.

## Host status

`myce host status HOST` reports the installed role and slice, the
queue's [interactive reserve](operations.md#shared-interactive-hosts) when
configured, maintenance holds, known attempts and quiescence. Add `--wait`
to wait for fresh evidence that all attempts and cleanup have finished.
Use `myce status --sections machines` for the effective role, inventory,
current pool readings and release.

## Queue restart grace

A `queue_stalled` error describes a single client call that went a full
progress window without a queue response or progress. A new status read
reports the fleet as it is now. A worker is silent after one and a half
check-in periods have passed, and its next accepted check-in clears that
warning and marks it fresh. After a queue restart, known workers get the
restart grace to send their first report before they show as silent.

A silent worker gets new assignments when it reports again. Its running
and pre-start attempts keep their numbers through ordinary deploy gaps. After
75 seconds without contact, or 150 seconds during widespread silence, a peer
can retry from the last accepted checkpoint. The original machine keeps the
reservation until the custodian confirms release. See the
[custody model](v7/custody-model.md).

## Spare room for waiting work

`myce status --sections idle` shows the latest placement plan. `idle.slots`
lists cards and CPU pools beside a waiting job, the planner's classification
and an estimate of the current wait's duration. Each slot names the `owner`
and `next` action. A matching wait reason adds its clearing condition
(`clears`) and deadline (`by`) when available. A suggested authoring change
matches the job, machine, slot and cause. When the plan lacks a matching
action, `next` points to the job's status. `idle.devices` diagnoses
unoccupied cards and CPU pools with free cores. A card in use can also appear
in `idle.slots` when its remaining share can fit more work.

`myce health` adds up idle hours from the queue's records. An hour counts
when a CPU pool had a whole core free, or a device had no job, while ready
work waited. A device in use with room to share is left out. `--since` sets
the length of the period (24 hours by default) and `--until` its end, so two
calls compare the time before and after a change. Records are kept for 7 days.
JSON reports the period as `from` and `through`.

Several jobs can wait for different reasons. Each hour is charged to one, the
reason nearest to being solved: something Mycelium can clear, then a shortage,
then a limit or requirement of the job, then a pin, a missing variant and
finally a job that needs another GPU type. `idle_hours_by_reason` lists them
for each machine and slot. `seemed_to_fit` means the planner found no reason
at all, which points at a fault in Mycelium.

For the same period, `myce health` counts the jobs Mycelium delayed or broke,
out of the jobs that had an attempt end. `reliability` in the JSON groups them
by cause. A job counts when an attempt ended in a host fault, when a worker
turned it back, or when the queue lost contact with the machine. It counts
even if a later attempt succeeded. `jobs_interrupted` are those whose command
had already started. A failure that Mycelium recorded as the job's own is not
counted, so the figure can be too low.

`scarce_yields` are stops that gave a scarce machine to a job that needs it.
They follow policy and are not faults. If that job never ran on the machine,
the stop is counted as the fault `unused_scarce_yield`.

`myce health --project PROJECT` reports `project_opportunity_hours`: the
hours a compatible variant or a relaxed pin would have opened for that
project. Projects can share an opportunity, so these do not add up to the
fleet's idle hours.

## Attempt publication timings

Attempt history splits the time from command exit to accepted output into the
worker's upload and the queue's verification and commit, so a slow result can
be traced to one side.

<a id="fault-evidence"></a>
<a id="retained-production-admission-waits-868"></a>
<a id="actual-all-tier-admission-decisions-1158"></a>

## Placement and fault evidence

Job status carries the current placement reason and the next action. Use
`--history` to inspect retained attempt outcomes, including launch, execution
and publication evidence. A queued entry with `grant withdrawn before delivery`
records why the queue withdrew that reservation before offering it to the
worker. Check the attempt number and release evidence when counting starts.
Use the idle status view for observed slot blockers.

An extension can have a passing check in one environment and a later failure
in another. A failure for the same digest, target and current fingerprints
blocks that route until an explicit recheck passes. Check the failing job's
environment first. Ephemeral jobs use an attempt-local home directory.

## File-store capacity refusals

HTTP 507 `file_store_capacity` names the bytes needed and free above the disk
floor at refusal time; a worker on the queue's volume frees that room. Finished results free
their space when their retention ends ([files](files.md#how-long-files-stay));
a new submission key frees nothing.

Worker `file_transfer_outcome.state` is `1` for pending, `2` for failed and
`3` for refused. `http_status` and `code` record the response when available.
