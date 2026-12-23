# Seeing your mycelium

`myce status` shows current work, machines, holds and health. For one job:
`myce status JOB_ID`, `myce wait JOB_ID`, `myce logs JOB_ID`.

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
  The queue's web page at `/` shows each machine and job from the same
  document, plus seven-day usage charts when opened with `?sections=usage`.
- Waiting reasons come from one published fleet plan, the plan that makes
  offers, solved for the last committed state. Default, filtered and detailed
  status, `myce wait`, run and history print the same reason and next action.
  `freshness.plan_age_seconds` is the plan's age. A job committed after the plan reads `not yet planned`. If the plan's
  refresh misses the read deadline, the reason is `refresh in progress` and
  `freshness.plan_refreshing` is true. Host fences appear in the machine's
  availability and in `myce host status HOST`.
- `myce status JOB_ID` prints the current state, reason and any hold action.
  For queued or paused jobs, stderr adds the client time, actual starts
  and hold owner. An attempt can be refused before the command starts.
  For a `needs_you` pause, fix what the hold names and read `myce logs JOB_ID` before resuming.
  For failures, stderr gives the same next step as the completion webhook.
- Every view is a rendering of one projection: the committed state and the
  plan solved for it, read once per request. `--history` streams that
  projection's rows one at a time.
- Everything else is the queue's JSON, printed as it arrives. `--json` is the
  compact view (`CompactStatus`); `--sections jobs,machines` prints only those
  sections, with current machine state only; `--history` returns retained
  state (`Snapshot`) including health baselines and fault evidence, or the
  job's whole record with a job ID.
- Active startup windows show the time left to start alongside the placement
  reason. Compact JSON carries `start_by`, `start_window`,
  `start_capacity_budget` and, when paused for capacity, `start_capacity_waiting`.
- `myce status JOB_ID --json`: the job's `hold` (`code`, `owner`, `detail`,
  `next`, `deadline`), grouped `piece_holds` for fan-outs, its resource charges and their basis
  (`resources`, `memory_envelope`, `cpu_cores` with declared, learned and
  charged cores), `runtime`, `application_progress`, findings and attempt
  history. A field the queue doesn't return is unknown, not false.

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
Use both to tell a slow job from a busy machine. The last few seconds before
exit can be missing, and very short runs omit `beside`.

The same hold appears on batch and single-job waits, in health’s `waiting`
rows and on `give_up_at` completions. A parent’s `piece_holds` pairs each
distinct hold with its `count`. The job’s own time limit is independent of
the hold’s automatic action deadline. The existing `kind` and `by` fields
mirror `code` and `deadline`. After expiry, the saved holds describe the
last wait. The job, batch wait and completion carry recovery guidance in
the top-level `next` field.

On a Mac worker, `myce status` also reports a local route failure (for
example a blocked Local Network permission) even when the queue is down.

<a id="execution-elapsed-time-last-accepted-duration-and-application-progress"></a>

## Progress and duration

`runtime.elapsed_seconds` is the current attempt's run time and
`runtime.last_accepted_seconds` how long this kind of work took last time (or
a `reason` it is unknown). Mycelium doesn't predict completion (MY-49).
`application_progress` echoes what the job wrote to `MYCE_PROGRESS_FILE`
(stage, counts, `stale`). Checkpoint `progress` counts saved generations, not
percent. `stall.kind: stalled` means the job's signals went quiet; the job
keeps running.

## Host status

`myce host status HOST` reports the installed role and slice, the
queue's [interactive reserve](operations.md#shared-interactive-hosts) when
configured, maintenance holds, known attempts and quiescence. Add `--wait`
to wait for fresh evidence that all attempts and cleanup have finished.
Use `myce status --sections machines` for the effective role, inventory,
current pool readings and release.

## Queue runtime

`queue_runtime` reports the installed queue's latest self-check: `state` is
`pending`, `fresh`, `late`, `failed` or `unmanaged` (a foreground queue such
as `myce dev`); `session` changes on restart; `failure` is a fixed code. See
the [activation check](operations.md#check-queue-activation).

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

`myce health` labels the fleet's `idle_slot_hours` as current-plan
estimates. JSON identifies their scope as `idle_slot_hours_scope: current_plan`.
The separate 24-hour `idle_opportunities_observed` list gives the first and last
recorded observations in the window for each card or CPU pool on a machine.
The same slot appears once even when several projects could use it. A slot
can still appear after demand clears. Project and job identities are omitted
from these observations. Project-scoped `idle_slot_hours.opportunity`
continues to summarize that project's recorded spans in the last 24 hours.

The retained planner spells cover opportunities that an author could open
by adding a compatible variant or relaxing a restrictive pin. They store
the first and last plans that saw the opportunity. The last timestamp is
the final observation before a spell closes. The queue also retains job-level block
observations and attempt times. These records cannot establish continuous
usable capacity between observations, which decisions missed a feasible
start, or how much time slots spent busy, held, idle without demand, or
unobserved. An empty observation list means the queue has no evidence for
that machine in the window. Historical fleet idle hours require collection
of slot fit and classification over time, with explicit coverage across
missing samples and restarts.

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
