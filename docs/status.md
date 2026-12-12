# Seeing your mycelium

`myce status` shows current work, machines, holds and health. For one job:
`myce status JOB_ID`, `myce wait JOB_ID`, `myce logs JOB_ID`.

<a id="reading-myce-status"></a>

## Reading `myce status`

During an [interactive replica set](services.md#immediate-replica-admission),
`myce status` shows the service name, parent ID and process counts on each
device. `starting` includes sidecar loading. `running` counts started main
commands. `draining` keeps a stopping grant visible through release. Empty
devices show their placement constraint or spare capacity. Counts reflect
current grants. After a placement change, empty devices show `awaiting
placement update` until the next plan commits. Read the same rows in
`myce status --json` under `replicas`. Check the service itself
for connected request capacity.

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

`myce host status HOST [--wait] [--history]` prints JSON for one host. The
default shows worker and device health, running releases, CPU and memory room,
active attempts, pending cleanup, and maintenance holds. It reads room and
custody from the last committed queue state. Add `--history` for the full
maintenance report, including external memory history, device assignments,
fault evidence, and worker telemetry. During a rolling upgrade, the previous
queue still returns its full report by default. Without `--wait`, the command exits 0
when healthy, 3 when degraded (fresh, consistent workers with explained faulty
components), and 1 when worker evidence is missing, stale or inconsistent.
Host problems open `health_alerts`, which a queue `--health-notify` hook
receives ([adapter](adapter.md#queue-health-notification)).

The `findings` array includes a warning when an installed Linux worker's process
lacks `kvm`, `render` or `video` membership that its account already has. When
the host is idle, restart the user service manager itself or reboot the host.
The next check-in with current groups clears the finding.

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

## Idle slot-hours while compatible work waited

`myce status --sections idle` covers the last 168 hours. `idle.slots` gives each
accelerator and CPU pool hours `busy`, `busy_with_work_waiting`,
`idle_with_work_waiting`, `idle_no_demand`, `held` and `unknown`, with the
cause of waiting where known (memory, CPU, disk, staging, storage,
preparation, target, maintenance, fairness). Its totals are MY-52's first
and third measures: `idle_card_hours_while_work_waited` and
`non_production_gpu_busy_share`, the busy share of accelerator time outside
production work.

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
and publication evidence. Use the idle status view for observed slot blockers.

## File-store capacity refusals

HTTP 507 `file_store_capacity` names the bytes needed and free above the disk
floor at refusal time; a worker on the queue's volume frees that room. Finished results free
their space when their retention ends ([files](files.md#how-long-files-stay));
a new submission key frees nothing.

Worker `file_transfer_outcome.state` is `1` for pending, `2` for failed and
`3` for refused. `http_status` and `code` record the response when available.
