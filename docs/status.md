# Seeing your mycelium

`myce status` shows current work, machines, holds and health. For one job:
`myce status JOB_ID`, `myce wait JOB_ID`, `myce logs JOB_ID`.

<a id="reading-myce-status"></a>

## Reading `myce status`

- Default text: two lines. The first is the state (`ok` or `attention`),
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
- `myce status JOB_ID` prints a single line with the state, reason and next
  action when available.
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
- `myce status JOB_ID --json`: the job's `hold` (`kind`, `owner`, `reason`,
  `clears`, `next`, `detail`, `expires`), its resource charges and their basis
  (`resources`, `memory_envelope`, `cpu_cores` with declared, learned and
  charged cores), `runtime`, `application_progress`, findings and attempt
  history. A field the queue doesn't return is unknown, not false.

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

A silent worker gets no new work until it reports again. Running, staging
and preparing attempts keep their numbers during a brief check-in gap.
The queue declares an unreachable worker lost after 75 seconds without
contact, measured from when the queue starts serving if the worker has
yet to check in. The first and subsequent check-ins start a fresh window.
The window covers measured rolling deploys of up to 50 seconds, a 5-second
idle check-in period and 20 seconds of margin. When most of the fleet is
silent, the queue waits up to 150 seconds in case the problem is shared.

At expiry the next queue tick can requeue the work on another machine
from its last accepted checkpoint. A returning worker still has to account
for processes on its own machine before that capacity can be reused.
The queue can restore a verified live tree if it has yet to send a
replacement start. Once sent, the replacement owns the result.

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
