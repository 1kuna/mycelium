# Seeing your mycelium

`myce status` shows current work, machines, holds and health. For one job:
`myce status JOB_ID`, `myce wait JOB_ID`, `myce logs JOB_ID`.

<a id="reading-myce-status"></a>

## Reading `myce status`

- Default text: each machine (`hypha`) with its CPUs, memory, GPUs and
  state, then current jobs. A waiting job shows one hold: its reason and the
  next action. The queue's web page at `/` shows the same lines from the same
  document, plus seven-day usage charts when opened with `?sections=usage`.
- `myce status JOB_ID` prints a single line with the state, reason and next
  action when available. `--history` prints retained job or fleet evidence
  as indented JSON. Selected sections also print JSON, with a text summary
  for `--sections idle`.
- `--json`: the compact view (`CompactStatus`). `--sections jobs,machines`
  limits it; `--section-detail` adds history, curves and fault evidence;
  `--jobs all` pages through history (`StatusJobsPage`); `--history` returns
  retained state (`Snapshot`).
- `myce status JOB_ID --json`: the job's `hold` (`kind`, `owner`, `reason`,
  `clears`, `next`, `detail`), its resource charges and their basis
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

`myce host status HOST [--wait]` prints JSON for one host: maintenance state,
`quiescent`, workers, devices and their health. It exits 0 when healthy, 3
when degraded (fresh, consistent workers with explained faulty components) and
1 when worker evidence is missing, stale or inconsistent. Device faults,
mounts, memory pressure and the shared-host profile appear here and in
`myce status`. Host problems open `health_alerts`, which a queue
`--health-notify` hook receives ([adapter](adapter.md#queue-health-notification)).

## Queue runtime

`queue_runtime` reports the installed queue's latest self-check: `state` is
`pending`, `fresh`, `late`, `failed` or `unmanaged` (a foreground queue such
as `myce dev`); `session` changes on restart; `failure` is a fixed code. See
the [activation check](operations.md#check-queue-activation).

## Queue restart grace

After a queue restart, `restart_grace.active` is true while workers that
haven't reported yet are still given time to reconnect;
`remaining_seconds` shows how long. A silent worker gets no new work until it
reports or is confirmed gone.

## Idle slot-hours while compatible work waited

`myce status --sections idle --json` covers the last 168 hours
(`--idle-since RFC3339` for another start). `idle.slots` gives each
accelerator and CPU pool hours `busy`, `busy_with_work_waiting`,
`idle_with_work_waiting`, `idle_no_demand`, `held` and `unknown`, with the
cause of waiting where known (memory, CPU, disk, staging, storage,
preparation, target, maintenance, fairness). `--idle-intervals` adds
timestamped intervals. `myce efficiency` reads the same history and prints
idle GPU-hours while compatible work waited, retained jobs naming a machine
without a qualifying placement reason, and GPU busy share outside production
activity. The GPU figures cover the last seven days. Older intervals without
activity evidence do not contribute to busy share. `--project` scopes the
named-machine count. `--json` includes retained diagnostic evidence.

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

HTTP 507 `file_store_capacity` names the bytes needed and free at refusal
time, against `--file-store-bytes` and the disk floor. Finished results free
their space when their retention ends ([files](files.md#how-long-files-stay));
a new submission key frees nothing.

## Generated field inventory

Run `go run ./cmd/statusdoc` from the repository root to print the Markdown
inventory for `CompactStatus`, `Snapshot` and `StatusJobsPage`. The inventory
includes reachable types. A field marked `?` can be omitted, and projection
or redaction may affect presence.
