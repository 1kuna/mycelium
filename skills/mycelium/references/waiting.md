# Waiting

Detail for "Wait" and "Status and holds" in [the guide](../SKILL.md#4-wait).
A field your queue doesn't return is unknown, not false.

## Wait

The [bound orchestrator thread](../t3-binding.md) gets one completion wake
per submitted job. For a job with pieces, only the parent wakes the thread
after its pieces settle. Individual pieces and intermediate attempts never
wake the thread.
A `notify_retrying` or `notify_failed` finding means the receiver isn't
taking deliveries; its action says how to re-register it.
For interactive use, `myce wait JOB_A JOB_B` follows up to 256 jobs. Python uses `client.wait(id)`
or `client.wait_many([...])`. `--timeout` and interrupts stop watching only;
the job keeps running.

- **Stalled job:** `stall.kind: stalled` means its signals went quiet. The job
  keeps running; you decide.
- **Stalled queue call:** calls have no fixed timeout. One fails with
  `queue_stalled` only when the queue stops making progress. Read status once,
  then repeat: reads are safe, and submission is safe with the same key. Honor
  `Retry-After` on 429.
After a completion event, fetch and check accepted outputs.

## Holds

A queued job's reason comes from the queue's current fleet plan, the same
plan that makes offers. Status, `myce wait`, the web page and history print
the same reason and `hold.next`. `freshness.plan_age_seconds` is the plan's
age. A job newer than the plan reads `not yet planned`. `refresh in progress`
means the plan was being recomputed when you read; read again. Follow
`hold.next`.
Compact status shows an active startup window alongside the placement reason.
When a failed job carries a `finding`, its `action` gives the next step.
`hold.detail` can include the measured requirement, a policy fence or a retry
time. Use `myce spec check --resolve FILE` to check compatibility before changing a submission.

| Kind | Meaning and next step |
| --- | --- |
| `waiting_for_worker` | Starting soon. Wait for an eligible check-in or an outstanding release. |
| `waiting_for_room` | Waiting for RAM, card memory, cores, or a slot. Keep the same job and key while room becomes available. |
| `unprepared` | Preparing. Give the worker time to finish preparing software. |
| `upstream` | Waiting on upstream. Check the producer's status and published output. |
| `paused` | Paused by you. Resume the job when ready or wait for the pause to expire. |
| `needs_you` | Review the input, requirements or policy detail. |
| `needs_owner` | Send the job ID, attempt and reason to the host owner. |
| `no_eligible_host` | Can't run anywhere in the current inventory. Check compatibility with `myce spec check --resolve FILE`. |

During a rolling upgrade, `worker_capability_pending` means an eligible worker
must report support for a required capability. Keep the same job and key.

Keep the same key and let the owner decide shared budget changes.

For upload, cache, disk or stop evidence, see
[status](https://github.com/1kuna/mycelium/blob/main/docs/status.md). A
`startup_device_oom` records a startup failure on the selected accelerator.
Mycelium requeues the same job and tries another eligible host when it can.

## Classes and preemption

| Class | Use |
| --- | --- |
| `production` | Work a person or customer waits on, as your project defines it. Explicit targets, on machine kinds with accepted output parity (MY-19, MY-51). |
| `deadline` | A real owner-set date: `--class deadline --deadline RFC3339`. |
| `experiment` | The default: research, previews, sweeps. |
| `ci`, `test` | Builds and test suites; may use shared interactive hosts as a last resort. |
| `batch`, `rollout`, `eval` | Bulk work for dedicated machines. |

Free capacity is used first. A higher tier can stop lower-tier work, which is
requeued without a loss charge; resumable work saves first and loses little,
other work starts over, so make long experiments resumable. Deadline stops
only resumable work. Within a tier, jobs order by readiness, deadline and age,
and projects share by recent use and their policy weight. A job from a
higher-weight project that has waited at least one production start window
(150 s, longer when the move costs more) can move a lower-weight project's
resumable work in the same tier; it saves, spends no retry and runs again
elsewhere, and isn't moved this way again for as long as the attempt it lost
had run (at least 30 minutes, at most 2 hours). Lower-weight work that can't save is
never stopped. Order your own work with `after:` and the
right class, not pauses or held-back submissions.

Production must start within its start window (`start_window`, default 150 s,
at most 1 h; or an absolute `start_by`). Waiting for busy capacity, or for a
host or card an operator turned off, pauses the window. That includes an offer
withdrawn because its host or card was turned off, while its release is
pending. This pause ends one hour after the withdrawal; if the host or card
comes back sooner, the release gets a fresh window. `start_by` and `give_up_at`
never pause, so either can still fail the job. Infrastructure interruptions requeue
it at most twice; its own failures don't retry. Explicit host maintenance can checkpoint and requeue it (MY-39).

## Later production stages

Submit later stages with `after:` up front so drains and upgrades can account for them.

## A machine to itself

For isolated validation of one card, submit the job with
`advanced: {exclusive: device}` and a device pin, not a pause or higher
class: it starts on a card nobody else holds, and nothing joins it. For a
check that needs a whole host, use `myce extension check --reserve`.

Read `idle.slots` from `myce status --sections idle --json` for the last
seven days' hours and recorded wait reasons for each accelerator and CPU pool,
and `non_production_gpu_busy_share` for how busy the accelerators were outside
production work.
