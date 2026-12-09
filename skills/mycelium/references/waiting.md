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

A waiting job has exactly one reason, from the queue's current plan: status,
`myce wait`, the web page and history print the same `hold`. `hold.owner`
says who clears it and `hold.next` is their next action; follow it. When
Mycelium owns the wait, `hold.by` is the time it expects to clear it. A wait
past its `by` is Mycelium's defect and shows in status. `hold.detail` can name
the measured requirement or the job it waits behind. Use
`myce spec check --resolve FILE` to check compatibility before changing a
submission. When a failed job carries a `finding`, its `action` gives the
next step.

| Kind | Owner | Meaning and next step |
| --- | --- | --- |
| `starting` | mycelium | Placed; the launch is in flight. Wait. |
| `preparing` | mycelium | Staging inputs, building the environment or running its check. Wait. |
| `waiting_for_room` | mycelium | First in line for RAM, card memory or cores; the room is kept for it. Keep the same job and key. |
| `behind_higher` | mycelium | A higher-ranked job needs the same room first. Wait. |
| `faster_elsewhere` | mycelium | A faster route is expected to finish it sooner than a free slower one. Wait. |
| `releasing` | mycelium | A stopped attempt is releasing its machine exactly. Wait. |
| `machine_silent` | mycelium | The only fitting machines missed check-ins; the job requeues if they're lost. Wait. |
| `retrying` | mycelium | Requeued after an attempt ended; the next plan places it. Wait. |
| `waiting_on_upstream` | mycelium | Its `after:` producer isn't accepted yet. Check the producer. |
| `paused` | you | Resume it when ready, or wait for the pause to expire. |
| `needs_you` | you | Fix what `hold.detail` names (a missing save, input, working folder, lock or recipe), then `myce resume`. |
| `cant_run_anywhere` | you | Every machine rules it out. Check with `myce spec check --resolve FILE`; add a variant or relax a requirement. |
| `machine_off` | operator | Host or device maintenance. Wait, or ask the operator (`myce host on`). |
| `owner_busy` | machine owner | The owner's machine isn't lent, or the owner's use leaves no room. Send the job ID and reason to the owner. |
| `project_limit` | policy owner | The project's policy limit or the fan-out's `max_concurrency` is reached. Wait, or raise the limit. |
| `storage_unavailable` | operator | A declared NAS root is unreachable. Tell the operator. |

Keep the same key and let the owner decide shared budget changes.

For upload, cache, disk or stop evidence, see
[status](https://github.com/1kuna/mycelium/blob/main/docs/status.md). A launch
a machine can't make (a device, staging or build failure) ends that attempt
as the machine's fault and the job runs again, on the same machine too when it
is the only one, with no waiting period.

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
higher-weight project that has waited longer than a move costs (the measured
save plus setup elsewhere) can move a lower-weight project's resumable work in
the same tier; it saves, spends no retry and runs again elsewhere. After two
such stops a job runs at least its move's cost before it is moved again.
Lower-weight work that can't save is never stopped. Order your own work with `after:` and the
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

To prove what an accepted attempt ran, read the job reply
(`myce status --json JOB`, or the client's job GET): `attempt` is the
attempt it describes, `release_confirmed: true` proves that attempt released
its machine (absent is not proof), `extension.digest` (with `name` and
`version`) is the registered extension it ran, and `device_exclusive: true`
with `allocated_devices` shows it held those devices alone.

Read `idle.slots` from `myce status --sections idle --json` for the last
seven days' hours and recorded wait reasons for each accelerator and CPU pool,
and `non_production_gpu_busy_share` for how busy the accelerators were outside
production work.
