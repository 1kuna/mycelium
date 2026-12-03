# Waiting

Detail for "Wait" and "Status and holds" in [the guide](../SKILL.md#4-wait).
A field your queue doesn't return is unknown, not false.

## Wait

Submit with `--notify` to your orchestrator's notifier and hand back with the job IDs. Workers never wait on, tail or re-check a running job.

The queue sends the event to the [bound orchestrator thread](../t3-binding.md).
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

If the queue cannot deliver a completion event, the completed job exposes a
`finding` while delivery retries, and an exhausted finding after the bounded
retry budget. Repair the registered target before the next submission.

## Holds

A waiting job carries one placement reason in `hold`. Follow `hold.next`.
When a failed job carries a `finding`, its `action` gives the next step.
`hold.detail` can include the measured requirement, a policy fence or a retry
time. Use `myce resolve` to check compatibility before changing a submission.

| Kind | Meaning and next step |
| --- | --- |
| `waiting_for_worker` | Starting soon. Wait for an eligible check-in or an outstanding release. |
| `memory_wait` | Waiting for memory. Keep the same job and key while headroom recovers. |
| `unprepared` | Preparing. Give the worker time to finish preparing software. |
| `upstream` | Waiting on upstream. Check the producer's status and published output. |
| `paused` | Paused by you. Resume the job when ready or wait for the pause to expire. |
| `needs_you` | Review the input, requirements or policy detail. |
| `needs_owner` | Send the job ID, attempt and reason to the host owner. |
| `no_eligible_host` | Can't run anywhere in the current inventory. Check compatibility with `myce resolve`. |

During a rolling upgrade, `worker_capability_pending` means an eligible worker
must report support for a required capability. Keep the same job and key.

Never resubmit, raise shared budgets or run heavy work locally to get around
a hold.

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
and projects share by recent use. Order your own work with `after:` and the
right class, not pauses or held-back submissions.

Production must start within its start window (`start_window`, default 150 s,
at most 1 h; or an absolute `start_by`). Infrastructure interruptions requeue
it at most twice; its own failures don't retry. A critical Mycelium update can
still checkpoint and requeue it (MY-39).

## Production leases

Submit later stages with `after:` up front: drains and upgrades keep a host
able to start them. Open a lease only for stages you can't submit ahead:

```sh
myce fleet lease open --project P --key RUN --for 4h --platform cuda --memory-gb 24
myce fleet lease close --project P --key RUN
```

Reopen the same key to renew. A lease grants no priority and reserves no
capacity. Python: `client.open_production_lease(...)` and
`close_production_lease(...)`.

## Reservations

For isolated validation, use `myce extension check --reserve` or
`myce reserve add SELECTOR --job JOB_ID --owner OWNER --reason TEXT`, not a
pause or higher class. `myce reserve list` shows them.

`myce efficiency` prints the fleet's idle GPU-hours with compatible work waiting,
jobs with unjustified machine names, and measured non-production GPU busy share.
Read `idle.slots` from `myce status --sections idle --json` for the intervals and
recorded placement refusals for each accelerator and CPU pool.
In `myce efficiency --json`, read the three figures under `metrics`. Use the
job's status for its wait reason and attempt history.
