# Waiting

Detail for "Wait" and "Status and holds" in [the guide](../SKILL.md#4-wait).
A field your queue doesn't return is unknown, not false.

## Wait

`myce wait JOB_A JOB_B` follows up to 256 jobs; Python uses `client.wait(id)`
or `client.wait_many([...])`. `--timeout` and interrupts stop watching only;
the job keeps running.

- **Stalled job:** `stall.kind: stalled` means its signals went quiet. The job
  keeps running; you decide.
- **Stalled queue call:** calls have no fixed timeout. One fails with
  `queue_stalled` only when the queue stops making progress. Read status once,
  then repeat: reads are safe, and submission is safe with the same key. Honor
  `Retry-After` on 429.
- **Detached completion:** in a T3 thread, a submit without `--wait` wakes the
  thread when the job ends ([T3 binding](../t3-binding.md)). One managed
  observer per user delivers wakes; never start your own detached waits.
  `myce wait --observer-status` shows its health; `--observer-arms` lists
  registrations and `--observer-retire SNAPSHOT_ID` removes a settled one.
- **Long detached job without a wake:** set one check at about twice
  `runtime.last_accepted_seconds`, verifying state or log growth.

A wake or notification is not accepted output; fetch and check results.

## Holds

A waiting job carries one `hold`: `kind`, `owner`, `reason`, `clears`, `next`
and `detail`. Act on `kind` and `owner`, not the wording. Follow
`hold.target_limit.next` when present (your targets limit placement), else
`hold.next`.

- **Yours** (`owner: user`): needs no machine has, a missing input or tool, a
  stale lock, `no_eligible_host` (it lists what each host lacks). Fix the spec
  and rerun with the same entry.
- **Capacity** (`memory_wait`, CPU, card or `disk_headroom`): the job fits
  but machines are busy. Keep waiting on the same job and key.
- **Storage** (`storage_root`, `staging_storage_full`): a mount or the file
  store is unavailable or full. Release finished results you own, or tell the
  host operator.
- **Operator** (`owner: operator`): drains, exclusions, device faults,
  quarantine. Send the job ID, attempt and `kind` to the host owner.
- **Checkpoint target** (`checkpoint_target`): the resume waits for a machine
  of the type that wrote its last save.
- **Cooldown** (`host_cooldown`): after an interruption on one host (a driver
  fault, a staging failure), the job tries other hosts and may retry that one
  when the timer ends. A quarantined accelerator still needs clearing.
- **Placement blocked** (`placement_blocked`): a setting in your spec rules out
  every worker. Fix it; if the fix changes the submission, requeue with the
  printed command and a new key.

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
