# Owner operations

Read this for machine membership and fleet health, or for a queue-owner write
or release maintenance within existing task authority. Ordinary consumers use the installed CLI/Client.from_installed()
and retain typed setup holds. Never open, print, copy, pass or set fleet
credentials; never source authority env files or extract joining tokens.

## Machines

- **Add one:** run `myce invite` on a fleet machine and paste the printed line
  into a terminal on the new machine. Laptops lend when idle, plugged in and
  cool. Workers can join without a NAS. See the
  [joining guide](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#4-add-each-other-machine).
- **Step away:** `myce leave` stops lending for now.
- **Leave for good:** on the worker, `myce uninstall` waits for work that
  cannot save to finish (`--now` restarts it elsewhere instead), moves
  saving work through its checkpoints, and removes the local service and its
  credential copy. `--dry-run` prints the plan. The worker then drops out of
  fleet status.
- **Host health:** `myce host status HOST` (see
  [host status](wait-and-status.md#host-status)).
  `workers[].machine.shared_host_pressure` shows the probe validity and the
  measured cadence and delivery allowances on a shared host.
- **Native isolation:** after repairing a job-specific path or grant, run
  `myce host clear-isolation HOST`.
- **Queue host load:** on an installed Linux queue host, the hypha row in
  `myce status` shows measured control-plane CPU use beside the cores
  available for admission (`hyphas[].control_plane_cpu_cores` in JSON).
- **Fleet idle time:** `myce status --sections idle --json` reports
  `idle.slots`, the same 168-hour slot totals `myce efficiency` uses,
  including why compatible work waited. Add
  `--idle-intervals --idle-since RFC3339` for one window's target predicates.
- **Storage:** the compact `myce status` hypha line names missing or stalled
  mounts. Keep storage-held jobs queued and route permission alerts to the
  host operator.

## Supported owner-write route

Run on the queue host as the account that can read its installed queue config:

```sh
myce policy get --yaml --config <installed-queue-config> > policy.yaml
# Edit policy.yaml; N is the exported revision.
myce policy set policy.yaml --if-revision N --config <installed-queue-config>
```

Use that same installed --config for other authorized owner writes, such as
`myce host drain HOST --config <installed-queue-config>`.
The CLI resolves credentials internally and preserves installed certificate trust.
owner_authority_unavailable requires the installation owner to restore access;
owner_authority_unpinned requires provisioned HTTPS trust. Retain either refusal;
credential extraction and TLS overrides are not recovery.

## Idle memory rebase

Use `myce host status HOST` to read `external_memory.rebase_progress`
while an authorized rebase is pending. A delivery gap can pause qualified time.
Confirmed activity resets it. Use `last_reset` and `last_delivery_issue` to
match the reason and queue receipt time to the worker check-in. Settlement
clears `rebase_requested_at` and sets `rebased_from`. Follow the
[host maintenance runbook](https://github.com/1kuna/mycelium/blob/main/docs/operations.md)
for the drain, rebase and return to service.

## Release work

Read [operations](https://github.com/1kuna/mycelium/blob/main/docs/operations.md), [current rulings](https://github.com/1kuna/mycelium/blob/main/docs/DECISIONS.md#current-rulings)
and [development gates](https://github.com/1kuna/mycelium/blob/main/docs/development.md) before acting. MY-33, MY-35 and
MY-39 govern healthy production runs, signed/approved rolling updates, exact
custody, stopped unhealthy advancement and operator rollback. An optional
release feature or shorter consumer guide grants no deployment or hardware
authority. Private installation policy and destination bindings stay private.

During a normal upgrade's natural drain, use the current operation ID and host
for an authorized [checkpoint request](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#checkpoint-work-during-a-normal-upgrade).
Check `stop_requests` for the exact attempts and wait for the same operation to
advance after release.

## Mycelium repository merges

Read [the repository merge procedure](https://github.com/1kuna/mycelium/blob/main/docs/development.md#local-merge-proof)
and [current rulings](https://github.com/1kuna/mycelium/blob/main/docs/DECISIONS.md#my-41). Under MY-41, merge on quick
plus targeted tests, run the full suite once per release batch, and fix breakage
forward; no independent review or per-PR full is required. Development gates,
admission and stale custody may be repaired or reset when they block iteration;
protect running production jobs and secrets. Keep actual failed, interrupted and
skipped results. This reference grants no deployment authority.
