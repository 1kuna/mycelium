# Queue maintenance reference

Use the [commands below](#queue-maintenance) with installed queue authority.

## Exclusion semantics

Selectors are literal: `host=HOST`, `kind=gpu` (all accelerators, including
CUDA, XPU, Metal and dev fake devices), `platform=PLATFORM`, or
`host=HOST;devices=DEVICE,DEVICE`. A host can qualify either kind or platform,
for example `host=compute-a;platform=cuda`. Quote selectors containing `;` so
the shell passes them as one argument. Device lists accept displayed IDs or
stable identities, resolve them to physical identities, sort and deduplicate
them, and print the durable selector. Use that printed selector for removal,
especially after a worker's ordinals change or devices leave inventory.
Kind/platform settings remain in force for future matching devices and hosts;
they are not expanded into a snapshot of today's inventory.

These queue-owned settings persist in SQLite across restarts. They reuse the
per-device admission fence below: new placements and unstarted launches avoid
excluded components, while Started attempts and active model calls finish.
They require no worker restart or configuration edit. A host's GPU exclusion
leaves its CPU work and RAM allowances available. Whole-host exclusion calls
the existing host drain transaction, covering CPU, RAM and accelerators together.
Adding a whole-host exclusion to an already drained/disabled host is refused;
manage that existing maintenance with `myce host` instead. Remove the host
exclusion to resume its drain. If another operator has since drained or disabled
the host independently, removal leaves that maintenance intact. `host resume`
cannot bypass an active whole-host exclusion.

`myce status` (CLI, JSON and web) and `myce exclude list` show each active
selector, reason, queue timestamp and `set_by`. `--by OPERATOR` supplies the
attribution; it defaults to the current OS username. This is an operator-supplied
label under the existing shared fleet-token authority, not a separately verified
login. The commands reuse installed pinned operator authority. The CLI resolves
the selector and reads its revision before editing; a competing edit is rejected
as stale. API clients use `GET /api/exclusions/resolve?selector=...`,
`GET /api/exclusions`, and `POST /api/exclusions` with `action` (`add`/`remove`),
the resolved `selector`, `set_by`, `if_revision`, and optional add `reason`.
The API retains inactive revision records; `exclude list` displays active ones.

Exclusions combine additively with each other, per-device disables and host
maintenance. Removing one restores only capacity not withheld by another fence.
Use the CPU/RAM allowances under [CPU capacity and allowances](host-capacity.md#cpu-capacity-and-allowances-r1)
to reserve a chunk of those resources; there is no new CPU/RAM slicing protocol.
`myce host budget HOST --cpu-budget-cores N --memory-budget-gb GiB` durably changes
the queue's allowances while the host is drained. Resume after the change and
allow worker views to acknowledge the policy. Zero CPU budget means automatic
capacity minus reserve, not zero available cores; RAM budgets must be positive.

The `exclude add|remove|list` shape keeps host, fleet and list selectors in one
small command family. The [single-device controls](#set-aside-one-accelerator) remain available as the
original independent per-device setting.

## Device maintenance, placement and drain semantics

`DEVICE` is the displayed inventory ID (for example `0`) or its stable
`identity` from `myce host status HOST`. The CLI resolves it to the physical
identity before submitting a conditional edit. The queue persists the policy
by host, platform and identity in SQLite, independently of ordinals, worker
sessions and health reports. Queue and worker restarts preserve it; an index
reused by a different physical device does not inherit the old disable.
If an inventory identity is missing or ambiguous, inspect host status and use
the stable identity rather than guessing an index. Workers without a stable
inventory cannot use this control.

Disabling admission preserves Started batch attempts, running preparations,
engines and active calls. It withdraws unstarted batch offers and refuses new
batch placements, calls, engine launches and device-specific preparation
launches on that device. Model-cache copies use shared host storage and remain
allowed. Healthy siblings retain their budgets and CPU work
remains eligible. Existing work can still finish or stop under ordinary
cancellation, failure and priority rules. This command does not edit the
worker installation/configuration and needs no restart. Host drain/disable
remains an independent fence; enabling a device does not resume its host.

Host status returns `device_maintenance` records with identity, reason,
`updated_at` (injected queue time) and revision. CLI/web status lists disabled
devices, including retained policies for absent devices. Enable clears the
reason but keeps a revision record. Mutations use the same installed operator
authority as host drain. The CLI reads the current per-device revision and
sends `if_revision`; a concurrent edit is rejected as stale, never retried
blindly. API clients post `action`, `platform`, `identity`, optional `reason`
and required `if_revision` to `/api/hosts/HOST/devices/maintenance`; revision
zero means no prior record. Device edits preserve the host drain owner's
receipt and timestamp.

`host placement` changes the queue-owned policy for a physical host, including
all its worker/device views. It can be changed while enabled, persists across
queue restarts and worker sessions, and cannot be overridden by check-ins.
The default is `last_resort: false`. When true, ordinary admissible hosts rank
first, followed by last-resort hosts; MY-18 value ordering remains unchanged
within each group. For model calls, a ready or loading engine on a last-resort
host beats a cold ordinary host (readiness before value). If no ordinary host can admit the work in the current plan,
fallback is immediate, with no waiting or reservation. Fairness, priority,
preemption, eligibility and cleanup custody retain their existing rules.

`host status HOST` reports `policy.last_resort`; status API machine rows expose
`last_resort` when true, and CLI/web status labels the host's placement policy.
Queued job `reason` and the assigned attempt's `timing.placement_reason` explain
last-resort fallback and retain the value-ranking explanation. These reasons are
diagnostic text.

Drain preserves Started work. Disable with `--stop` requests bounded stops of
exact current attempts, preparations and engines. Issued preparation plans count
as work before delivery. Every launch rechecks queue authorization; drain cancels
unstarted plans, and started preparations retain custody until exact completion.
Upgrade queue and workers together for the current launch-gate protocol. Planned maintenance does not
consume infrastructure retries; cancellation and independently observed stage
failures still take precedence. A successful mutation is durable policy
acceptance. `--wait` requires drained/disabled state, fresh consistent known
workers and zero work, preparations, engines or pending cleanup. Timeout and
missing reports leave custody unresolved. Resume does not discharge old work.

## Outages and control timing

During queue outage, no maintenance mutation or new Started authorization can
succeed. Inspect owned work before using separately authorized service/container
tools. Preserve results and custody for reconnect; there is no offline release
guarantee. Consumer cancellation and application health remain independent.

Launch authorization and the separate Started hand-off each use the normal
ten-second control-request budget. Measured queue-lock waits reached 3.54 seconds,
exceeding the former three- and two-second deadlines. The standard budget admits
these bursts without retrying or opening either gate before a positive reply.
An unreachable queue still fails within ten seconds per request; the longer wait
costs at most seven/eight extra seconds at the respective boundaries. Exact
attempt, session, cancellation and placement checks remain authoritative.
The local exec-receipt budget starts afresh after Started approval. Authorization
failure remains an infrastructure interruption under the bounded retry policy.

A check-in from the current accepted worker session counts as contact before
waiting for the queue lock, for at most 30 seconds from its arrival. Request
cancellation retains only that original bounded credit, so a client deadline
during queue contention does not turn queue delay into worker silence (#343).
It neither refreshes `LastSeen` nor extends the arrival deadline. A noncancelled
rejection removes pending credit. An accepted check-in refreshes contact when
processing finishes. A report rejected by later validation
can therefore delay loss detection by at most 30 seconds, without refreshing
`LastSeen`; an unauthenticated or mismatched-session report receives no pending
credit. Queue capacity limits still require separate correction; start requests
that exceed their ten-second budget remain bounded failures.

Status capture batches retained fan-out cancellation membership once per capture,
including removed waves and consumers. It reuses that read-only view for scope
and release checks instead of repeatedly scanning all retained jobs/submissions
under the queue lock. The view is discarded after capture; exact execution
acknowledgements still determine release, and elapsed time never proves cleanup.

The queue emits one `event=slow_launch_authorization` line for an authorization
taking at least 500 ms. `duration_ms` covers the authorization, including the
checkpoint probe, queue-lock wait and persistence; `mutex_wait_ms` isolates waiting
for `q.mu`, and `sqlite_commit_ms` measures the SQLite commit itself (excluding
statement execution and state serialization). `ok` reports authorization success.
The line contains no worker identity, payload, filesystem path or transport error text;
it is written after releasing the queue lock. These timings are diagnostic wall
time, independent of the injected scheduling clock.

`event=slow_queue_mutex_hold` identifies expensive queue updates (including Tick,
check-ins and scheduling), status projection and batch-log retention. Every hold
is measured; the local service distribution controls which diagnostics are
emitted (`sample_every=1`). `operation` names the code operation and
`duration_ms` excludes acquisition. Logging and operation-name resolution happen
after unlocking without request identifiers. Absence of a line does not rule out
contention. These measurements use diagnostic wall time, never the scheduling
clock.

Update holds also report `records_snapshot_ms` (undo records and in-memory
snapshots), `usage_accounting_ms`, `fn_body_ms` (mutation plus health/maintenance),
`persist_commit_ms` (usage writes, state serialization and SQLite commit), and
`notify_ms` (wake notification and final commit/rollback bookkeeping). These
non-overlapping phases cover the measured hold, including failed updates.
Persistence additionally reports `persist_marshal_ms` (dirty-record encoding
and fragment preparation), `persist_sql_ms` (transaction setup/usage
writes and state statements), and `persist_sync_commit_ms` (SQLite commit with
FULL synchronization, not isolated fsync). `persist_payload_bytes` and
`persist_records` count changed state payloads/rows submitted to SQL; they exclude
usage payloads, SQL keys, WAL page overhead and later checkpoint writes. Failed
transactions can report attempted writes. These subphases do not include every
comparison or post-commit bookkeeping step in `persist_commit_ms`.

From the incremental-persistence release, normalized state v2 separates fields
larger than the database's own page size from small control fields. Unchanged
payload fields remain in place; keyed live answers reference their committed job
and retain a complete answer when that job is removed. All fields, removals and
the format marker commit atomically in the existing FULL-synchronous transaction.
Startup reads whole-state and normalized-v1 databases and converts them once;
older readers refuse v2 instead of silently losing fields. Preserve a compatible
binary with the backup when planning recovery; do not open v2 with an older binary.

Normalized state v3 stores each machine in its own record. Transaction mutators
explicitly journal jobs, machines and catalog entries before changing decisions;
unchanged records are neither cloned nor encoded for change detection. Derived
reason text and temporary measurement labels have separate in-memory journals.
Startup upgrades v2 in the same atomic FULL transaction as its first decisions.
A failed upgrade retains the previous layout and marker. Readers predating v3
refuse the new layout; recovery needs a compatible binary or a consistent backup
from before the upgrade.

A transaction runs the full maintenance planner once. Check-ins keep that pass
before assignment so deadline, loss and custody fences still apply to every
new offer. Fan-out, dependency and pause decisions then reach a fixed point
through a transaction-local worklist of changed jobs and their relations,
including changes made after planning. The final closure runs before efficiency
accounting and the same atomic FULL commit. A rejected transaction rolls back
the whole closure. Repeated maintenance requests settle that worklist without
repeating inventory-wide planning. Host-hold target/preemption planning runs
once; release-only finalization can clear a hold after the transaction's last
custody change.

Exact launch and Started gates (`/api/workers/launch`, `/api/workers/started`)
run the same time and custody fences. The fleet-wide planning pass (model-call
admission, release planning for the waiting set, display reasons) grows with
the waiting set (#2179). It can change a gate's outcome only by preempting the
gate's own attempt for strictly higher-tier demand, or by admitting a model
call. A gate runs planning only while such demand is waiting, for example after
a priority policy change makes queued work outrank the attempt. Otherwise it
runs fences only, rechecks its own attempt, session and admission, and leaves
other planning to the next check-in, one-second tick or submission.
`BenchmarkLaunchWaitingScale` measures gate hold and latency against
the waiting set. `TestLaunchGateDecisionEquivalence` freezes a launch workload's
directives, gate outcomes, refusal fences and final placements.

`BenchmarkCheckinPersistence` reports control-hold and persistence phases,
changed payload bytes and private-fixture WAL growth for retained-history and
768-input-manifest workloads. It uses real SQLite commits and an injected queue
clock. WAL recycling is disabled only for that disposable measurement; neither
benchmark timings nor WAL growth establish live physical write rate or freshness.

## Opt-in live queue profiling

Start the queue with `--debug-listen 127.0.0.1:7332` to enable a separate
`net/http/pprof` listener. It is **off by default** and accepts only literal
loopback IP addresses (IPv4 or IPv6); wildcard, hostname and non-loopback binds
are rejected. Neither the fleet API nor its joining listener serves profiling.
Once enabled at startup, operators can profile the running queue without a
restart. An already running queue without this flag needs a future authorized
release/restart before profiling is available; there is no remote enable switch.

The debug listener has no fleet authentication. Local users can access it;
profiles and `/debug/pprof/cmdline` can contain sensitive process information.
Keep profiles private, restrict local access to the queue host, and never publish
raw profiles. Access from an operator machine through SSH forwarding, using your
configured SSH alias for the queue host:

```sh
ssh -N -L 127.0.0.1:17332:127.0.0.1:7332 QUEUE_SSH_ALIAS
```

In another terminal on the operator machine, capture one short CPU profile and
one heap profile. These commands write profiles locally, with private permissions,
without writing queue state or copying credentials:

```sh
umask 077
curl --fail --max-time 45 -o queue-cpu.pprof 'http://127.0.0.1:17332/debug/pprof/profile?seconds=10'
curl --fail --max-time 45 -o queue-heap.pprof 'http://127.0.0.1:17332/debug/pprof/heap'
curl --fail 'http://127.0.0.1:17332/debug/runtime'
go tool pprof -top /path/to/matching/myce queue-cpu.pprof
go tool pprof -top -inuse_space /path/to/matching/myce queue-heap.pprof
```

For capture directly on the queue host, use port `7332` instead of `17332` and a
private operator-owned output directory. Use the exact queue binary for symbols.
Profiling adds CPU, memory and response latency load: take a short capture during
the observed slowdown, one at a time, and compare queue timing logs before and
after. Heap capture above does not force GC; avoid `gc=1` during a latency incident
because it forces a collection. Stop the SSH tunnel when finished.
`/debug/runtime` reports cumulative `gc_pause_total_ns`, `gc_cycles`, current
`heap_alloc_bytes`, `heap_inuse_bytes`, `heap_sys_bytes` and goroutine count.
Reading these runtime statistics can itself briefly pause the process; they are
collected only on a debug request, never under the queue mutex.

## Validation reservation semantics

Acquisition is serialized with placement, launch and Started. Cached unstarted
offers are withdrawn using planned maintenance cleanup without spending an
infrastructure retry. Started commands/calls and started preparations continue.
Device reservations retain sibling-device and CPU capacity. They do not change
host drains, device maintenance, exclusions, budgets or production-hold policy;
automatic or conditional release removes only the reservation's own fence.

The authenticated API is `POST /api/reservations` with
`{id, selector, job, owner, reason, max_lifetime}`, `GET /api/reservations`, and
`POST /api/reservations/{id}/release` with `{if_revision, reason}`. Keep the
returned ID, canonical selector and revision. Retrying the same ID and binding
does not renew or resurrect it; a different binding is stale. The owner is
attribution under existing operator authority, not another authentication role.
Runtime checks may include the same options under `extension_check.reserve`
on `POST /api/jobs`; the job and reservation commit or roll back together.

Queue SQLite persists the binding, stable target, original expiry and release
receipt. Success, failure and cancellation release it automatically only after
**every known attempt** and its Started preparations have confirmed physical
cleanup. A terminal result, elapsed stop grace, missing worker or queue restart
never proves cleanup. Status
distinguishes `draining`, `ready`, `in_use`, `waiting_for_release` and `released`,
and shows `reserved for OWNER: REASON` plus pending work/evidence.

Whole-host reservations for CPU validation wait for host work and physical
cleanup, but do not wait for GPU admission to become enabled. A shared interactive
host's profile deliberately excludes GPUs; that does not prevent its native CPU
validation from becoming ready. Ordinary CPU, environment and owner-pressure
admission checks still apply.

The maximum lifetime bounds a never-ready admission fence as well as lost
bindings. If a reservation has never been ready and its bound job is still
queued with no retained execution or preparation custody, expiry marks it
`expired`: other jobs regain admission, while the bound job remains queued.
Explicitly release that record before reserving the validation again. Same-ID
replay never renews it. `ready_at` records the first observed ready transition;
`expired_at` records admission expiry, **not physical release**.

Once ready, preparing or running bound work and unconfirmed cleanup retain the
reservation beyond its lifetime. Status reports `reserved past max lifetime`
with the blocking reason; expiry never cancels work or confirms physical release.
An absent binding with no retained execution custody releases with the visible
reason `maximum lifetime elapsed`. A terminal bound job releases after every
attempt physically releases. Independent drains and exclusions still apply.
Conditional operator release changes only the reservation's admission fence and
requires its observed revision and a reason. Use indefinite `exclude`/host
maintenance for an operator-controlled hardware hold instead.

Laptop proof uses the real API and command runner with fake inventory. Start
`myce dev --workers 1 --fake-gpus 2` and use its printed queue settings; add a local
example such as `examples/extensions/http-stage`, then run
`myce extension check --reserve http-stage@1` and inspect `myce reserve list`.
No GPU is needed. `TestReservationDev` additionally queues ordinary work on the
reserved fake device and proves it runs after the bound validation releases;
`TestExtensionAgentDevEndToEnd` exercises the CLI flag with the real check runner.

## Host maintenance contract

Maintenance is a durable queue record keyed by the physical `host_id`, shared
by every device and worker view of that machine. It survives checkin, queue
restart and worker rejoin. It is independent of the worker's `disabled` report
and project/job allowlists.

```sh
myce host drain HOST [--wait] [--timeout 30s]
myce host disable HOST [--stop] [--wait] [--timeout 30s]
myce host resume HOST
myce host status HOST [--wait] [--timeout 30s]
myce host budget HOST --memory-budget-gb 64
```

These commands use the authenticated queue (`MYCE_QUEUE`, `MYCE_TOKEN`, or
`--queue`/`--token`), run as an ordinary account and print JSON. They require no
local exclusion proof or consumer-specific integration. Drain and disable both
block new placement, preparation and Started authorization across the host.
Drain lets already-authorized attempts finish. An assigned attempt that has not
passed Started is withdrawn through the existing stop channel; it retains its
preparation/create custody until exact cleanup. `disable --stop` additionally
stops every kind of host work through the same obligation enumeration used by
wait: batch attempts and their sidecars, exact model calls and engines, and
session-owned environment builds and model preparations. They share a persisted
stop deadline of two minutes, which repeated stop requests cannot extend.
Engine unload is forced at that deadline even with in-flight calls. Drain and
disable without stop let existing preparations finish while admitting no new
ones. Admission acceptance or deadline expiry is not evidence of physical
release; wait still requires exact cleanup. Resume restores eligibility
transactionally.

Queue-requested stops carry `planned_host_maintenance` on the exact copy. They
requeue the same job without consuming production infrastructure retries or
infrastructure losses, including when cleanup, loss detection or restart
happens later. The cause never transfers to the next attempt. Cancellation
still wins; observed independent command failure, OOM or sidecar/readiness
failure still fails production immediately. Started attempts get their
original-length start window on requeue; an unstarted attempt keeps its
deadline. Retries can wait on the maintained host or use another eligible host,
subject to ordinary deadlines. The [two-infrastructure-retry
contract](../jobs.md#scheduling-and-results) still applies
to other causes.

The queue bootstraps the memory allowance once from the first worker report,
including zero for an uncapped laptop. Subsequent reports cannot change it.
`host budget` or `drain|disable --memory-budget-gb GiB` sets a positive
allowance only while drained/disabled. Every worker view receives the policy
and must report it consistently before new work starts. Lowering it keeps
existing attempt charges and exposes aggregate RAM debt; it does not resize a
running attempt's ceiling or release resources. Qualification remains
`UNQUALIFIED` until separately authorized native measurement. Sidecar
ceilings and total per-attempt charges are unchanged.

Status reports policy, known worker freshness/device identities,
allowance/mismatch, aggregate RAM/debt, attempt identities, preparations,
sidecars/engines and pending releases/daemon cleanup. All previously known
workers remain required after loss or restart; a never-reported host has unknown
health. Plain status prints the snapshot and exits nonzero for incomplete health. `--wait` exits zero only while drained/disabled with fresh, consistent
worker evidence and zero known attempts, preparations, sidecars, releases and
cleanup. Queue outage, missing/stale reports and timeout cannot satisfy it or
discharge custody. This is queue-observed quiescence, not an offline hardware
handoff guarantee. Offline intervention uses separately authorized service and
container tools after inspecting owned work.

Queue maintenance is the sole host admission authority. There is no local intent,
worker registry, host revision/CAS, last-close, exclusion observer, session-wide
discharge, privileged controller, rest envelope or reconcile timer. Ordinary
binary execution as root is refused before reading flags, configuration or secrets.
Each worker uses its own spool and reports exact session/attempt custody. Queue
policy reaches workers through the existing authenticated checkin reply. There
is no local allowance configurator or local-budget fallback.

### Admission and release

Queue maintenance serializes placement and Started with cancellation and durable
queue state. Every batch payload needs the current exact-attempt Started response.
A grant already accepted can race a later drain/disable; it retains its charge and
stops through the ordinary queue protocol when requested. No offline file or root
proof can supersede that queue transaction.

Known executions, preparations, model engines/calls and pending daemon operations
remain visible through `host status HOST`. `HostRelease` and the work enumeration
retain unknown custody after loss, stale reports or restart. Only exact completion,
release acknowledgement or cleanup of the immediately previous worker session
settles that custody. Timeouts, an empty inventory and service exit alone do not.
The same cleanup handles native groups and their sidecars.

Worker binary upgrades preserve detached live attempts (MY-55); drain naturally
when exact takeover cannot be proved. Use `disable --stop --wait` when an
operator explicitly needs active work stopped.
Resume explicitly when ready. There is no offline handoff certification: during
queue outage use separately authorized service/container tools after inspecting
owned work, preserve pending results, then reconnect for exact reconciliation.

## Queue maintenance

All commands use the authenticated queue and run as an ordinary account.
On an enrolled machine they read installed authority and keep its certificate
pin, like `myce status` and `myce cancel`, so no operator token handling is needed.
For owner writes, use the queue-host `--config <installed-queue-config>` route in
[live project policy](#change-live-project-policy). Never source env files or set `MYCE_TOKEN` by hand. Explicit
`--queue`/`--token`, `MYCE_QUEUE`/`MYCE_TOKEN`, `--config` and `--joining-file`
still select the endpoint or authority.
Use the physical host ID shared by all device workers:

```sh
myce host drain HOST --wait --timeout 30s
myce host disable HOST --stop --wait --timeout 30s
myce host status HOST
myce host budget HOST --dry-run
myce host budget HOST --memory-budget-gb GiB
myce host rebase-memory HOST
myce host placement HOST --last-resort=true
myce host placement HOST --last-resort=false
myce host role HOST --role node|services|interactive
myce host resume HOST
```

The role (MY-45) selects how host RAM capacity is measured; see
[host roles](host-capacity.md#host-ram-admission-and-ceilings). It
defaults to `node`, applies while the host stays enabled, and keeps any drain.

Use `myce host budget HOST --dry-run` to see the current room and its
operands on a dedicated host, or the measured-basis preview of a shared-host
allowance. It reads queue status without changing policy or requiring a
drain. A positive `--memory-budget-gb` sets a manual cap on a dedicated host.
Use `--memory-budget-gb 0` while drained or disabled to return to live
admission alone. Shared hosts retain a positive allowance.

After a lasting change to a host's idle RAM footprint, use the
owner-authorized `myce host rebase-memory HOST` while the host is drained or
disabled. Keep the worker checked in and the host drained for an hour of
qualified idle readings. The prior idle margin and RAM owners' hold remain in
force while samples accumulate. Brief delivery delays and worker-session
changes preserve progress. A gap longer than the fleet freshness limit pauses
the count until qualified samples return. Confirmed activity restarts the hour
and retains the highest qualified reading so far. Resuming early cancels the
pending rebase.

Run isolated probes and operator test commands through `myce dev` or
`myce dev -- COMMAND`. While that runtime runs beside the managed worker,
its host RAM readings stay available for live pressure checks and are excluded
from external memory history and idle rebase qualification. Close the dev
runtime before starting a continuous rebase window.

Use `myce host status HOST` to read `external_memory.rebase_progress`
while the request is pending. It reports qualified time and the last reset and
delivery issue, with the worker, receipt and processing times, prior qualified
sample, and gap limit. Settlement clears `external_memory.rebase_requested_at`
and sets `external_memory.rebased_from` to the start of the new baseline.
Then use `myce host resume HOST` to resume admission. The new
window retains the measured idle peak, and an existing RAM owners' hold uses
the peak from the fresh evidence. Any later higher idle reading counts
immediately. A reserve change is already reflected on check-in.

### Set a queued job's host RAM charge and limit

```sh
myce job resize --project NAME --host-memory-gb 11 --by REQUESTER --reason 'measured host RAM use' JOB_ID...
```

Use full job IDs and the owning project. The value in GiB becomes both the
scheduling charge and the hard limit for subsequent attempts. Placement still
requires the charge to fit in live room and within any configured cap. IDs, submission keys, priority and dependencies are
preserved. Submitting the original spec again with its key adopts the resized job.

All IDs are checked and updated in one transaction. An assigned, active or
unreleased attempt returns `job_resize_attempt_live` with its job ID and the
batch is refused. The job ledger records the old and new values, reason and
operator-asserted requester. Use the same installed authority as host maintenance.
Resize already materialized fan-out pieces by their queued child IDs.

### Exclude components with a selector

```sh
myce exclude add 'host=compute-a;devices=0' --reason 'driver investigation'
myce exclude add 'host=compute-a;devices=0,1' --reason 'reserve two cards'
myce exclude add 'host=compute-a;kind=gpu' --reason 'keep CPU capacity available'
myce exclude add 'platform=xpu' --reason 'platform maintenance'
myce exclude add 'platform=cuda' --reason 'reserve CUDA fleet capacity'
myce exclude add 'kind=gpu' --reason 'reserve all accelerators'
myce exclude add 'host=compute-a' --reason 'host maintenance'
myce exclude list
myce exclude remove 'platform=xpu'
```

Quote selectors containing `;`, and remove an exclusion with the durable
selector that `exclude add` or `exclude list` prints. Selector forms, how
exclusions combine with drains and budgets, attribution and the API are in
[exclusion semantics](queue-maintenance.md#exclusion-semantics).

### Set aside one accelerator

```sh
myce host device disable HOST DEVICE --reason "recurring driver faults"
myce host device enable HOST DEVICE
myce host status HOST
myce status
```

`DEVICE` is the displayed inventory ID or its stable `identity` from
`myce host status HOST`; prefer the identity when ordinals may have changed.
Disabling a device preserves started work and needs no worker restart; enabling
it does not resume a drained host. `myce host placement HOST --last-resort=true`
ranks the host after ordinary hosts. Last-resort placement alone remains a
preference. To protect an interactive host from batch, test, CI, rollout and
eval work, enable its measured shared profile (which implies the interactive
role and last-resort placement); see [shared hosts](shared-and-polite-hosts.md#shared-interactive-hosts).
An already profiled host acquires these exclusions on queue upgrade without a
policy change. Confirm with `myce host status HOST`; retain its measured reserve
and budgets. `myce host placement HOST --last-resort=true` is sufficient only
when that profile is already enabled. See
[device maintenance, placement and drain semantics](queue-maintenance.md#device-maintenance-placement-and-drain-semantics),
including what `--wait` requires and how drains treat preparations.

## Check an installed worker's extension

Run locally on the enrolled worker with its queue running:

```sh
myce extension check --gpu xpu --device 0 --digest SHA256 example@1
```

Runtime checks read authority (including the certificate pin), `host_id`,
`state_dir/extensions` and `environment_cache` from the installed worker config.
Use `--config FILE` for a custom installation. An explicit `--host` must match
the installed worker. Explicit `--root` and `--environment-cache` override the
local defaults. Authority flags work as for other installed commands. Select
what to qualify with `--gpu` and, for GPUs, `--device`. For CPU checks use `--gpu cpu` without a device.
A different `--root` warns that the live worker is not qualified by that check.

For local development without installed worker settings, use `myce dev` for
automatic local defaults and omit `--host`. A successful check is evidence only
for the selected extension digest, target and hardware/driver fingerprint.
See [extension authoring](../adapter.md#install-and-qualify) and the
[check guidance](../adapter.md) for preparation and replay criteria.

Add `--reserve` to withhold unrelated new work on the selected physical device
while the check drains, runs and cleans up:

```sh
myce extension check --reserve --owner validation-agent --reason 'driver qualification' --gpu xpu --device 0 example@1
```

The owner defaults to the local OS username; the reason defaults to `extension
qualification`. Each work-type check acquires its own reservation in the same
transaction as its keyed job submission. A CPU check reserves the whole host.
Existing Started work finishes first. Reservations do not promote checks above
production, grant qualification, bypass independent maintenance or cancel work.
The queue owns release even if the CLI disconnects. Inspect `myce reserve list`
after a caller restart; do not clear the hold merely because the caller exited.
`--max-lifetime` defaults to `2h` and accepts at most `24h`; see [expiry](queue-maintenance.md#validation-reservation-semantics).

### Reserve a host or its devices for an existing validation job

```sh
myce reserve add 'host=compute-a;devices=0' --id driver-check --job JOB_ID --owner validation-agent --reason 'driver qualification' --max-lifetime 2h
myce reserve add 'host=compute-b' --whole-host --id host-check --job OTHER_JOB_ID --owner validation-agent --reason 'host validation requires host-wide isolation'
myce reserve list
myce reserve list --id driver-check
myce reserve release driver-check --if-revision 1 --reason 'validation abandoned; inspect retained execution custody separately'
```

`reserve list` shows unreleased reservations. Use `--id` to verify a specific
reservation's release, or `--history` to include all retained released records.

`reserve add` binds one existing single batch job/check before enabling admission
policy. For a GPU extension check, the CLI narrows a host-only selector to the
check's explicitly selected device. An unselected check requires an explicit
device selector. Use `--whole-host` with a host-only selector only when the check
needs host-wide isolation, and explain why in `--reason`. CPU checks and ordinary
validation jobs retain their authored scope. This CLI default does not edit
existing reservations or change the API's explicit selector contract.
It resolves the same stable physical identities as `exclude`, accepting
one host, its explicit devices, `host=HOST;kind=gpu`, or
`host=HOST;platform=PLATFORM`. The bound job must fit a selected target and is
then restricted to that target. Unknown jobs, dependencies/fan-outs, incompatible
targets, overlapping active reservations, and another reservation for the same
job are rejected.
The reservation admits only the bound job through its own fence; all ordinary
priority, memory, isolation, qualification, maintenance and cleanup gates remain.
Production work already running is never displaced by a validation reservation.

Binding rules, release conditions, `expired` versus released, and the
reservation API are in
[validation reservation semantics](queue-maintenance.md#validation-reservation-semantics).

## Change live project policy

`queue --project-config` (and `dev --project-config`) bootstraps project settings
only before the first policy is stored. After first boot, the persisted SQLite
policy is authoritative. Editing the config and restarting or reinstalling the
queue no longer changes live policy or advances its revision.

`myce policy get` resolves installed worker authority, then queue authority.
From the release containing #1079, policy and model writes use the same
installed-authority resolver and preserve its certificate pin, including when
legacy endpoint/credential environment variables are present.

The supported owner-write route is on the queue host, using the installed queue
configuration. Run as the account allowed to read that configuration and its
credential references. Export the current policy, edit its `projects` mapping,
and import it using the revision printed by the export:

```sh
myce policy get --yaml --config <installed-queue-config> > policy.yaml
# Edit policy.yaml, then replace N with the exported revision.
myce policy set policy.yaml --if-revision N --config <installed-queue-config>
```

The CLI reads the credential reference internally; the operator handles no
credentials. The configured queue endpoint is retained (including a queue's
installed HTTP endpoint); an installed joining authority retains its HTTPS pin.
An HTTPS owner write without provisioned trust refuses with
`owner_authority_unpinned`; missing or unreadable authority refuses with
`owner_authority_unavailable`. Ask the installation owner to restore authority.
Never source env files or set `MYCE_TOKEN` by hand, and never extract a joining
token into environment variables. These are not supported operator workarounds.

Other owner-scoped writes use the same route, for example
`myce host drain HOST --config <installed-queue-config>`. Enrollment still
uses provisional shared authority; this CLI route does not introduce separate
server-side roles or grant authority to an unenrolled machine.

The same file carries the optional `models` mapping (permitted repository
patterns, per-snapshot `max_bytes` and `free_floor_bytes`) for
[declared model snapshots](../files.md#declared-model-snapshots-553). Keep the
deployment's values there, not in Git.

Memory sizing is automatic. The priority policy controls tier ordering.
[Memory admission](../scheduling.md#unified-host-ram-admission-and-pressure) describes sizing and limits.

If the revision is stale, export again and reconcile the newer policy before
retrying. See [owner priority policy](../scheduling.md) for the full
import/export contract, including replacing or clearing project settings.

Host production holds use the same export and import. The export's `hosts`
mapping is the live host policy. A hold is device-scoped
([production hold](../jobs.md#production-hold-on-a-gpu-host)); the policy API
refuses a hold without `production_hold_scope: device`:

```yaml
hosts:
  example-host:
    production_hold: true
    production_hold_scope: device
```

The change takes effect on the next planning decision. `queue --host-config` only
seeds host policy. A restart with the last accepted startup file keeps the
live policy; a different startup file is refused, so edit host policy with
`myce policy set`, not the file.
