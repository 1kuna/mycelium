# One path per job: decision list

**Audit, 2026-12-01. Not a ruling and not code.** The maintainer asked
(2026-12-01): "maybe we've overengineered certain parts instead of
collapsing features into a single path rather than several paths that do
similar things". This applies [MY-64](DECISIONS.md#my-64) ("keep one version of each
feature") under the [plan](plan-magical.md). Cleanup workers cut against this list.

**Sources.** Code at main `dcd6f5517`: 159,000 production and 168,000 test
lines in `internal` and `cmd`, 141,000 and 166,000 of them in `internal/myce`.
Live use comes from the census on [#2464](https://github.com/1kuna/mycelium/issues/2464) (13,265 full job specs from a
read-only backup, plus the queue's per-route request counters since its last
restart) and one read-only `myce status --history --json` taken today
(13,183 retained job records, 104 reservations, 1,489 health alerts). Route
counters cover one queue process only, so a 0 there means "not used
recently", not "never used". **Lines removed are estimates**: the family's
measured production lines, less what the kept path needs. Tests shrink by
about the same amount again. The estimates overlap the plan's rewrite budgets
and don't add to them.

**Yes?** marks what a person or agent uses directly. Those wait for the
maintainer's yes, and each has a recommendation. The rest are technical
tradeoffs that workers make. Where a ruling already settles the direction,
the row names it.

## Ranked by production lines removed

| # | Duplicate | Keep | Removes (est.) | Yes? |
| --- | --- | --- | ---: | --- |
| 1 | Status, explanation, efficiency | One planner reason, one renderer | 11,000 | Yes: status output shape |
| 2 | Memory sizing | MY-60's rule only | 7,500 | Yes: size fields, `job resize` |
| 3 | Install, enrollment, upgrade | One install transaction | 7,000 | No |
| 4 | Disk sweeps and retention | One sweep per machine | 6,000 | No |
| 5 | Four proposed removals | Nothing | 4,600 | Yes |
| 6 | Getting files into a job | One `inputs` map | 4,000 | Yes: `shared_inputs`, `model_snapshots` |
| 7 | Extensions, qualification, parity | Entries with variants, one parity check | 4,000 | Yes, MY-22 sets direction |
| 8 | Stop and move paths | One move | 2,500 | No |
| 9 | Placement steering | Accepted backends plus one reasoned pin | 2,000 | Yes: spec fields |
| 10 | Taking a machine out | `leave` and one off-limits switch | 2,000 | Yes: operator commands |
| 11 | Checkpoint contracts | `local_files` | 1,500 | Yes: `checkpoint:` values |
| 12 | Result recovery and early release | `myce result` and 3-day retention | 1,300 | Yes |
| 13 | Reservations | A job that asks for its machine alone | 900 | Yes |
| 14 | Notifications and waiting | Queue webhook and `/api/wait` | 800 | No |
| 15 | Profiles beside adapter entries | Adapter entries | 700 | Ruled, MY-22 |
| 16 | Two job-control route sets | One pause/resume with a revision | 300 | Yes, low stakes |
| | **Total** | | **≈56,000** | |

That takes production code from about 159,000 to about 103,000. The other
53,000 to the 50,000 target come from the plan's rewrites (stored derived
state, budgets, the one-package structure), which this list doesn't repeat.

## The items

**1. Status, explanation, efficiency.** *Paths:* six or more renderers
(`status_read`, `status_view`, `status_compact`, `status_compact_view`,
`status_page`, `planner_status`, `placement_status`, `variant_status`, plus
`internal/statusdoc`); findings, placement notices, submission advice and
deadline guidance as separate explainers; a job ledger; the efficiency report
beside the idle-slot ledger and idle history; and request, evidence and
observation budgets that exist to cap stored explanations. About 61 files,
14,900 lines. *Use:* `GET /api/jobs/{id}` 2,112 and `/api/status` 84 requests
in the counters, efficiency 6, ledger 0. *Keep:* the planner's one reason per
job, rendered once and shown three ways (CLI line, `--history` JSON, web page),
plus MY-52's three numbers. *Consumers:* status JSON fields change. The
skill's waiting page changes in the same change. Agents already read only
`hold.kind` and `hold.next`. **Recommend yes.**

**2. Memory sizing.** *Paths:* declared sizes (`needs.host_memory_gb` in
11,349 full jobs, `memory_gb` 1,969, `size_hint` 142); profile memory
fallbacks (10,189); learned peaks; a charge model (`memory_pools`,
`host_memory`, `memory_room`, `memory_envelope`); per-host budgets and
ceilings (`memory_ceiling`, and `--host-memory-budget-gb`, `--memory-gb`,
`--reserve-*` and `--memory-ceiling-slack-gb` on both Linux workers); a
970-line v2 shadow; separate unified-CUDA and model-memory rules; three live
readers (`rss_guard`, `external_memory`, `memory_pressure`); and an operator
override (`myce job resize`, 174 retained jobs carry one). 38 files, 10,600
lines, plus 1,300 of per-platform samplers. *Keep:* [MY-60](DECISIONS.md#my-60) and [MY-63](DECISIONS.md#my-63):
measured free memory less the host's one reserve, against the job's learned
peak, with a first run at its floor. Keep `min_*` with a reason as the only
declared size, one sampler per platform, and [MY-59](DECISIONS.md#my-59)'s stop. *Consumers:*
plain sizes are read as a first-run floor for one release, then ignored.
`job resize` goes. Close open PR #2089, which calibrates the charge model this
deletes. **Recommend yes.**

**3. Install, enrollment, upgrade.** *Paths:* `myce install`, enrollment via
`invite`/`join` (which also upgrades), `fleet upgrade` with its hidden
`fleet-apply` and fleet install instruction, an enrollment upgrade fence, and
a 1,261-line install settings table behind the service flags. The installed
services use 58 distinct flags: the queue 23, the Linux workers 38, the Mac
workers only `--config`. 47 files, 12,600 lines. *Keep:* one transaction that installs or
upgrades from a pinned artifact. `join` runs it once; `fleet upgrade` tells
each worker to run it ([MY-21](DECISIONS.md#my-21), [MY-55](DECISIONS.md#my-55)). Settings are measured, and the
config file holds only identity, secrets and paths. *Consumers:* none. The
commands stay, and a worker rewrites its own service file on upgrade. Open PR
#2564 shadows the install workflow, a second path. Swap without the shadow.

**4. Disk sweeps and retention.** *Paths:* host hygiene, worker hygiene
collection, worker file sweep, cache prune, environment prune, scratch, file,
log and history retention, file-store quota, reserve, reclaim and pressure,
payload-disk and storage pressure, disk headroom, and per-cache byte budgets.
About 31 files, 9,200 lines, plus retention in `internal/jobfiles`. All of it
serves two rulings: about 40 GiB free ([MY-58](DECISIONS.md#my-58)) and 3 days for finished
files ([MY-47](DECISIONS.md#my-47)). *Use:* 5 worker records hold a hygiene report. *Keep:* one
sweep on each machine that frees the oldest disposable bytes (caches,
environments, finished files) until the floor holds, and one queue pass for
3-day retention. *Consumers:* `worker cache prune`, `worker env prune` and the
cache-size flags go. *Done on workers:* one sweep (`disk_sweep.go`) replaced
the hygiene collector, cache-floor trim, pressure reclaim, shared-host cache
share, file-store compiler trim, queue disk-demand relief and both prune
commands; retained failures now shrink under pressure once caches can't
hold the floor. *Left:* the
queue-side file-store quota, reserve and pressure, which `queue.go` calls,
and per-cache admission limits with their install flags.

**5. Four proposed removals.** Each is a spec promise, so each needs a yes.
*Done:* approved under MY-69 and removed in #2645.

| Feature | Use | Removes |
| --- | --- | ---: |
| Production leases | 0 persisted, 0 route requests | 600 |
| Model endpoint `/v1`, catalog models, resident workers | 0 `/v1` and 0 resident-route requests. 3 catalog models appear in old usage samples. `resident` set in 2 jobs | 2,300 |
| NAS output delivery | 6 jobs, 0 current; 1 queue configured | 900 |
| Scoped credentials | 0 issued | 800 |

*Keep instead:* `after:` for later stages; services as jobs with sidecars
(522 jobs use them); outputs fetched with `myce result`, or a job that writes
to its own storage and returns a receipt; the fleet credential. **Recommend
yes to all four.** Model snapshots are not in this row: they are used (item 6).

**6. Getting files into a job.** *Paths:* uploaded files (12,721 full jobs;
CLI `inputs` become these); `shared_inputs` (3,751: a NAS path or digest,
with its own staging, cache, custody, recovery, trace and capacity code);
`model_snapshots` (530 jobs, 16 current: a hub fetch with its own cache,
resume and local root); upstream outputs through `after:` (1,694); source
bundles; and two upload paths (input claims and the upload spool). About 39
files, 7,100 lines, plus `internal/jobfiles`. *Keep:* one `inputs` map. Each
value is a digest and size with one source: a local file (uploaded), a NAS
path, an upstream output, or a hub snapshot. One worker cache, one staging
step, one verification. *Consumers:* `shared_inputs` and `model_snapshots`
become `inputs` entries. The submitter rewrites the old spellings for one
release, and `myce adapter convert` rewrites files. **Recommend yes.** The
plan's "4 of 13,256" for snapshots was a first read. The census found 530.
*Done:* authors write one `inputs` map (a path, or an object with `local`,
`nas`, `hub` or a stored digest); the old spellings work for one release with
an `input_spelling_retired` note, and `myce adapter convert --inputs FILE
--apply` rewrites them in place. The submitter lowers entries onto the current wire fields,
because workers upgrade before the queue. *Left, after that release:* collapse
the wire fields into the map, then one worker cache (moving existing snapshot
cache entries rather than refetching them), one staging step and one
verification, deleting the shared-input custody, recovery, trace and capacity
code, the separate model cache and the second upload path.

**7. Extensions, qualification, parity.** *Paths:* adapter entries with an
environment lock (10,120 jobs), and extensions (2,422 jobs from one consumer)
with their own registry, bundle store, local workflow, composition,
preparation, expiry and check jobs (204), plus extension qualification beside
project parity, two ways of saying "this machine kind's output is right".
About 6,200 lines. *Keep:* [MY-22](DECISIONS.md#my-22) already says one kind of file: an
adapter entry with per-backend variants, each with its own lock. Source
travels as job files. A first run on a new machine kind is compared against
the reference through parity ([MY-19](DECISIONS.md#my-19)). *Consumers:* `extension.yaml`
becomes entry variants, through a converter. The consumer's agents run it
once. **Recommend yes, for timing only.**

**8. Stop and move paths.** *Paths:* owner freeze, scarce-host yield,
shared-host yield, priority preemption, memory stop, attempt move, critical
upgrade, sleep and cancellation each stop work with their own graces. 27
files, 4,600 lines. *Keep:* the one move in the plan's item 7b: freeze, ask
for a save, wait the measured save time, upload, requeue with an avoid-until
record. Every cause calls it. *Consumers:* none. `pause --yield` stays as one
more caller.

**9. Placement steering.** *Paths:* `targets` (11,195 jobs) with
`require_target` (10,470), `needs.platform`, `allowed_machines` (2,276, 20
current), `excluded_machines` (685), device pins, `requirement_reasons`
(2,422), operator component exclusions and `myce exclude`. Unreasoned pins
raised 1,095 `pin_reason_missing` alerts. About 3,900 lines in its own files,
plus branches elsewhere. *Keep:* the accepted backends (`needs.platform`;
targets come from lock coverage) and one hard pin,
`advanced.pin: {host | device | target: X, reason: "architecture: …"}`
([MY-27](DECISIONS.md#my-27), [MY-31](DECISIONS.md#my-31), [MY-51](DECISIONS.md#my-51)). Unreasoned preferences go, which is what #2474
already does at run time. *Consumers:* host lists and `require_target` leave
specs; the submitter drops them with a warning for one release. **Recommend
yes.**

*Stages.* Stage 1 ([#2658](https://github.com/1kuna/mycelium/pull/2658)) adds
`advanced.pin`, which lowers to the reasoned fields every release already
enforces, plus deprecation notes and the docs; host lists are still sent
exactly as before, so offers, arguments and default submission keys don't
change. Stage 2 drops reasonless host lists at the submitter, only after
consumers that rely on a list (a replay tool that checks the execution host
for data residency) have moved to a `data_residency:` pin. Dropping first
moved fan-out pieces whose worker-local paths are added after the list is
read, and changed default submission keys, which bypassed receipts.

**10. Taking a machine out.** *Paths:* `leave`, `uninstall`, `host drain`,
`host disable`/`resume`, `disable`/`enable`, `device disable`/`enable`,
`device clear-quarantine`, component exclusions and maintenance budgets. 10
files, 2,800 lines. *Keep:* `myce leave` and `join` per machine ([MY-65](DECISIONS.md#my-65)), and
one off-limits switch for a machine or device ([MY-57](DECISIONS.md#my-57)) that the operator or
an automatic fault sets, with a probe that clears a fault by itself.
*Consumers:* the operator's commands shrink to `leave`, `join`, `uninstall`
and `host off|on`. **Recommend yes.**

**11. Checkpoint contracts.** *Paths:* `nas`, `local_first` (85 retained
jobs) and `local_files`, plus legacy compatibility and migration
(`checkpoint_legacy_compat`, `checkpoint_migration`,
`jobfiles/checkpoint_legacy`). About 3,500 lines. *Keep:* `local_files`, the
one the skill teaches. *Consumers:* jobs that set another value switch.
**Recommend yes.**

**12. Result recovery and early release.** *Paths:* `myce result`, plus
`result recover` and recovered results, `file release plan|apply|claim`,
file pins and holdings. *Use:* 0 requests for recovery, release and pins;
holdings 13. *Keep:* `myce result`, `keep_on_failure` (2,863 jobs) and 3-day
retention. *Consumers:* the skill's results page loses its release section.
**Recommend yes.**

**13. Reservations.** *Paths:* reservation records and `myce reserve`,
`extension check --reserve` (29 specs), beside `exclusive_device` (158 jobs)
and drains. *Use:* 104 retained reservations, all bound to one job, created
by release requalification and extension checks; none open. *Keep:* the job
asks for its machine alone, `advanced.exclusive: device | host`, and the
planner holds it ([MY-50](DECISIONS.md#my-50): nothing is reserved without a job). *Consumers:*
release and check tooling sets the field instead of opening a reservation.
**Recommend yes.**

*Done, except whole hosts and extension checks.* `advanced.exclusive: device`
is the one way to ask for a card alone; `exclusive_device: true` folds into
it, stored and sent as `exclusive_device` exactly as before. `myce reserve`
and `/api/reservations` return `reservation_removed`. `exclusive: host` is
refused by name for now: whole-host exclusivity is new admission behaviour
and lands with the plan-item-4 placement rewrite, which owns rank order
(MY-70). Review of a first version found a waiting
whole-host job starving behind lower-ranked work, a pinned waiter blocking
its own `after:` producer, and a previous-release rollback dropping the
intent. Reservation records, their admission check and their status stay for
`extension check --reserve`, which also covers whole-host checks, until items
4 and 7 land; then `reservation.go` goes.

**14. Notifications and waiting.** Mostly done already: `--notify` goes
through the queue's completion webhook ([#2573](https://github.com/1kuna/mycelium/pull/2573)), and wait observers are
gone. *Left:* fleet health alerts reach the operator through a separate
installed executable (`--health-notify`; 1,489 alerts retained), and the
client still paces adaptive polling (`client_adaptive.go`, 610 lines) beside
the queue's `/api/wait` long poll (4,897 requests). *Keep:* one webhook
binding for job events and fleet alerts, and `/api/wait` for interactive
waits. *Consumers:* none. The queue config names a webhook target instead of
an executable.

**15. Profiles beside adapter entries.** 3,284 full jobs came from profiles,
3,125 from adapter entries. [MY-22](DECISIONS.md#my-22) already rules one kind of file. *Keep:*
entries. *Consumers:* the projects still on profiles run `myce adapter
convert` once; after that release, profile loading and the converter go.
*Status:* profile loading and `myce run --profile` are removed. The
converter's `--profile` source stays for one release so projects can
[move](adapter.md#move-profiles-to-entries), then goes.

**16. Two job-control route sets.** `/pause` and `/resume` beside the fenced
`/control/pause` and `/control/resume` routes, plus cancel-by-key. All
counters are 0. *Keep:* one pause/resume route that takes an optional
revision. *Consumers:* a program on the fenced routes switches path.
**Recommend yes.** *Done:* fenced control is removed; its routes and
`control_generation` get 410 `fenced_control_removed` for one release.

## Checked and not duplicates

- **SQLite and PostgreSQL queue stores.** These are stages of the approved
  shared-queue design ([MY-40](DECISIONS.md#my-40)), not two ways to do one job.
- **uv, Pixi and npm environments.** Kept by ruling ([MY-01](DECISIONS.md#my-01)'s section).
- **Python client beside the CLI.** One API, two languages.
- **Sidecars.** 522 jobs use them, and they replace the model endpoint in item 5.
