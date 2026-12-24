# Mycelium v7: the rewrite blueprint

**Agent blueprint, 2026-12-08. Not a ruling.** It turns the maintainer's
direction of 2026-12-08 into pieces that 6 to 8 writers build from scratch in
parallel, followed by one integration pass:

> "say the functionality and have the agents write each piece from scratch,
> then we do a final pass to get tests working and all the code pieces
> fitting together rather than us undoing all the slop we currently have."

> "the thing i care about most is that we don't have work get stuck and that
> we take the most advantage of our system resources as intelligently as
> possible ... can get better over time by learning what works best for our
> specific mycelium network."

[The design](../design-proposal.md) stays the product spec, and
[DECISIONS](../DECISIONS.md) stays the rulings. This page says what v7 keeps
from them, what it must not break, and how the pieces fit. The shared Go
contract is [`v7/contract`](../../v7/contract): every piece compiles against
it and nothing else from another piece.

Writers: read this page, the contract, and the sources named in your piece.
The [r6.77 source](https://github.com/1kuna/mycelium/blob/3d6c3424e3a5e80d8e73accd32b5917a1f1838f9/internal/) is available in Git history.

## 0. Rules for every writer

- **Write the piece from scratch** in its own package under `v7/`. Facts are
  stored; everything else is computed when asked. No shadow paths, no
  fallbacks, no compatibility layers for r6.77 internals. When something
  doesn't fit, the scenario was seen wrong: say so in your handoff rather
  than adding an exception.
- **Stay inside the budget.** A piece that passes its line budget by a
  quarter stops and reports what forced it. Lines are production Go lines
  counted by `wc -l` (comments included). Tests may be at most 70% of the
  production budget, and are scenarios, table tests of pure functions,
  security invariants or incident tests.
- **Change the contract only through the integration owner.** If you need a
  type, field or method that isn't there, finish everything else against the
  contract as it is and list the change in your handoff, with the reason.
  Small additive fields are accepted at integration; renames are not.
- **Fake everything you don't own.** Every interface in the contract is small
  enough to fake in a test file. Don't wait for another piece.
- **Laptop first.** Every piece builds and tests on macOS and Linux with no
  GPU (`go test ./v7/...`). Platform code sits behind build tags with a
  laptop-testable core.
- **Public repo.** No host names, addresses, project or consumer names,
  private paths or secrets in code, tests, comments or commit messages.
  Machines are named by role.

## 1. Hard constraints

Carried from AGENTS.md and the rulings. Each is checked at integration.

1. **Jobs never see secrets** (MY-23). `MYCE_TOKEN`, `MYCE_QUEUE` and
   `MYCE_JOINING_FILE` never reach a job process. The job environment starts
   from the allow-list in `contract.JobBaseEnv` plus `LC_*`, GPU runtime
   variables and proxy/CA variables whose value has no `@`; then `run.env`,
   environment activation and the `MYCE_*` job variables layer on top; then
   `MYCE_TOKEN` is removed again. The runner removes it once more as a last
   guard. The fleet token is never logged, returned in a body or error, or
   written into an attempt directory. Same-user native jobs need a kernel
   boundary for the token file (bubblewrap or Seatbelt); `0700` alone is not
   enough.
2. **Injected clock.** Packages `core`, `store`, `plan` and `learn` read time
   only through `contract.Clock.Now`. No `time.Now`, `time.Sleep`,
   `time.After` or `time.Ticker` there (a lint test in each package fails on
   them). Drivers (the tick loop in `cmd`, the worker's waits) use
   `Clock.After`.
3. **No network or bulk I/O under the queue lock.** Hashing, blob stats, NAS
   access, HTTP calls and webhook delivery happen outside it. The pattern is:
   snapshot under the lock, work outside, recheck the fence (attempt,
   revision, condemned file) inside. In shared mode release `q.mu` before
   persistence or quorum waits. Publish memory changes after local apply.
4. **Attempt-specific results.** Every worker report names a
   `contract.AttemptRef`. A report, result or checkpoint for anything but the
   job's current attempt on its bound machine session is refused with
   `ErrStale` (HTTP 409 `request_stale`), and the check-in reply lists it in
   `Stale` so the worker kills and cleans it.
5. **`myce dev` works on a laptop with no GPU**: the real queue, the real API,
   the real worker and the real command runner, with fake device inventory
   (platform `fake`) and the fake clock available through
   `POST /api/dev/clock/advance`.
6. **One binary, plain-command workers.** `myce` is the CLI, the queue role
   (`myce queue`), the worker role (`myce join`) and `myce dev`. Jobs are
   native commands. No Docker.
7. **MY-40 shared authority.** Standalone SQLite remains authoritative until
   a sealed cutover. In shared mode, trusted queue members maintain complete
   SQLite replicas. Three configured voters elect a leader and require two
   durable copies to commit, with both majorities required during joint
   membership changes. Acknowledge mutations and issue starts only after
   quorum commit and local apply. Payload bytes remain on independent shared
   storage outside Raft.
8. **No timers in waits.** The one exception is a start that failed on a
   machine: that route backs off (§4.4) and the job can start elsewhere. A
   waiting job has one `contract.Reason`; Mycelium-owned reasons carry `By`
   from measurements; everything else names its owner and next action.

## 2. What Mycelium does

This is the functionality v7 delivers, in plain words. It is the r6.77
product minus what the rulings retired. Sources: the design, DECISIONS, the
scenario suite (`internal/scenario`, `TestScenario*` in `internal/myce` and
`cmd/myce`) and the skill.

### 2.1 The shape

- One mycelium is a cluster of machines (hyphae) on one local network. One
  queue authority decides what runs where; one worker per machine runs exact
  attempts. Jobs are submitted by agents and come back to them as verified
  results. Mycelium creates no work of its own (MY-52).
- Any project, any compute: CPU and accelerator work share one queue (cuda,
  xpu, metal, cpu; `fake` for laptop tests).
- Deployment specifics (production windows, host roles, project weights and
  holds) live in the queue's policy document, never in code (MY-01, MY-29).

### 2.2 Jobs

- A job is a plain command (`myce run -- CMD`), an adapter entry in the
  project's `.mycelium/adapter.yaml`, a batch YAML (`myce submit`), or a
  registered extension. All lower to one wire `Spec`.
- A job states needs, not hosts: platforms it supports, hard minimums with
  reasons, tools, network, environment lock, targets. A host, device or target
  is named only through one reasoned `advanced.pin` (MY-27, MY-31, MY-69).
- No GPU-to-CPU fallback unless `advanced.allow_cpu_fallback` (MY-54).
- Classes are `production`, `interactive`, `deadline`, `experiment` (default),
  `ci`, `test`, `batch`, `rollout` and `eval`. Production comes first,
  interactive second and ordinary work third. Within each band, a job's
  `job_priority` is `urgent`, `normal` (default) or `low` across all
  projects. Low work declares resumable saves or permits restart. The owner
  can change the priority of a live job and its pieces. [MY-78](../DECISIONS.md)
- **Submission identity.** `(project, submission_key)` is unique. The queue
  persists key, spec and job ID before replying. An identical repeat returns
  the same job, even a finished one, and never reruns it. A different spec
  under the same key is HTTP 409 `submission_key_conflict`. `--supersedes`
  replaces a job for completion delivery only.
- **Cancellation** by ID or by key is idempotent and returns
  `will_not_run: true` once committed. `release` stays `pending` until every
  known attempt is proven released, then `confirmed`; `not_applicable` if it
  never ran. Cancelling an unseen key reserves it as cancelled. Cancelling a
  fan-out parent cancels every piece and registered dependent.
- **Pause and resume** keep ID, key, inputs and queue age; a production start
  window is suspended while paused. `--yield` stops a running job through the
  save path and waits for exact release; non-resumable work needs
  `--confirm-restart`. Resume also reopens a settled infrastructure-failed job
  whose command never started and that has a retained checkpoint.
- **Pieces.** Up to 256 pieces with unique lowercase keys and an optional
  concurrency limit. Each piece is an ordinary child job. The parent succeeds
  when every piece does; `myce result PARENT` returns one folder per key.
- **Dependencies.** One producer edge per job (`after:`): on one piece, on a
  whole fan-out, or on an ordinary job, mapping accepted outputs to inputs.
  The consumer is `queued` with reason `waiting_on_upstream`, becomes ready
  the moment its producer piece is accepted, fails `upstream_failed` when the
  producer fails, and is cancelled when it is cancelled.
- **Limits a job can set:** `wall_time` per attempt, `give_up_at` (expire if
  still queued), `start_window`/`start_by` for production (none unless the
  caller sets one; paused and `after:` waits don't count, nor, for a relative
  window, waits for room or for the release of work stopped for it; an
  absolute `start_by` always binds). A window is judged by when the command
  itself began (after its sidecars were ready), as the worker stamps it,
  however late the queue hears of it; a worker never launches a command
  after its cutoff. Before a start is reported, a granted job misses its
  window only when its attempt ends without one or its machine reports no
  start in a check-in sampled after the cutoff, never by when a report
  arrives. `memory_limit_gb` hard cap.
- **Retries.** Planned stops do not count as losses. Infrastructure losses
  are recorded in the job history and the job keeps its ID when requeued.
  An owner deadline still applies. A command's own failure doesn't retry.
  A failed route stays a route: its lower success makes it costlier (§2.4).
- **Preflight and failures** ([MY-75](../DECISIONS.md#my-75)). Submission
  validates the job spec, extension and version, environment lock and its
  companion files, declared placement and resume requirements (refusing with
  `no_qualified_target` when they contradict each other or the project's
  policy), stored files, dependency mappings, and shared NAS paths readable from the queue. The
  response lists the independent problems found before any job is queued.
  Work that no registered machine can run yet is accepted. It waits as
  `cant_run_anywhere`, naming what is missing, and starts when a machine that
  fits joins. Workers verify source, inputs, model snapshots and accepted checkpoint
  files before launch. An owner-fixable refusal ends the job as `failed`
  with the failing subject, a diagnostic code, and what to fix before
  resubmitting. `myce wait` wakes and exits 1, including when there were
  zero command starts.
- **Holds.** Jobs can wait for a compatible machine or tool inventory, free
  memory or device capacity, rank, an upstream result, or an explicit
  pause. Extension qualification runs on the assigned worker if it is
  needed. A job sends no completion while it is waiting, moving or retrying.
- **Stalls.** The worker reports how long each running command has shown no
  CPU, disk, GPU, output or save activity. The queue calls that a stall when
  it exceeds the longest accepted run of the same project and name times
  `max(2, 20/n)`, where `n` is the number of those runs it retains. A stall
  is derived on read, sends nothing and never stops a job. No accepted run,
  the `interactive` class or an unmeasured GPU means no judgment.

### 2.3 Files, results and checkpoints

- The queue keeps immutable SHA-256-addressed files. Standalone queues
  can use local storage and a cold tier. In shared mode at least two
  members serve independent shared storage. Keep payloads outside Raft.
  Acknowledge a resumable upload (tus) offset only after its bytes are
  durable and the leader commits and applies the matching metadata.
  Finish after size and digest verification. Return HTTP 507
  `file_store_capacity` when the upload would cross the disk floor.
- Inputs are copied to the executing machine's local disk first, whatever
  their size (MY-36): uploaded files, dependency outputs, shared NAS inputs
  (verified by digest, cached per machine, given as `$MYCE_INPUT_NAME`) and
  model snapshots (`$MYCE_MODEL_NAME`, cached per machine).
- The worker unpacks a frozen source archive into the work directory before
  overlaying inputs. After successful staging it sets `MYCE_SOURCE_DIGEST`
  to the archive's SHA-256 (64 lowercase hexadecimal characters). Compare
  it to `spec.files[".myce-source.tar"].sha256` in the receipt printed by
  `myce run --entry NAME`. The archive itself is not copied into the work
  directory. This digest covers the archive bytes before input overlays.
  Git sources are frozen from a resolved tree, with no commit ID in the
  archive's file reference. The environment variable is absent when there
  is no source archive. Job and activation environment settings cannot set it.
- Outputs (files, folders, globs) are collected when the command exits,
  uploaded, and verified by the queue before the job succeeds. Only the
  accepted attempt's outputs become the result. `myce result` verifies size
  and SHA-256 as it downloads. A failed attempt can publish `keep_on_failure`
  files, fetched with `--attempt N`.
- Finished jobs' files are kept 72 hours, then
  return `result_expired` (MY-47). For `advanced.worker_data: ephemeral`,
  the worker deletes and verifies the private attempt tree and custody
  payload after the queue accepts the result. The tree includes staged
  source, shared inputs, private or gated model snapshots, outputs, checkpoints, scratch,
  logs and any attempt-private environment or downloads.
  The worker may reuse a content-addressed environment and package downloads
  when it verifies a pinned uv lock uses public PyPI or PyTorch packages,
  and a model snapshot the hub offers to anyone.
  The command sees the shared cache read-only. Local dependencies, sources
  whose provenance the worker cannot verify, and extension environments
  that can run setup or checks stay private. The per-attempt
  `worker_data_deletions` receipt reports `removed` and, when it used the
  shared cache, `retained`. Retained caches remain subject to disk reclamation.
  An attempt that ends without an accepted result is deleted the same way
  once the queue releases it; until its receipt arrives the reply lists it in
  `worker_data_pending` (attempt to host). Job replies show `spec.worker_data`.
- **Checkpoints.** Every attempt gets `MYCE_CHECKPOINT_DIR`. A `resumable`
  job writes whole monotonic generations; the worker publishes the newest,
  the queue accepts it for the current attempt only, and the next attempt
  resumes from the newest accepted generation, on any machine whose target
  its `resume_compatibility` allows (§3.5).
- A worker can join without a NAS mount. Where configured, the NAS root
  serves shared inputs, and the queue keeps a second copy of its files on its
  [own NAS directory](../operations.md#keep-a-second-copy-on-a-nas). In shared
  mode every accepted portable generation needs verified shared backing.
- Every file in the queue's store is also kept by a worker that lends
  storage, on a different host, and copied again from the survivor when a
  holder goes away ([two kept copies](../files.md#two-kept-copies-with-or-without-a-nas)).

### 2.4 Placement: never stuck, one estimate, one objective

The scheduler is the design's
[never-stuck section](../design-proposal.md#measured-work-and-completion-aware-placement),
built whole. What package `plan` must do:

1. **Rank is a hard order.** Heads are taken by class band, job priority and
   fair share (least recent project use, 24-hour half-life). Within a project
   later stages of started pipelines come first, followed by deadline, age
   and stable ID. A lower-ranked job never starts ahead of a higher-ranked one
   unless there is spare concurrent room and no higher-ranked job is waiting
   for it (MY-70).
2. **Hard facts veto; everything else is cost.** Vetoes: no variant for the
   machine's OS/arch/backend; a device or host too small for the job's
   expected peak (memory v2 R1); an isolation, network or tool requirement
   the host can't meet; a pin, allow-list or exclusion; machine or device
   off; a silent machine; the disk floor; a ruled slice (MY-45, MY-48,
   MY-62); lending off on a personal machine; a checkpoint whose target can't
   resume there. That is the whole list.
3. **One estimate per (work, variant, machine)** from package `learn`:
   duration (decayed mean and spread), success (accepted ÷ attributed ends),
   setup (measured build, check and staging), memory expected peaks (exact
   recipe -> sibling command+environment -> declared -> RAM family median ->
   single-pool reach; see [v7 scheduling model](scheduling-model.md)),
   measured cores, measured save time. Fallbacks for a missing key: same work
   and variant on the same platform, then (RAM memory only) the family median,
   then unknown. A job's own attempts outrank its kind's. No benchmark, probe or
   forecast feeds it (MY-49).
4. **One objective.** Within rank order, each head takes the route with the
   least `T = wait + setup + duration ÷ success` (`contract.Estimate.T`).
   Routes whose `T` differ by less than their combined spread tie, and the tie
   order breaks the tie: starts now, fewer jobs whose only opening is there,
   least scarce machine (MY-18), CPU work off card machines, fewer cards (one
   card before sharded), warm cache, existing environment, smaller machine,
   an idle card before sharing one, pack occupied machines tightly before
   empty ones, then ID. With no
   history every spread is unbounded, so the objective starts as the tie order
   and departs only on clear evidence.
5. **A slower machine takes the job** unless faster routes are expected to
   finish it, and the comparable backlog behind it, first; then the job waits
   as `faster_elsewhere` with `By` = that start.
6. **Fences and backfill.** A head that fits a pool's reach but not its free
   room fences that room until its earliest start `t*` (memory v2 R3).
   Lower-ranked work may start past a fence when it leaves the head's room free,
   when its wall limit plus known setup and save time fits before `t*`,
   or when it is movable (`resumable` or `preemptible`) and another attempt
   still holds the head's room. Once those blockers finish, the head reclaims remaining backfill immediately and
   blocks further movable backfill while releasing, preventing starvation
   ([scheduling-model.md](scheduling-model.md)).
7. **Making room** (MY-56, MY-70, MY-26, MY-18, MY-76, MY-78, MY-84). A higher
   class band or job priority can reclaim the room it needs on one host
   when the releases would make it fit (memory v2 R2). Prefer idle capacity
   and keep disjoint work running. A move retains the old reservation until
   exact release. Running production keeps its room. Interactive attempts get
   their full stop grace when preempted. Equal priority permits a portable
   job to move off a scarce route when it can fit elsewhere and the added
   wait exceeds its move cost. The move costs save time plus setup at the
   destination. Fair share orders admissions only.
8. **Every waiting job has one reason** (`contract.Reason`) with owner,
   clearing condition, and `By` when Mycelium owns it. "Can't run anywhere"
   only when every machine rules the job out; otherwise the reason is the one
   on the machine where it is nearest to starting.
9. **Idle while waiting is a defect.** Every pass lists slots with room beside
   a ready job that could use them (`contract.IdleSlot`), legitimate only
   under another owner's reason or a Mycelium reason inside its `By`. Status
   shows the split live as MY-52's first number; a defect that survives a pass
   after the machine's next fresh check-in raises a health alert.
10. **Preparation is part of the attempt.** A route that needs an environment
    build, qualification check or input staging starts as an attempt whose
    first phases are `staging` and `preparing`; setup holds its assigned cards
    unless its recipe asks for the host (#2832). A build that fails on one
    machine lowers that route's success; when every compatible builder fails
    deterministically, the job fails with one finding and one action.
11. **Memory** follows the [v7 memory model](memory-model.md) and
    [v7 scheduling model](scheduling-model.md), applying memory v2 (MY-60) with
    one ruled RAM reserve, sibling memory learning, and
    memory-based card placement
    ([December 9 ruling](../DECISIONS.md#gpu-placement-2026-12-09)). Each
    attempt has an expected peak E in each pool it uses. The planner applies
    R1–R3 and the queue's RAM move. The worker applies the immediate short-RAM
    stop. Learning applies R5. CPU is charged measured cores (MY-61).
    The threads a command is told are fixed at grant, apart from that charge:
    its declared `cpu_cores`, or its charge plus a share of the machine's
    spare cores. Production and compared runs are told their charge. Cores
    lent this way count as free to new work and are not learned as a need.

The planner is a pure function over a `contract.Snapshot`. One pass fills
every free slot it can; a check-in hands a machine all of its planned starts.

### 2.5 Moving work

One move path for owner return, sleep, leave, preemption, rank, scarce-host
yield, shared-host pressure, memory stops, upgrade drains and explicit
maintenance:

- A saving job gets SIGTERM. The worker gives it the measured save allowance or
  the existing 15-minute first-save allowance. New checkpoint bytes, hashing, or
  a published generation renew that allowance. The first complete observation
  establishes a baseline for later activity. The worker can end
  the save when its allowance expires without new checkpoint activity. It also
  enforces an explicit job `checkpoint_grace` cap from SIGTERM. XPU attempts stay
  cooperative. The queue uses the forecast for placement while the worker holds
  custody through exact exit and then publishes the final save.
- A non-saving job stopped to make room gets one control window after
  SIGTERM to exit before the worker can kill it.
- The job keeps its ID and key and spends no retry. A completion seen before
  the stop wins; cancellation wins over both. Capacity is reused only after
  exact release, never after elapsed time.
- **Personal machine** (MY-72): On lends fully, and Off is the only thing that
  takes work away. While the owner uses the machine, its jobs keep running at
  background priority; they get normal priority back when the owner steps
  away. Off acts in the worker itself, so it needs no answer from the queue: a
  saving job saves within its allowance, everything else stops, and the
  worker exits. A second press stops a save too. If the queue is out of reach,
  results wait on disk for the next On. On a sleep announcement, attempts
  resume elsewhere from their last accepted save at once.

### 2.6 Machines

- **Join**: `myce invite` prints one line; pasting it on a new machine
  installs a verified worker and waits until the fleet sees it (MY-08).
  Discovery finds addresses; trust comes only from the pinned joining
  identity. A laptop or battery chassis makes a personal machine.
- **Lending**: a personal machine lends while its owner's switch is on; a
  plugged-in lending Mac stays awake. A dedicated machine lends whenever it is
  up. It offers what is actually free, with no authored budget (MY-63).
- **Leave**: `myce leave` stops new work at once and moves running work;
  `--now` stops everything.
- **Sudden loss**: the [custody deadline](custody-model.md) allows a retry
  on a reachable machine from the last accepted save. A fresh round from
  the bound session or its proven successor counts as contact at first
  arrival. Duplicate and stale rounds cannot extend custody. Successful
  reconciliation updates the sample and exchanges directives.
- **Restart safety**: the queue persists custody before it confirms anything.
  Each new leader gives workers a full custody window from readiness to
  reconcile, even when the listener was already open. A restarted
  worker adopts, cleans or reports unresolved custody before taking new work.
  A worker that loses the network keeps running and buffers logs and results.
  After a split, the committed start offer and runtime proof decide which
  attempt can continue.
- **One machine, one worker**: one host ID, one session, one CPU and RAM
  ledger; a second inventory-bearing worker on the same machine is refused. A
  multi-GPU host packs measured jobs whose reservations fit on one card and
  shards larger, shard-capable commands across the smallest fitting card set.
- **Maintenance**: `myce host off|on HOST [DEVICE]`, `--stop`, and
  `myce host status --wait` (succeeds only when fresh reports show no known
  work or cleanup left). Survives restart.
- **Disk**: each worker lends one storage reservation, set at join and
  changeable later (#3372). Everything the worker stores lives inside it,
  and no machine goes below about 40 GiB free (MY-58). Without a
  reservation the hourly pass keeps MY-58's headroom instead. Only entries
  a live attempt holds and reserved writes are pinned. A job's declared disk
  is reserved until its command ends, less what the command has on disk.
  Builds and prefetches also leave the room a waiting production job needs,
  once there is that much (#3966). One sweep per machine
  evicts on demand: unneeded entries, then retained failure files, then
  entries only queued work reads, each lowest learned value first (reuse
  decayed per attempt times seconds to produce again, per byte; #3373).
  A write that wouldn't fit even then evicts nothing, and only production
  work may take what waiting production reads.
  A waiting job's cached inputs prefetch onto the machine the plan expects
  it on, at idle I/O priority, evicting only entries nobody reads (#3378).
- **Shared interactive host** (MY-62, MY-45): lends a small measured slice at
  background priority only when ordinary hosts can't take the work. Its
  RAM follows the same memory stop rule as other hosts.

### 2.7 Software

- One instruction file, `.mycelium/adapter.yaml`, strict YAML with named
  entries (command, needs, targets, environment, source, inputs, outputs,
  checks, pieces). Profiles and extensions are the same kind of file (MY-17,
  MY-22). `myce run --entry NAME --wait --out DIR` freezes the
  files on disk (committed source for production), submits, waits and downloads verified outputs; a repeat with the
  same code and arguments returns the same job.
- Project environments from uv, Pixi or npm locks travel with the file; each
  worker builds and verifies its own copy from the exact locked recipe
  (MY-44). No operator registration.

An npm recipe freezes `package-lock.json` and the adjacent `package.json`. If both `pixi.toml` and `pixi.lock` are present beside them, Mycelium installs the default Pixi environment first and uses its tools before the worker’s tools. The default environment’s locked platforms determine eligible operating systems and architectures when the lock declares them. It runs `npm ci` from the frozen recipe and links the read-only package tree as `node_modules` in the package directory inside the attempt’s staged work tree. A different `run.workdir` inside that tree also gets the link for commands that use `./node_modules`. For a lock from outside the staged tree, the worker links the packages at the in-tree workdir or work root. Existing `node_modules` entries take precedence. Node’s ESM imports and CommonJS `require` resolve packages through normal directory lookup, and package executables are on `PATH`. Keep runtime writes in the attempt’s writable directories.

- A finding supported by the frozen recipe is a job fault on every worker.
  The queue reports all known findings together and sends one terminal
  completion (MY-75). An opaque build error stays a host fault, prefers a
  route with fewer refusals and counts against the existing infrastructure
  budget even if the command never began.
- Extensions wrap existing software; variants name an exact OS, arch and
  backend with their own environments, needs and checks, with no inheritance
  or fallback between variants (MY-12). Qualification is **derived**: the
  environment is present, the fingerprint matches, and the check passed on
  this machine. A missing part is preparation, never a hold.
- Native sidecars run beside the main command, sharing its resources and
  loopback ports, and die with the attempt.
- `myce portability` and `myce spec check --resolve` give read-only advice
  from live inventory. Production approval names a machine kind, never a host
  (MY-19, MY-51).
- **Isolation**: every attempt gets a managed work and temp directory and a
  filtered environment. Extensions run sandboxed by default (bubblewrap on
  Linux, with a Landlock-and-seccomp path where namespaces are refused;
  Seatbelt on macOS), offline unless `needs.network`. Plain commands default
  to credential protection and opt in to broader restrictions with
  `isolation: sandboxed` (MY-25). Explicit `unsandboxed` needs a reason (MY-24)
  and retains credential protection (MY-23). On macOS, every mode uses
  Seatbelt, so commands that apply their own Seatbelt profile must run
  outside Mycelium. See [native isolation](../native-isolation.md).

### 2.8 Status, health, upgrades

- `myce status` prints the fleet state, one sentence and the next action;
  `myce status JOB` the job's reason and next action from the plan; `--json`
  the record; `--history` retained evidence. MY-52's three numbers are in it.
  The web status page (`GET /`, `myce watch`) draws every machine and job live
  from `GET /api/watch`, the queue's newest state, without taking its lock.
- Health alerts come from check-ins, maintenance and attempt outcomes, and are
  delivered to a local hook executable, never with the fleet token.
- Completion delivery: a job bound at submission or by `notify attach` posts to the
  project's registered receiver after its pieces settle. Every terminal
  failure has one completion record with the diagnostic, the known reasons,
  and the next action. Completion IDs are `job-completion/JOB`.
- Submission delivery: a project can register one or more receivers for
  new jobs. A receiver can match every class or one exact job class. Each
  matching receiver gets one delivery ID, `job-submission/JOB/RECEIVER`,
  when the submission commits. Fan-out produces one event for the parent.
  Keyed replays, rejected requests, and keys cancelled before submission
  create no event. Registrations apply to new submissions only.
  An outstanding delivery goes to the current matching registration for
  its receiver name.
- Webhook delivery is at least once within the retry window: the queue
  retries eligible submissions and completions under the same `delivery_id`
  until it durably records a 2xx acknowledgement or the retry window
  expires, and receivers deduplicate by that ID. Submission webhooks retry up
  to 72 hours from submission, and completion webhooks retry until the earlier
  of 72 hours from finish or the end of the job's result retention.
  Undelivered events can expire during a prolonged outage. Retries start at
  five seconds and double to a one-hour maximum. Status and `myce health`
  report outstanding deliveries that have failed an attempt.
- `key` is no longer sent; correlate by `job_id`.
- Webhooks can arrive out of order. Use `event`,
  `submitted_at` and `finished_at` to reconstruct the sequence. Submission
  and completion use separate registrations with one POST in flight per
  receiver. A failed event in backoff leaves other due events eligible.
  Once a POST finishes, its outcome must be saved before the sender admits
  any new POST. A crash before that save can replay the POST with the same ID.
- **Upgrades** (MY-21, MY-35, MY-55): the operator approves one signed
  release; the queue updates first; workers fetch and verify their own
  artifact on check-in and replace only Mycelium's binary. Running work keeps
  running: the new worker adopts it. A critical release may stop work through
  the move path.

### 2.9 Retired, not rebuilt

MY-49, MY-64, MY-69, MY-73 and the never-stuck table retire these. v7 has no
code for them; a field or command that r6.77 already refuses keeps the
generic unknown-field or unknown-command error.

- Managed Docker, the simulator, fleet viewer, Windows host bridge,
  per-release rollout scripts.
- Production leases, the `/v1` model endpoint and model catalog, scoped
  credentials, NAS output delivery, reservations (now `advanced.exclusive`),
  declared memory sizes as charges and `job resize`, profiles as a second
  file kind, observers and wake harnesses (one `myce wait`).
- Host cooldowns and `AvoidUntil`, `host_avoidance`, the device-fault host
  bar, production back-off and admission hold, `Yield`, completion-placement
  tail code, the three guards, the transient build retry timer, one build per
  worker, host-wide device setup, stored qualification records, per-cache
  size caps, paused jobs pinning cache.
- Legacy checkpoint formats (`nas`, `local_first`); see the cutover
  precondition in §6.1.
- The start-gate launch-authorization handshake and its protocol headers.

## 3. Compatibility that must hold

No consumer project changes. "Consumer" means an agent or program using the
`myce` CLI, the Python client (`clients/python`), the HTTP routes the client
calls, a job command reading its environment and checkpoint folder, or the
macOS menu-bar app.

### 3.1 CLI

The command names, flags, positional forms, stdout/stderr split and exit
codes below stay exactly as r6.77 (source: `internal/command`). v7 may print
less on stderr, never different stdout.

| Command | Flags and forms | Exit codes |
|---|---|---|
| `myce run [flags] -- CMD...` runs the checkout as it is on disk, or an empty directory outside one or with `--portable=false` | `--gpu cuda\|xpu\|metal`, `--cpu N`, `--project` (default `default`), `--class`, `--deadline RFC3339`, `--name`, `--os macos\|linux`, `--detach`, `--wait`, `--out DIR` (requires `--output` outside a checkout), `--output NAME` (repeat; keep for `result` or `--out`), `--input PATH\|DEST=PATH` (repeat; also send a local file or folder), `::: VALUE...` after `CMD` (one run per value), `--key`, `--supersedes ID`, `--notify TARGET` (env `MYCE_NOTIFY`, overridden by `--wait` or `--out`) | the command's own code with `--wait`; 125 Mycelium/run failure; 126 detached (Ctrl-C), job continues; 64 usage |
| `myce run --entry NAME [--adapter PATH] [--platform P] [--input DEST=PATH]... [--wait\|--out DIR] [-- ARGS]` | adapter entry; `--gpu --cpu --project --name --detach --output` refused with an entry | as above; 75 `submission_busy` after 30 minutes behind a concurrent run from the same checkout |
| `myce submit [--files-from DIR] job.yaml` | prints the job ID | 0/1 |
| `myce init [--entry NAME] [--resumable] [--lock FILE] [--python VER] [-- CMD]` | writes an adapter entry | 0/1 |
| `myce spec check [--resolve] [--smoke] [--package-cache DIR] [--inspect-nas] [--files-from DIR] [--entry NAME] [--platform P] [--json] FILE [-- CMD]` | offline check; `--resolve` asks the queue (read-only); `--smoke` stages and runs locally, offline | 0/1 |
| `myce portability [--adapter PATH] [--entry NAME] [--extension NAME@VER] [--project P] [--json]` | read-only advice | 0/1 |
| `myce status [JOB] [--json] [--history] [--sections LIST]`, `myce status --project P [--since D]` | default: state, one sentence, next action; `--project`: counts, then what failed or stalled | 0/1 |
| `myce wait JOB... [--timeout D]` | follows every named job in batches | 0 when all succeeded, 1 failure, 5 a hold to fix or only stalled jobs left |
| `myce result JOB --out DIR [--attempt N]` | verifies size and SHA-256 | 0; nonzero with the code on stderr (`result_expired`, ...) |
| `myce logs JOB [--follow]` | | |
| `myce pause JOB --reason TEXT [--until RFC3339] [--yield --project P [--confirm-restart]]`, `myce resume JOB` | | |
| `myce cancel [--wait] [--timeout D] JOB`, `myce cancel [--wait] --project P --key K` | | 75 release still pending at the deadline |
| `myce notify set TARGET --project PROJECT`, `myce notify attach JOB_ID TARGET`, `myce file put [--project P] FILE`, `myce file get --size-bytes N SHA256 DEST` | | |
| `myce extension init [--name N] [--gpu P] FOLDER`, `myce extension add [--local] FOLDER`, `myce extension list [--gpu P --device N]`, `myce extension check --static [--digest SHA256] FOLDER`, `myce extension check --gpu P [--device N] [--digest SHA256] [--host H] [--timeout D] [--reserve] NAME@VERSION` | `check` runs the registered variant's check as a queue job (project `extension-check`, keyed by the printed check ID) pinned to the host and device, and prints the r6.77 report line, `check ID ...` and `PASS check NAME@VERSION` | 0 passed; 1 failed or refused |
| `myce dev -- CMD` | disposable queue, 2 fake workers by default; sets `MYCE_QUEUE`/`MYCE_TOKEN` in the child env | the child's code |
| `myce join`, `myce leave [--name H] [--now]`, `myce invite`, `myce install`, `myce uninstall`, `myce version`, `myce skill` | operator; keep the names | |
| `myce host off\|on\|status [HOST] [DEVICE] [--wait] [--timeout] [--reason] [--expected-return] [--stop] [--history]`, `myce policy get [--yaml]\|set --if-revision N`, `myce parity list\|add\|remove`, `myce release approve ...` | operator; keep the names | |

Every queue command takes `--config`, `--queue` (env `MYCE_QUEUE`), `--token`
(prefer env `MYCE_TOKEN` or the installed config) and `--joining-file` (env
`MYCE_JOINING_FILE`). Calls have no fixed timeout: they fail with
`queue_stalled` only when `GET /api/ping` shows the queue stopped making
progress.

`myce status --json` keeps `jobs[].{id,name,project,state,machine,since}` and
`local.{queue,host}` (the menu-bar app decodes them), and the app runs
`myce leave --now`.

### 3.2 HTTP API

Consumer routes are the `contract.Route*` constants above the "Worker" line
in [`paths.go`](../../v7/contract/paths.go), with r6.77 methods, bodies,
status codes and error codes. Specifics a writer can miss:

- Auth: `Authorization: Bearer TOKEN` (and HTTP Basic with the token as the
  password for the web page and its data). 401 `authentication_required`. Only
  `POST /api/invites/redeem` is unauthenticated.
- Errors: `{"error": text, "code": snake_case, "field"?: name}`, with
  `Retry-After` on retryable refusals. Exact bodies:
  `docs/schemas/error-v1.schema.json` and `docs/schemas/examples/error-*.json`.
  A private cause never reaches the body; untyped 5xx errors are
  `request_failed`.
- `POST /api/jobs` takes a `Spec` with `submission_key`, unknown fields
  refused; `POST /api/jobs/notify` is the same with header
  `X-Myce-Completion-Target`. A new job whose target has no completion
  registration in its project is refused with `completion_target_unregistered`.
  The Python client safely replays keyed submissions after a lost reply.
- `POST /api/jobs/{id}/notify` takes `{"project":"p","target":"done"}`
  under job control authorization. It binds the parent job to a completion
  receiver in its owning project and returns `{"delivery_id":"job-completion/JOB"}`.
  A repeat preserves the binding and delivery outcome. A different target
  returns `completion_target_conflict`. An eligible terminal job becomes due
  immediately. A new binding after the original retry window returns
  `result_expired`.
- Completion webhooks POST `{delivery_id, event: "completed", job_id,
  status, finished_at, result_reference}`. `finished_at` is the RFC 3339
  job finish time. Failed jobs also carry `diagnostic_code`, `reason`
  and `next`. Delivery uses the retry window in §2.8.
- `PUT /api/notify/receivers/{project}/{name}` with
  `{"url":"https://receiver.example/hook","event":"submitted","class":"production"}`
  registers a project-wide subscription after the receiver accepts the
  registration canary. Omit `class` for all classes. Omitting `event` or
  specifying `"completed"` registers a completion target and accepts no
  class filter. Use separate receiver names to receive both events.
- Submission webhooks POST `{delivery_id, event: "submitted", job_id,
  project, class, submitted_at}`.
  `class` is the normalized job class and `submitted_at` is the
  RFC 3339 submission time. Delivery uses the retry window in §2.8.
- `GET /api/jobs/{id}` accepts a unique ID prefix; `?view=wait` returns
  `{id,state,reason}` until terminal, then the full job. Every job reply
  (GET, submit, pause, resume) carries r6.77's privacy projection of the
  spec: identity, scheduling and placement fields only, `spec.run` as `{}`,
  and `spec_projection.omitted` listing every path it never carries
  (`contract.SpecOmitted`: the command, arguments, environment, execution
  form, sidecars, files and inputs among them). A fan-out piece names its
  key in `batch.pieces`. Execution facts for the exact current attempt:
  `attempt`, `release_confirmed` (r6.10/r6.77: true only when that attempt's
  release is proven), `extension` `{name, version, digest}` (r6.10/r6.77:
  the registered extension it runs) and `allocated_devices`, plus v7's own
  `device_exclusive` (r6.77's job reply had no such read): true when the
  attempt was granted its devices whole, so no other attempt shared them,
  false when it could share them, absent when no attempt was granted.
- `POST /api/wait`: up to 256 IDs; long-polls up to `seconds` and returns as
  soon as any job's revision passes its `after` value.
- Full job replies follow [job-v2](../schemas/job-v2.schema.json). MY-78
  replaces the project-level `priority_policy` with the job's effective
  scheduling priority in `spec.job_priority`. Cancel and ledger replies use
  [cancel-ack-v1](../schemas/cancel-ack-v1.schema.json) and
  [job-ledger-v1](../schemas/job-ledger-v1.schema.json).
- Files: `/api/files/uploads/` is tus 1.0 (POST create with `Upload-Length`
  and the digest in metadata, HEAD for the offset, PATCH to append; finishing
  verifies size and SHA-256). `GET|HEAD /api/files/blobs/{sha256}` returns
  `Content-Length` exactly and `ETag: "SHA256"`, and supports `Range` for
  resumed downloads. `POST /api/files/input-claims` keeps answering
  `{id: "claim-SHA", project, class, file}` for clients that still ask (any
  claim is good). `POST /api/files/preflight` answers `{ok: true}` or 507
  `file_store_capacity`.
- `GET /api/ping` answers without taking the queue lock:
  `{"version":1,"fingerprint":PIN,"queue_progress":{...}}`, where progress
  counts committed transactions so a client can tell a slow queue from a
  stalled one.

### 3.3 Job spec

- The wire form is `contract.Spec` exactly (the r6.77 JSON field set). The
  test `TestSpecDecodesDocumentedExamples` pins it to the documented examples.
- `diagnostics.reports` (`[{path, format}]`) is accepted as r6.77 accepted
  it. r6.77 kept each report file when the command failed (and parsed its
  JUnit failures into a summary that §3.7 retires); v7 folds each report into
  `keep_on_failure` with its format. The fold runs after the submission key
  is answered, so a keyed resend matches r6.77's fingerprint of the body as
  sent, including for imported keys.
- The authoring forms (batch YAML and adapter entries) are r6.77's: the top
  fields of `docs/jobs.md` (`name`, `project`, `priority`/`class`,
  `deadline`, `submission_key`, `run.command`, `run.env`, `needs.*`,
  `environment`, `targets`, `inputs`, `shared_inputs`, `model_snapshots`,
  `outputs`, `pieces`, `after`) plus `advanced:` with the fields of
  `contract.Advanced`. YAML is strict: one document, at most 1 MiB, unknown
  fields refused. `needs.platform` takes `cuda|xpu|metal|cpu|fake|any`, a
  `{required: [...]}` or a `{preferred: [...]}`. YAML `pieces:` lowers to wire
  `fan_out`.
- Adapter file: `docs/adapter.md` is the format reference and
  `internal/authoring` the r6.77 behaviour. Package `author` must lower every
  entry r6.77 accepts to the same wire spec, so content-derived submission
  keys stay stable (a repeat after cutover returns the imported job).
- Validation refusals keep their r6.77 codes for the cases the skill and docs
  name: `checkpoint_policy_unsupported`, `job_worker_data_unsupported`,
  `job_platform_invalid`, `job_placement_invalid`, `job_execution_invalid`,
  and `no_qualified_target` (with `require_target`). Shard-capable commands
  opt in with `needs.gpu.shardable`.

### 3.4 Results and file retrieval

- `myce result JOB --out DIR` downloads every `output_refs` entry to
  `DIR/NAME`, recreating subfolders and verifying size and SHA-256; a fan-out
  parent gives `DIR/KEY/NAME`. `--attempt N` fetches that failed attempt's
  `kept/NAME` files.
- The Python client's `download_result(s)` reads `state`, `files_expired` and
  `output_refs` from the job reply and fetches `/api/files/blobs/{sha256}`.
  After 72 hours `files_expired` is true and fetches return 410
  `result_expired`.
- Result names are clean relative paths; a symlink in an output folder, an
  empty folder or an unmatched glob fails the output contract.
- The worker can read what the job can't (the fleet token among them), so
  every file it reads on a job's behalf (outputs, `keep_on_failure` files,
  checkpoint markers and generation files, progress) is opened beneath the
  job's folder one component at a time with `O_NOFOLLOW` (package
  `confine`), checked as a regular file on the open handle, and uploaded
  from that handle. A symlink anywhere on the path, even one swapped in
  after the listing, is refused.

### 3.5 Checkpoint contract

The job side is the Python helper
(`clients/python/src/mycelium/checkpoint.py`) and
`docs/files.md#resumable-jobs`. The worker must honour exactly:

- `MYCE_CHECKPOINT_DIR` exists, is writable, and holds the newest accepted
  generation, restored before launch. `MYCE_CHECKPOINT_PROTOCOL` is
  `checkpoint-local-files-v1` for `checkpoint: local_files` jobs.
  `MYCE_CHECKPOINT_INTERRUPTION_SECONDS` is the host's measured mean time
  between interruptions (the helper's save interval uses it).
- A generation is `generation-N/` (N strictly rising) plus `generation.json`
  written last, atomically:
  `{"protocol":"checkpoint-local-files-v1","myce_checkpoint":{"generation":N,"save_seconds":S,"files":{"generation-N/PATH":{"sha256":..,"size_bytes":..}}}}`,
  at most 1 MiB, every path under `generation-N/`. Names ending `.tmp` never
  count.
- While the job runs, the worker writes `.myce-sending.json` (the marker it
  is sending) before it uploads, and `.myce-accepted.json`
  (`{"protocol":..,"generation":N,"marker":{"sha256":..,"size_bytes":..}}`)
  after the queue accepts. The helper keeps only the newest, the newest
  accepted and the one being sent; the worker never deletes a generation newer
  than the accepted one.
- On SIGTERM the job saves at its next safe point and exits; the worker then
  publishes the final generation after exit. A save never waits for the
  previous upload. The final publication writes no new file on the disk
  the save may have filled: no helper is left to retire generations, so no
  sending record, and a failed acknowledgement after the queue accepted
  costs nothing. A result that requeues the job (a planned stop, a host
  fault) waits for that publication: a local failure keeps the generation,
  is reported as `checkpoint_publish_pending` and tried again each check-in
  period, or by the next worker process, and the attempt settles only once
  the generation is accepted or proven invalid.
- Acceptance is attempt-specific: the queue accepts a generation only from the
  current attempt, only above the accepted generation, only after every file
  is in the store.
- Resume stays on the target that wrote the newest save while such a machine
  exists, unless `resume_compatibility` lists targets (PyTorch-format helper
  saves, `myce-torch.pt`, may move anyway). If no usable save at or above the
  accepted generation is found at launch, the job fails with
  `checkpoint_floor_missing`, naming the generation and affected files.
  The submitter can repair the save and submit a new job.
- `local_files` doesn't cover pieces, `after:` stages, extensions or
  `worker_data` jobs; those keep `resumable: true` with no checkpoint policy
  and the same directory layout. A resumable plain command without
  `checkpoint: local_files` is refused with `checkpoint_policy_unsupported`.

### 3.6 What a job sees

`MYCE_JOB_ID`, `MYCE_ATTEMPT`, `MYCE_CHECKPOINT_DIR`, `MYCE_DEVICE`,
`MYCE_PLATFORM`, `MYCE_GPU_COUNT`, `MYCE_MACHINE`, `MYCE_CPUS` and thread
defaults (`OMP_NUM_THREADS MKL_NUM_THREADS OPENBLAS_NUM_THREADS
VECLIB_MAXIMUM_THREADS NUMEXPR_NUM_THREADS RAYON_NUM_THREADS GOMAXPROCS`,
unless `run.env` sets them), `TMPDIR` in its scratch, `MYCE_SCRATCH_DIR`,
`MYCE_PROGRESS_FILE`, `MYCE_INPUT_*`, `MYCE_MODEL_*`,
`MYCE_SIDECAR_NAME_PORT`, `MYCE_MEMORY_LIMIT_BYTES` when capped, and
`run.env`. CUDA jobs get `CUDA_VISIBLE_DEVICES` as integer ordinals of the
job's own device view with `CUDA_DEVICE_ORDER=PCI_BUS_ID` (a single GPU under
device-node isolation is `0`); XPU and Metal get their platform selectors.
The command runs in a private attempt folder.

### 3.7 Deliberate changes consumers can see

Each is a field or reason no consumer depends on; the integration pass edits
the scenario that asserted it and names the change.

- `hold.kind` takes the 16 codes in `contract/reason.go` instead of 63;
  `hold` gains `by` and loses `expires`.
- `host_avoidance` and other r6.77 diagnostics leave the job reply.
- Status text is shorter; `--history` JSON is v7's ledger.
- r6.77 workers are refused with HTTP 426 (the fleet cutover is all at once,
  §6.2).

## 4. Architecture

### 4.1 Where v7 lives

**A `v7/` directory in the existing module** (`mycelium/v7/...`), not a new
module. v7 uses one `go.sum`. P10 embeds `go.etcd.io/raft/v3` in the
queue role. The cutover becomes "point `cmd/myce` at `v7/cmd`,
delete `internal/` and the old `cmd/myce` files", with no import-path rewrite
of a nested module. The import overlay (§6.1) compiles against the r6.77 tree
it reads. The r6 source tree was removed after cutover (#2985). A mechanical
`git mv v7/* .` with an import rewrite is optional.

Writers merged to branch `v7` until the cutover. Since 2026-12-09 `main`
carries v7; merge there.

### 4.2 Packages and one-way imports

```
v7/contract   shared types; imports nothing from v7
v7/store      <- contract                  SQLite facts, replay batches and durable apply
v7/core       <- contract, store           queue authority; implements contract.Queue
v7/learn      <- contract                  estimates (pure)
v7/plan       <- contract                  planner (pure)
v7/files      <- contract                  blob store, NAS copies, tus, transfer, stager, sweep
v7/api        <- contract                  HTTP handler, status, page, health, delivery
v7/env        <- contract                  environments, extensions, variants, resolve, portability
v7/author     <- contract                  adapter and batch YAML, source freeze, receipts, init, smoke
v7/runtime    <- contract                  process launch, isolation, custody, freeze (build tags)
v7/probe      <- contract                  inventory, samplers, owner signals, fake inventory
v7/worker     <- contract                  worker loop and move path
v7/client     <- contract                  Go HTTP client (consumer + WorkerAPI)
v7/cli        <- contract, client, author  myce commands
v7/install    <- contract, client          install, join, invite, service units, release
v7/dev        <- every package             myce dev
v7/cmd        <- every package             main wiring (integration owner)
v7/shared     <- contract, store           embedded Raft, peer transport and snapshots (P10)
```

Only `cli` imports `client` and `author`; only `dev` and `cmd` import across
pieces. Every other cross-piece call goes through a contract interface or
function type, wired in `v7/cmd`.

### 4.3 Data flow

```
consumer or worker -> API -> standalone writer or shared leader -> core
standalone write   -> SQLite facts + migration journal when enabled -> publish
shared write       -> prepare -> Raft quorum -> SQLite apply -> publish -> reply
shared read        -> leader ReadIndex -> apply through barrier -> consistent view
worker             -> stage -> prepare -> run -> upload -> complete -> release
```

- **A plan pass** runs whenever state changed since the last pass (a submit,
  a check-in that changed room, a completion, a tick), coalesced so at most
  one pass runs and one is pending. Learning the estimator from observations
  runs outside the lock. One writer serializes plans and every change to
  placement inputs (MY-30, MY-70). Snapshot under `q.mu`, do verification
  outside it and the writer, then recheck custody, file generations,
  revisions and all ranked inputs in the writer. Recompute stale plans.
  In shared mode keep one proposal outstanding. Release `q.mu` before
  storage and quorum waits. Apply proceeds independently of the writer.
  Publish matching SQLite and memory versions before replying or waking
  event readers. A prepared grant confers no authority.
- **A check-in** records volatile samples in memory. Persist the round,
  receipt and custody decisions together before returning directives (§4.4).
- **Shared reads** go to the leader. Each read barrier has a unique context
  across retries and restarts. Other members can show explicitly stale
  diagnostics locally.
- **Facts only in SQLite**: jobs (spec, state, revision, timestamps, counters,
  current attempt, pause), attempts (machine, session, variant, devices,
  grant/start/end times, outcome, result), submissions, accepted checkpoints,
  file references, observations, machines (identity, inventory, role,
  maintenance), policy, parity, extensions, receivers, settings, logs, health
  events, and the change log. Waiting history, reasons, the idle ledger,
  status and estimates are computed.
- **Retention.** A finished job's records (job, attempts, logs, ledger,
  observations, submission binding) are deleted 7 days after it finishes,
  once every attempt's release is confirmed and its deletion receipt is
  7 days old, unless a live job names it (parent, superseded job, piece
  dependency). Pieces go after their parent. Observations are folded into
  the learned state (`learn.State`: decayed route moments, memory windows,
  first peaks, staging rates, clean peaks per work, interruptions per
  machine) before they go, so estimates do not change. The change log, its
  events and event receipts keep 24 hours; capacity misses 24 hours;
  completion deliveries 72 hours. Expiry runs as bounded decisions (at most
  64 records each), oldest first, and records no change.
- **Startup** restores the applied index and membership together, replays
  committed changes and loads current jobs, attempts, machines and fences.
  Page history from SQLite. Only a leader through its current-term barrier
  can reconcile workers or run decision loops in shared mode.

### 4.4 Worker protocol

The current and previous releases of the queue and worker can exchange messages
during a rolling update. Both sides ignore unknown JSON fields, including
fields nested in inventory, receipts and directives. Add only optional fields
that either side can safely omit or ignore. Stage removals
and renames over two releases. First make readers accept both forms while
writers keep sending the old form. Switch writers in the next release and
keep reading the previous release's form during the roll. Consumer job specs
and operator requests, including `/api/workers/{id}/leave`, remain strict.

Use the existing `stop` and `kill` actions for stops whose behavior only
needs additive fields. An unsupported action is logged and has
no effect on the attempt.

`contract/worker.go` carries one inventory and its reply. Deploy support
for [round fencing](../design-queue-consensus.md#fence-every-check-in-round)
and durable launch journals before activating shared mode. Require those
capabilities on every worker that can act. A check-in still authorizes
launch without a separate round trip.

1. The plan commits an unsent grant for attempt N of job J to machine M
   and its session. Only a committed offer can start N.
2. M sends increasing rounds, one inventory outstanding. Reject older
   rounds and equal rounds with changed bytes. Return only the recorded
   receipt on an identical retry. Never reconcile that inventory twice.
   Commit each new round with its digest, receipt, session, ledger and
   custody decisions before replying, including **every resend** of
   `start N` after a lost reply. A fresh round can resend the same offer
   while it remains valid. The worker checks cluster, term, session,
   ledger, machine and round and acts once per `AttemptRef`. Journal the
   launch before the next inventory and supervisor custody before execution.
   Sync the file, rename atomically and sync the directory. A failed
   durability step blocks launch.
3. The worker reports N's phase on every check-in. A launch it can't make
   (local room gone, staging failed, build failed) is reported `refused` with
   a typed cause. A job fault ends the job and sends one completion. An
   environment build failure without evidence of a job fault records an
   infrastructure loss and prefers another eligible machine. An unavailable
   launcher or supervisor can block the affected route until the worker
   session, version or inventory changes. Launcher and supervisor failures
   count as losses even before the command starts. A busy launcher waits
   for release. Disk and memory shortages wait for resource evidence.
   These capacity waits cost no loss, including at the first custody write.
   A background build reporting an incompatible package manager with
   `build_repair` waits for a worker restart after repair or publication of
   the environment. Other eligible workers can take the job immediately.
   A launch fault reported on exit follows the same rules. A host OOM kill
   also raises the next RAM reservation using the kernel peak. A kill at the
   job's own memory cap ends the job with `memory_killed` and the measured
   peak, even while a sidecar is still starting.
   Any other host failure before the command starts, such as staging, a
   package build or the launch itself, closes that route for a minute, then
   twice as long after each failure in a row, up to 32 minutes. A launch that works, or a new
   worker session, release or inventory fingerprint, clears the delay. The
   hold names the failed operation and last completed step. Other routes can
   take the same job. A sidecar that isn't ready within its timeout, or exits
   before it is, follows this rule and counts as a loss. The third such
   attempt in a row fails the job with `sidecar_failed`. A sidecar that can't
   be executed fails it at once, like the command. An attempt whose GPU
   server ended first is ended and counts as a loss. After two of them the
   job starts without a GPU server, so a broken server never fails it.
   Other host refusals before launch inform the success estimate without
   spending that budget. For background builds, a preparation receipt binds
   the failure to the waiting jobs and lets the queue count it once across
   repeated check-ins.
4. On exit the worker uploads outputs, then calls
   `POST /api/workers/complete`. The queue verifies the outputs, commits
   acceptance or failure, and the next reply says `release N`. The worker
   cleans N and stops reporting it.
5. A worker restart creates a new session. Send `previous_session`, ledger
   proof and the recovered inventory. Atomically rebind current attempts
   and fence predecessor sessions, including delayed inventories and
   rebinds. Adopt proven trees, deliver recorded exits and relaunch only
   proven pre-start records after reconciliation. Preserve ambiguous
   custody. Use `Stale` to stop displaced attempts through the worker stop
   path. Re-execute upgrades only between `Runner.Start` calls.
6. After launch, local bookkeeping errors do not decide a result. Resume
   logs from the queue's committed stream offset. Collect successful
   outputs and retry delivery until the queue settles them. A final
   save a requeued job resumes from is published before the result (§3.5). The runtime takes the command's exit
   from the supervisor's own pipe, or for an adopted tree from the record
   file the supervisor reserved before the job ran. An exit neither holds is
   lost by Mycelium, not the job: the worker reports a host fault
   (`exit_unknown`), the queue requeues the job without blame, and the
   attempt's folder is kept until the worker next starts.

Check-in period: the reply's `Period`, about 1 s while anything changes and
longer when nothing does, measured from queue load. A v8 worker can also
wait for an authenticated, session-specific hint that a new order for one of
its attempts (start, stop, cancel or kill), new build, prefetch or tool check
needs its attention. The hint only requests an early
check-in. It carries no job data, renews no lease and authorizes no action.
An older peer or a lost hint leaves normal check-ins in force. The measured placement
allowance and the custody deadline serve different decisions. See the
[custody model](custody-model.md) for expiry, proofs and accounting.

## 5. Pieces

Budgets are production lines. The total is 48,600 including the contract;
1,400 is held in reserve for integration. Test ceilings are 70% of each
budget.

| # | Piece | Packages | Owner | Budget | Contract it builds against |
|---|---|---|---|---:|---|
| P0 | Contract | `v7/contract` | architect (done) | 1,900 | — |
| P1 | Queue core, store, cutover import | `v7/store`, `v7/core`, `v7/cutover` | writer 1 | 7,700 | Queue, Planner, Estimator, Blobs, VariantCompiler |
| P2 | Planner and learning | `v7/plan`, `v7/learn` | writer 2 | 5,000 | Snapshot, Plan, Reason, Observation, Estimate |
| P3 | API, status, health | `v7/api` | writer 3 | 4,300 | Queue, Blobs, AdviceFunc, routes |
| P4 | Files | `v7/files` | writer 4 | 5,400 | Blobs, Transfer, Stager, Sweeper, Queue.CondemnFiles |
| P5 | Worker and move path | `v7/worker` | writer 5 | 4,800 | WorkerAPI, Runner, Prober, Environments, Stager, Transfer, Sweeper |
| P6 | Runtime and probes | `v7/runtime`, `v7/probe` | writer 6 | 6,200 | Runner, Process, Prober |
| P7 | Environments, extensions, authoring | `v7/env`, `v7/author` | writer 7 | 5,800 | Environments, VariantCompiler, AdviceFunc, Submission |
| P8 | CLI, client, dev, install, release | `v7/cli`, `v7/client`, `v7/dev`, `v7/install` | writer 8 | 6,100 | WorkerAPI, Submission, NodeConfig, routes |
| P9 | Wiring | `v7/cmd` | integration owner | 200 | all |
| P10 | MY-40 shared authority | `v7/shared` | writer 1 after P1, or integration | 1,200 | P1 replay batches and durable apply |
| | **Total** | | | **48,600** | |

With six writers: writer 1 takes P3 after the store, and writer 6 takes P8's
install half. With eight, the table stands. Every piece can start now: no
piece needs another's code, only the contract and fakes.

### P1. Queue core, store and cutover import (writer 1)

**Functionality.** The queue authority: everything in §2.2 and the queue-side
halves of §2.3, §2.5 and §2.6. Submission (validation, folding `advanced`,
idempotent keys, 409 conflicts, reserved cancelled keys), cancellation with
exact release, pause/resume/yield, pieces and dependencies, attempts (grant,
start, adopt, stale refusal, complete, accept or fail), checkpoint
acceptance, loss history, `give_up_at`, start windows, retention
marking (72 h) and the file reference index with `CondemnFiles`, completion
bookkeeping for `--notify`, host maintenance, leave, policy, parity,
settings, logs and the job ledger, the post-commit event stream, building
the snapshot and applying the plan, and the observations `learn` reads
(every ended attempt with its outcome: planned and cancelled are recorded and
teach nothing). Explicit pause reasons are set by core; every other
reason comes from the plan.

**Interface.** `*core.Queue` implements `contract.Queue` (which embeds
`contract.WorkerAPI`).

```go
package core

type Config struct {
	DB            string // SQLite path
	Clock         contract.Clock
	Blobs         contract.Blobs // Stat outside the lock only
	Planner       contract.Planner
	Learn         func(obs []contract.Observation, now time.Time) contract.Estimator
	Variants      contract.VariantCompiler
	FileRetention time.Duration // default 72h; 0 keeps everything
}

func Open(cfg Config) (*Queue, error)
func (q *Queue) Close() error
```

P1 owns `store`. Keep one table per fact (§4.3), WAL, `synchronous=FULL`
and short transactions. P10 uses its
[replay contract](../design-queue-consensus.md#make-v7-writes-replayable).
Prepare exact, versioned effects before commit. Include SQLite storage
classes, index values, order-sensitive row IDs, append counters after
pruning, explicit deletes, delivery effects, migration markers and
receipt-only writes. While seeding, commit the standalone migration journal
atomically with each source transaction. In shared mode apply committed
batches in order with the receipt, event rows, queue sequence and applied
index in one transaction. Persist membership with its applied index.
Publish after apply. The existing event stream alone cannot seed a replica.

**Owns.** `v7/store`, `v7/core`, `v7/cutover`, the queue's SQLite schema, the
`.myce-format` marker of the queue state root, the dump format in §6.1.

**Acceptance.**
- Fake-clock unit tests: a keyed submit returns the same job (including after
  success); a different spec gives `submission_key_conflict`; cancel by key
  before submit reserves the key; cancelling a running job stays `pending`
  until the worker's exact release, then `confirmed`; pause/resume revision
  checks; deploy-length gaps preserve custody; expiry requeues from the last accepted save with the right counter; production and experiments can succeed after repeated
  infrastructure losses; planned stops charge nothing; `give_up_at` and `start_by` fail
  visibly; a dependency becomes ready on its piece's acceptance; stale
  results, checkpoints and logs are refused.
- Restart: stop the process mid-flight (fake clock), reopen; running and pre-start grants survive the full reconnect window;
  keyed replay after restart.
- Lock: a `Blobs` fake that blocks in `Stat` never blocks another machine's
  check-in.
- Replay across a crash at every commit boundary. Compare typed rows,
  next append IDs, order, receipts, delivery obligations and indexed reads.
- Clock lint: no `time.Now`, `Sleep`, `After` or `Tick` in `core` or `store`.
- Import: a synthetic r6.77 dump in testdata imports with every job, attempt
  count, key, accepted checkpoint, file ref, extension, machine and policy
  intact; a non-terminal job with a retired format is reported.
- Load: 15,000 retained jobs and 60 live jobs open in under 2 s on a laptop;
  check-in p99 under 50 ms with 10 machines and 500 queued jobs.

### P2. Planner and learning (writer 2)

**Functionality.** §2.4 entire, and memory v2's R1–R5 (R4's queue-side
forecast only). `plan` is a pure function: no I/O, no clock reads (time is
`Snapshot.Now`), deterministic for a given snapshot. `learn` folds
observations into estimates: decayed mean and spread of accepted run time,
success over attributed ends, setup from measured build and check seconds and
staged bytes over the machine's measured staging rate, memory v2 E per pool
(window of the last 20 clean runs per work and platform family; R5 doubling
after a stop over E or a kernel kill), measured cores and save time. A
fingerprint change resets that machine's setup term.

**Interface.**

```go
package plan

func New() contract.Planner                              // Plan(contract.Snapshot) contract.Plan
func Check(s contract.Snapshot, p contract.Plan) []error // the invariants; tests and dev builds call it

package learn

func Build(obs []contract.Observation, now time.Time) contract.Estimator
```

**Owns.** `v7/plan`, `v7/learn`; the rank order, the tie order, what each
reason code means and how its `By` is derived, the idle-slot
classification.

**Acceptance.**
- `Check` invariants as property tests over at least 2,000 generated
  snapshots: every non-running job has one valid reason; `cant_run_anywhere`
  only when every machine rules it out; no start overcommits a pool by R1; no
  lower-ranked start takes room a waiting higher-ranked job can use (MY-70);
  production is never stopped for non-production; a job with no history
  places exactly by the tie order; idle slots are listed and classified.
- Table tests for the 2026-12-07 stuck cases (#2829, #2832, #2843): a job that
  failed on one machine runs on another, and reruns on the same machine after
  its retry delay when it is the only one; a 71 GB build with 150 GB free above the
  floor is not refused; device setup on an idle card beside sibling work
  starts; "can't run anywhere" is never scoped to one machine.
- One case each: the tail rule (`faster_elsewhere`), the backfill upper
  bound, the two-stop guard, scarce-host yield, production room-making (R2).
- `learn`: convergence on a fake series; planned and cancelled ends ignored;
  a fingerprint change resets setup; R5 doubling and recovery.
- Speed: one pass over 500 queued jobs and 12 machines under 20 ms.

### P3. API, status and health (writer 3)

**Functionality.** The HTTP handler for every route in `contract/paths.go`
over `contract.Queue`, `contract.Blobs.Handler()` and the advice functions:
auth, body limits, strict decoding, the error envelope, `Retry-After`, gzip
for status, `/api/ping` without the queue lock. Status: the `CompactStatus`
document, `--sections` and `jobs=` selections, `detail=full` history, the web
page (one HTML template, no external assets), and MY-52's three numbers from
`View.Plan.Idle`, unreasoned pins and device busy time. Health: alerts
derived from events and views (silent machine, a defect idle slot surviving a
fresh check-in, storage down, repeated host faults), delivered to the hook
executable with `--check` and JSON on stdin, never with the token.
Job webhooks wake from `Queue.Events` after commit. Completions are due after
the job's pieces settle. The queue stores outcomes per job and indexes
pending completions.
Submission obligations are committed with the job and recovered on startup.
Both webhook types use the same sender, retry and receiver allow-list
(public addresses unless `--notify-allow`). The sender looks up one
due submission per matching registration and schedules at most one POST
per receiver at a time. Completed POSTs are a write barrier for new POSTs
across receivers. Each retry carries the same `delivery_id`.

**Interface.**

```go
package api

type Options struct {
	Token       string
	Fingerprint string // pinned joining identity, echoed by /api/ping
	Resolve     contract.AdviceFunc
	Portability contract.AdviceFunc
	Join        http.Handler // /api/invites, /api/invites/redeem (package install)
	Fleet       http.Handler // /api/fleet/* (package install)
	Dev         http.Handler // /api/dev/* in myce dev only
	Local       *contract.CompactLocal
}

func Handler(q contract.Queue, b contract.Blobs, o Options) http.Handler
func Status(v contract.View, local *contract.CompactLocal) contract.CompactStatus
func Deliver(ctx context.Context, q contract.Queue, hook string, allow []string, clock contract.Clock) error
```

**Owns.** `v7/api`; regenerating `docs/schemas/*.json` from v7 types at
integration.

**Acceptance.** A route table test: every consumer route answers with
r6.77's status and error code for its documented cases (use
`docs/schemas/examples`); unauthenticated requests get 401 except redeem; no
response body or log line ever contains the token (the test scans them all);
`/api/ping` answers while a fake queue blocks every other call; a clean
handler restart resends no recorded webhook, and a crash between the
receiver's acknowledgement and its record resends it with the same
`delivery_id`; the status page makes no
external fetches.

### P4. Files (writer 4)

**Functionality.** §2.3 and §3.4, both sides. Standalone storage uses
`blobs/AB/SHA256` under the configured root, resumable tus uploads,
verification on finish, GET/HEAD with Range, ETag and exact length, the
507 floor check, retention and second copies on a NAS.

In [shared mode](../design-queue-consensus.md#files-stay-outside-raft)
use immutable names relative to independent shared storage. Route bytes
through healthy file endpoints. The leader commits session generations,
contiguous offsets, project-scoped wheel references, verified blobs and
checkpoint references. Flush bytes before acknowledging progress. Recheck
custody and file fences after verification. Commit condemnation before
removing the exact generation. Keep all bulk I/O outside `q.mu` and the
writer.

Client and worker responsibilities include `Transfer` (resumable, stall
detection by progress, no fixed deadline), the per-machine input cache
and `Stager` (uploaded inputs,
dependency outputs, shared NAS inputs with archive unpacking and manifests,
model snapshots from the hub with the worker-local `hf_token` secret, all
verified by digest and cached by content identity), output collection
(files, folders, globs; refusing symlinks, empty folders and unmatched
globs), the worker-side checkpoint publisher (watch `generation.json`, write
`.myce-sending.json`, upload, publish, write `.myce-accepted.json`, never
delete anything newer than accepted), and the one disk sweep (`Sweeper`)
inside the worker's storage reservation. The worker's writes and the queue
store keep the floor `max(40 GiB, total/100)` on macOS and
`max(min(40 GiB, total/4), total/100, 256 MiB)` elsewhere.

**Interface.**

```go
package files

func OpenStore(root string, floor uint64) (contract.Blobs, error)
func Sweep(ctx context.Context, q contract.Queue, b contract.Blobs, retention time.Duration, clock contract.Clock) error // one pass
func NewTransfer(base, token string, hc *http.Client) contract.Transfer
func NewStager(cacheRoot, nasRoot string, t contract.Transfer, s contract.Sweeper) contract.Stager
func NewSweeper(lent uint64) contract.Sweeper // 0: no reservation, MY-58 headroom
func Collect(dir string, outputs map[string]string) (map[string]string, error) // name -> local path, contract checked

// Publisher runs beside one resumable attempt.
type Publisher interface {
	Run(ctx context.Context, dir string, ref contract.AttemptRef, api contract.WorkerAPI) error
	Final(ctx context.Context) error // after exit: publish the newest generation
}

func NewPublisher(t contract.Transfer, machine, session string) Publisher
```

**Owns.** `v7/files`; the on-disk store layout; the worker side of the
checkpoint folder protocol.

**Acceptance.** A tus upload interrupted at 50% resumes from the server
offset and verifies; a corrupted byte fails verification and leaves no blob;
HEAD returns the exact length and ETag; Range resume; 507 when the floor would
be crossed; retention removes a 73-hour-old unreferenced blob and keeps a
live job's input however old; a submit racing condemnation is refused as
retryable; the real Python helper's `save_files` loop (run with `python3 -I`
when available) publishes generations, sees `.myce-accepted.json` and keeps
at most three; an archive shared input and a manifest tree stage; output
contract refusals. In shared mode lose one file endpoint mid-PATCH,
resume on a different mount root and verify the result. Check wheel
isolation and stale cleanup after a digest is reused.

### P5. Worker and move path (writer 5)

**Functionality.** One loop per machine: probe inventory, check in every
`Period` and on change, carry out directives exactly once per `AttemptRef`.
A sampler beside the loop reads the machine every `Period` and on each host
signal; each check-in carries the newest finished sample, so a probe that
blocks (a driver busy with a large allocation) never silences the machine.
Memory is applied as soon as it is read, one reading at a time, because a
reading consumes the kernel's stall event. The slower inventory, disk and
cache readings follow beside it and never replace newer memory evidence.
While any attempt runs, it also reads memory alone every 200 ms, or sooner
while RAM is going so fast that half of what is free would be gone by then, for the
RAM stop and per-pool high-water marks in the [v7 memory model](memory-model.md).
Launch path: stage inputs → prepare the environment (and check, when asked)
→ build the job environment (§3.6 and the secret rules) → `Runner.Start` the
command and sidecars (readiness, ports) → stream logs in batches → on exit
collect outputs, upload, `Complete` → on `release`, clean. The move path
(§2.5): cooperative stop with save, enforce an explicit checkpoint cap
where safe, publish the final checkpoint after exact exit, owner freeze and thaw
(MY-65, MY-72), the sleep notice, leave. The worker stops started attempts whose
complete reading is over their RAM E when RAM is at or below its reserve.
Environment builds give their RAM back first, within five seconds.
An OS memory warning holds new starts where the probe says it means no room
([memory model](memory-model.md#pressure-and-custody)). Wall time. On recovery, reconcile durable
custody under §4.4 before replaying any pre-start record. Adopt verified
trees with `Runner.Adopt` and retain unresolved evidence. Clean settled
attempts and remove unclaimed folders after accounting for custody.
Offline workers keep running and buffer logs and results. They start
nothing new. The machine's measured staging rate, interruption rate
and check-in timing go into its reports.

**Interface.**

```go
package worker

// Publisher matches files.Publisher, declared here so worker imports no other piece.
type Publisher interface {
	Run(ctx context.Context, dir string, ref contract.AttemptRef, api contract.WorkerAPI) error
	Final(ctx context.Context) error
}

type Config struct {
	Node     contract.NodeConfig
	API      contract.WorkerAPI
	Runner   contract.Runner
	Prober   contract.Prober
	Envs     contract.Environments
	Stager   contract.Stager
	Transfer contract.Transfer
	Sweeper  contract.Sweeper
	Collect  func(dir string, outputs map[string]string) (map[string]string, error)
	Publish  func(machine, session string) Publisher
	Clock    contract.Clock
	Version  string
}

func Run(ctx context.Context, cfg Config) error
```

**Owns.** `v7/worker`; custody record files under the state root; the job
environment assembly.

**Acceptance.** With fake Runner, Prober, Envs and Stager and an in-process
WorkerAPI fake: a lost check-in reply re-delivers `start` and the attempt runs
once; `refused` is reported with a cause; a stop with save publishes the
final generation after exit and releases; an explicit checkpoint cap can end
a save with release still awaiting exact exit; owner returns →
frozen within one sample, owner leaves → thawed; a saving job under owner
presence thaws at background priority, saves and moves; a restart adopts a
live attempt and reports `previous_session`; a stale directive kills and
cleans; offline for N periods, nothing new starts and buffered logs arrive in
order. Security: the job env never contains `MYCE_TOKEN`, `MYCE_QUEUE`,
`MYCE_JOINING_FILE`, or a proxy variable containing `@`.

### P6. Runtime and probes (writer 6)

**Functionality.** `runtime`: start a command and its sidecars as one owned
process tree with the attempt's directories, filtered environment, device
binding (CUDA ordinals in the job's view, XPU and Metal selectors), CPU
weight and opt-in memory cap. Linux: a cgroup v2 per attempt under the worker
slice (memory, CPU, freeze), a `/dev/shm` per attempt, bubblewrap namespaces for
sandboxed stages with the Landlock-and-seccomp path where namespaces are
refused, offline by default. macOS: process groups, Seatbelt profiles, SIGSTOP/SIGCONT freeze,
background priority. Exact kill of the whole tree with PID-reuse guards
(birth identity); custody records and `Adopt` after a worker restart;
per-attempt readings by memory v2's counting rule (cgroup
`anon+shmem+kernel`, NVML or DRM fdinfo device memory, macOS
`phys_footprint` over the tree). No attempt, sandboxed or plain, reads any
installed role's credentials, joining file or identity, a co-installed
queue's state, or r6.77's credentials and state left beside v7's: the
runner hides each of them behind a kernel boundary and keeps only the
worker's own state root and the attempt's grants open (MY-23). `probe`: inventory (OS, arch, CPUs,
RAM, chassis, devices per platform: NVML or `nvidia-smi` for CUDA, Level Zero
or sysfs for XPU, Metal through the system profiler; fingerprints), live
samples (pools with the RAM reserve, free CPUs, disk volumes and
floors), owner presence and signals (macOS idle time, sleep and wake, power
and thermal; Linux equivalents where they exist), shared-host pressure, and
`Fake` inventory for `myce dev`.

**Interface.**

```go
package runtime

type Config struct {
	StateRoot string // custody records
	Slice     string // Linux worker cgroup slice; "" on macOS
	Hide      []string // credentials and the roots that hold them; attempts never read them
}

func New(cfg Config) contract.Runner

package probe

type FakeDevice struct {
	Platform string
	MemoryGB float64
	Unified  bool
}

func Local(cfg contract.NodeConfig) contract.Prober
func Fake(cpus int, ramGB float64, devices []FakeDevice) contract.Prober // myce dev
```

**Owns.** `v7/runtime`, `v7/probe`, every build-tagged platform file.

**Acceptance.** Laptop: start and kill a tree that forks grandchildren and
verify none survive; freeze and thaw; adopt after a simulated worker restart
(new process, same custody file); PID reuse refused; env filtering and
`MYCE_TOKEN` removal as a table test; the fleet credentials unreadable from a
sandboxed child (bubblewrap on Linux, Seatbelt on macOS; skipped with a named
reason when the tool is absent). Linux: a cgroup memory cap kills inside the
attempt only. The live canaries (§7.4) cover device binding and readings per
machine kind.

### P7. Environments, extensions and authoring (writer 7)

**Functionality.** `env`: per-machine environment builds from exact uv, Pixi
and npm locks (and extension recipes with `build` steps and binaries),
content-keyed, verified, cached under the cache root and registered with the
sweep; measured build time; activation (PATH and variables); derived
qualification (present, fingerprint match, check passed against the bundled
baselines). A build charges measured cores, memory and disk; device setup
takes only its card. Extension registration, validation and digests
(r6.77's `Extension` JSON, so imported extensions keep their digests). The
`VariantCompiler`: spec and extension → variants, honouring `needs.platform`
required/preferred/any, `targets`, `allow_cpu_fallback`,
`advanced.pin.target`, `exclusive`, GPU counts and environment platforms. The
advice functions for `/api/resolve` and `/api/portability` with r6.77's JSON
shapes. `author`: the adapter file (strict YAML; entries, pieces, inputs,
outputs, environments, checks, extensions as entries with variants), batch
YAML, folding `advanced` into the wire form, frozen source bundles from a Git
tree of the files on disk (`prepare_source`), receipts under `.mycelium/receipts/`,
content-derived submission keys identical to r6.77's for identical entries,
`myce init` templates (including `--resumable`), and `spec check --smoke`
(stage source and inputs in a temporary directory, run one command offline,
with `--package-cache`).

**Interface.**

```go
package env

func New(root string, sweep contract.Sweeper, run contract.Runner) contract.Environments
func Variants(s contract.Spec, e *contract.Extension) ([]contract.Variant, error) // a contract.VariantCompiler
func Resolve(ctx context.Context, body []byte, v contract.View) (any, error)      // a contract.AdviceFunc
func Portability(ctx context.Context, body []byte, v contract.View) (any, error)  // a contract.AdviceFunc

package author

type InitOptions struct {
	Entry, Lock, Python string
	Resumable           bool
	Outputs             []string
	Command             []string
}

func LockEntry(ctx context.Context, adapterPath, entry string, o contract.Overrides) (contract.Submission, func(), error) // release after upload and receipt recording
func Batch(path string) (contract.Submission, error)
func Command(o contract.Overrides, cmd []string, gpu string, cpu int, project, class, name string) (contract.Spec, error) // myce run -- CMD
func Init(dir string, o InitOptions) error
func Smoke(ctx context.Context, adapterPath, entry, packageCache string, cmd []string) error
func Check(path, entry string) error
```

**Owns.** `v7/env`, `v7/author`.

**Acceptance.** Golden tests: every adapter and batch file under
`docs/examples`, `examples/` and the `internal/authoring` testdata lowers to
the same wire spec and the same content-derived key as r6.77 (record the
r6.77 outputs once with a throwaway program against the old tree and commit
them as testdata); unknown YAML fields refused; uv and npm builds with a local
package cache on a laptop (Pixi skipped with a named reason when absent);
qualification turns into preparation when the environment is evicted or the
fingerprint changes; variants for `platform: any`, preferred lists, CPU
fallback and pins as a table test.

### P8. CLI, client, dev, install and release (writer 8)

**Functionality.** `client`: the Go HTTP client for every consumer and worker
route, with bearer auth, keyed-submit replay on lost replies, and the
`queue_stalled` rule (a call fails only when `/api/ping`'s progress stops,
never on a fixed timeout); implements `contract.WorkerAPI`. `cli`: every
command in §3.1 with the same flags, stdout, stderr and exit codes; one
`myce wait`; status rendering from `CompactStatus` (state, one sentence, next
action). `dev`: `myce dev -- CMD` starts a disposable queue on a loopback
port, two workers with fake devices (`--workers`, `--fake-memory-gb`,
`--fake-unified-memory`), the real runner and the fake clock route, and runs
the child with `MYCE_QUEUE` and `MYCE_TOKEN` set. `install`: `myce install`
(detect the machine, ask nothing it can measure, write `NodeConfig`, the
credential at 0600, a launchd or systemd unit), `myce invite` (one line with
the queue address, the pinned fingerprint and a one-use ticket stored as a
setting), `myce join` from that line (pinned TLS redeem over HTTPS only,
write the config, start the unit, wait until the fleet sees the machine),
mDNS discovery that grants no trust, `myce uninstall` (leave, wait until the
queue holds nothing from the machine, then remove what install wrote),
`myce leave` (the worker exits once it holds nothing, and its service stays
down until started again). The credential keeps r6.77's files and formats,
so an install swaps in place and consumers read it unchanged: a pinned
machine's `joining.json` (`version`, `fingerprint` as the hex SHA-256 of the
queue's certificate, `token`, `address`), else `credentials.json`
(`MYCE_TOKEN="..."` lines). The queue keeps r6.77's joining identity
(certificate and key) at cutover, so existing pins still match. Install
places the identity (the previous install's, else a new one) before it
writes anything that marks the role as v7, so a rerun after a failed install
carries it again; the queue only loads it and refuses to start without one,
never minting a certificate of its own. v7's state
root is the role's `v7` folder, beside r6.77's untouched `state`. A Linux
worker starts a second delegated unit beside its own and keeps attempts there,
because systemd 258 and later can't restart a unit that holds them without
taking their limits. Both have `KillMode=process`, so a restart or upgrade
keeps running attempts. Release: `myce release
approve` (signed manifest, Ed25519 publisher key), the fleet target as a
setting; workers fetch and verify their artifact on check-in, replace the
binary in place (same path, same signature identity) and restart into
adoption, keeping running work (MY-55).

**Interface.**

```go
package client

type Config struct {
	Queue, Token, JoiningFile string
	HTTP                      *http.Client
}

func New(c Config) (*Client, error) // *Client implements contract.WorkerAPI and the consumer calls
func FromInstalled(configPath string) (*Client, error)

package cli

func Main(args []string, stdin io.Reader, stdout, stderr io.Writer) int

package dev

func Session(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int

package install

func Main(args []string, stdout, stderr io.Writer) int // install, uninstall, invite, join, leave, release
func Handlers(q contract.Queue, pin, token string) (join, fleet http.Handler)
```

**Owns.** `v7/client`, `v7/cli`, `v7/dev`, `v7/install`. The skill
(`skills/mycelium/SKILL.md` and its references) changes only if a flag's
behaviour changes, in the same change.

**Acceptance.** CLI golden tests of stdout, stderr and exit codes against a
fake API for every row of §3.1; `queue_stalled` only when ping progress
stops; a keyed submit replayed after a dropped reply returns the same job;
`myce dev -- sh -c 'myce run --out o --output r.txt -- sh -c "echo hi > r.txt" && cat o/r.txt'`
prints `hi` on a laptop; install writes a unit and config into a temporary
root without touching the real system (a root override); release
verification refuses a bad signature.

### P9. Wiring (integration owner)

`v7/cmd/main.go` wires `myce queue` through store → core (with `pour.New()`,
`learn.Build`, `env.Variants`, `files.OpenStore`) → api (with `env.Resolve`,
`env.Portability`, the install handlers) → the HTTP server. A cluster
root always starts through P10. Each member runs transport, Raft, durable
apply, snapshots and request routing. The standalone writer or ready leader
alone owns planning, `Queue.Tick`, startup mutations, retention decisions,
`files.Sweep`, `api.Deliver`, hooks and release decisions. Bind these loops
to the leadership term, stop them on withdrawal and fence in-flight
outcomes. Workers retain their own runtime and cleanup responsibilities.
`myce join` builds probe → runtime → env → files → worker with the client as
its `WorkerAPI`. Everything else goes to `cli.Main`, `dev.Session` or
`install.Main`.

### P10. MY-40 shared authority

Implement the [replicated queue contract](../design-queue-consensus.md)
in `v7/shared` with embedded etcd Raft. Three voters elect one leader.
Learners replicate and can report explicitly stale diagnostics. Route all
authoritative reads and writes through the leader. Persist Raft state
before dependent sends. Commit through a majority, apply locally through
P1 and fence every start-bearing round. Restore snapshots with their
applied configuration and replay committed entries before serving.

Bound both local stalls and outstanding commits even when heartbeats
succeed. Start reconnect grace when each leader can reconcile. Require the
[laptop and pair proofs](../design-queue-consensus.md#proof-required-before-deployment)
and [sealed migration](../design-queue-consensus.md#moving-the-live-queue)
before switching the live queue. The r6.77 import below is historical.

## 6. Cutover

### 6.1 One-time import of live state

The [retired importer](https://github.com/1kuna/mycelium/tree/4c51102d6/v7/cutover) never re-implemented r6.77's storage codec (split fields,
compressed job records, normalized-state markers). Instead:

1. **Export with r6.77's own code.** `v7/cutover/export_overlay.go.txt` is a
   test file in package `myce`, overlaid onto a checkout of the deployed
   release to run the export with the retired release's own decoder. It opens a completed SQLite online backup with
   `myce.Open`, walks the decoded state, and writes one JSON-lines dump:

   ```
   {"kind":"header","release":"r6.77","snapshot_at":...,"marker":"normalized-state-v3"}
   {"kind":"policy","revision":N,"yaml":"..."}
   {"kind":"machine","id":..,"inventory":{..},"role":..,"maintenance":{..},"devices_off":{..}}
   {"kind":"extension","digest":..,"extension":{..}}
   {"kind":"parity","approval":{..}}
   {"kind":"receiver","project":..,"name":..,"url":..}
   {"kind":"job","id":..,"spec":{..},"state":..,"submission_key":..,"queued":..,"attempt":N,
    "losses":..,"infrastructure_retries":..,"preemption_count":..,"pause":{..},
    "fan_out_children":[..],"batch_parent":..,"dependency":{..},
    "accepted_checkpoint":{"generation":N,"files":{..},"target":{..},"save_seconds":S},
    "output_refs":{..},"kept":{..},"finished_at":..,"exit_code":..,"cause":{..}}
   {"kind":"observation", ...one per retained attempt with an attributed outcome...}
   {"kind":"file","sha256":..,"size_bytes":..,"uploaded_at":..}
   {"kind":"setting","key":..,"value":..}
   ```

   It exports every non-terminal job, and terminal jobs finished within the
   72-hour file retention, so results stay fetchable and keyed repeats return
   them. Older history stays in the read-only r6.77 backup until cutover finalization.
2. **Import** with `cutover.Import(dump, db string, clock contract.Clock)
   (Report, error)` into a fresh v7 database. Running and stopping jobs
   become `queued` with their accepted checkpoint (the fleet is quiesced
   first, §6.2, so none should remain). Observations seed `learn`, so v7
   starts with r6.77's measured durations and peaks.
3. **Files.** v7's store keeps the same `blobs` layout by SHA-256; the
   importer hard-links (same volume) or copies the referenced r6.77 blobs into
   the v7 state root and verifies each digest. The finalization step retires the r6.77 root after verifying the v7 store.
4. **Report.** Counts by kind and state; every non-terminal job using a
   retired format (`nas` or `local_first` checkpoints, NAS-path `inputs`
   without a digest, NAS result delivery) by ID; every file reference missing
   from the store. A non-empty retired-format list blocks the cutover until
   those jobs finish, are re-submitted in the current format, or the
   maintainer accepts their restart from scratch.

### 6.2 Fleet cutover: all at once, at a quiet time

**Settled: all at once, not MY-42 rolling interop.** The fleet switched in
one planned pause. The rollback period ended on 2026-12-09 and finalization
retired r6.77's state ([#2962](https://github.com/1kuna/mycelium/issues/2962)).
The rest of this section is the cutover design, kept as history.

Why: rolling interop means v7 speaking r6.77's worker protocol
(`host-launch-v3` with about a dozen protocol headers and a 109-field machine
report), adopting r6.77 attempts from r6.77 custody records, and leaving a
database r6.77 can reopen. That is the code v7 exists to delete, kept for one
release, at an estimated 6,000 to 8,000 extra lines. All at once costs one
planned pause of the fleet.

Procedure ([archived runbook](https://github.com/1kuna/mycelium/blob/3d6c3424e3a5e80d8e73accd32b5917a1f1838f9/docs/v7/cutover.md)):

1. **Preconditions.** v7 passed §7 on the candidate. The import dry run on a
   fresh backup reports no retired-format jobs (or the maintainer accepted
   the list). No production attempt is running, and no queued production job
   has a start window or `start_by` inside the next hour. A morning with a
   scheduled production run is avoided by choosing the time, not by a freeze
   (MY-32).
2. **Quiesce r6.77.** `myce host off --stop` on every host with the reason
   "v7 cutover": no new starts; saving jobs save and requeue through the move
   path without a retry charge; non-saving lower-tier work stops and will
   restart. Wait for `myce host status --wait` on every host: no known work
   or cleanup left. Queued and paused jobs, production included, keep their
   IDs, keys, inputs and accepted checkpoints.
3. **Freeze and back up.** Stop the r6.77 queue service and take the final
   SQLite backup. The r6.77 database and store become read-only.
4. **Export, import, verify** with §6.1, checking the report against the dry
   run.
5. **Start v7.** Start the v7 queue on the queue host with the imported
   database (`myce install queue --db IMPORTED.db`; the installer refuses to
   replace an r6.77 queue before an import exists). Replace the binary on each machine through the existing install
   path (same unit names, token file and host IDs); each v7 worker starts
   with a fresh state root and reports in. v7 refuses r6.77 workers with 426,
   so a machine that missed the swap shows at once. Turn the hosts back on.
6. **Prove** with the live canaries (§7.4). Consumer work then resumes by
   itself: the imported queue starts placing.

**Production jobs survive.** Queued and paused production jobs are imported
with their keys, inputs, checkpoints and start windows; the importer records
the quiesce interval as a pause, so the cutover doesn't count against a start
window. A production job running at the chosen time blocks the cutover
(step 1) instead of being stopped.

**Finalization.** The [finalization step](https://github.com/1kuna/mycelium/blob/3d6c3424e3a5e80d8e73accd32b5917a1f1838f9/docs/v7/cutover.md#finalize-the-cutover)
retires the older layout after checking that v7 uses its own state and blob
entries. Environments rebuild on first demand.

## 7. Integration pass

One integration owner runs it after the pieces land on `v7`.

### 7.1 Wire

1. Merge the pieces in dependency order: P0 → P6, P4, P2 → P7 → P1 → P5 →
   P3 → P8 → P9. Each must build and pass its own tests alone.
2. Apply the contract change requests from the handoffs in one commit, then
   fix each piece by deleting the code the change replaced.
3. Write `v7/cmd` (P9). `go vet ./v7/... && go test ./v7/...` green, with the
   clock lint.
4. Count lines; report any piece over its budget by a quarter.

### 7.2 Port the scenario suite

`internal/scenario` already drives the product only through an HTTP handler,
a clock and a tick, with its own JSON wire types. Move it to `v7/scenario`,
keep every consumer journey (submit, run anywhere, wait, results, cancel,
leave, production, save and move, pipeline, restart, placement, waits,
memory, files, idle, rank order, rank paths, rank bypass, admission, custody,
exclusive), and rewrite only `wire.go`'s worker double against the v7 worker
protocol. Each assertion that names a retired mechanism (`host_avoidance`,
hold kinds) is rewritten to the v7 reason code, with the change named in the
test. Add the never-stuck scenarios: a failed route reruns on the only
machine after its retry delay; an evicted environment becomes `preparing`; device
setup runs beside sibling work; every waiting job has a valid reason after
every tick.

The `TestScenarioWorker*` journeys (two dev machines, real commands: every
planned stop cause moving a saving job; owner return with the CPU back within
a second and at most one save interval lost; sleep; a refused launch; a
foreground restart that keeps custody; no process left behind) become
`v7/scenario/worker_test.go` over `myce dev`.

### 7.3 Production replay against r6.77

This section records the cutover replay design. The adapter lives in the [retired importer history](https://github.com/1kuna/mycelium/tree/4c51102d6/v7/cutover).

The [r6.77 release replay](https://github.com/1kuna/mycelium/blob/3d6c3424e3a5e80d8e73accd32b5917a1f1838f9/docs/development.md#queue-scenarios-and-release-replay) opened a private SQLite backup in the
deployed and candidate builds by overlaying a test into each. For v7 the
deployed leg stays and the candidate leg changes:

- **Deployed leg** (r6.77): unchanged.
- **Candidate leg** (v7): export the same backup with the §6.1 overlay,
  import it into a temporary v7 database, open `core` with a fake clock, and
  drive it through the same HTTP surface, with the captured worker readings
  (`GET /api/status?view=snapshot&sections=machines`) turned into v7
  check-ins by a small adapter in `v7/cutover/replay_test.go`.
- **Timed leg** (the design's "How improvement is measured"): from two
  private backups a day apart, replay the day on a fake clock. Submissions
  arrive at their recorded times; an attempt lasts its recorded duration where
  it really ran and its estimate elsewhere; both builds face the same
  durations.
- **Pass** (MY-71): defect idle-while-waiting slot-hours about zero and no
  higher than r6.77; queue completion time no worse; rank order, measured
  memory (no pool overcommitted under R1) and production protection hold;
  load time and check-in latency no worse than r6.77 at production scale. A
  changed offer is reported, not failed.

### 7.4 Live canary per machine kind

After the replay passes and before the fleet cutover, run the v7 binary in
`myce dev` mode on one machine of each kind (no fleet involvement, MY-37).
Repeat the same jobs on the live fleet right after step 5 of §6.2:

| Kind | Canary |
|---|---|
| macOS Metal | the resumable PyTorch `run-anywhere` example on `metal`; owner return freezes within a second and a saving job moves; `phys_footprint` readings; a sleep notice resumes the job elsewhere |
| Linux CUDA | single-card admission and sharing; `CUDA_VISIBLE_DEVICES` ordinals in the job's view; NVML device memory readings; cgroup memory cap; a unified-memory host reads one pool |
| Linux XPU | a job on one card while setup runs on the other (#2832); a cooperative XPU stop is not killed; DRM fdinfo readings |
| Queue host | the v7 queue serving the fleet: submit, wait, cancel, checkpoint resume and verified result fetch; restart the queue mid-run and confirm workers reconnect without requeueing; `myce host status --wait` |

Each canary records pass or fail on the cutover issue, with what it couldn't
show.

## 8. Cutover decisions (settled)

The cutover is done; these are its record, not open questions.

1. **All-at-once fleet cutover instead of MY-42 rolling interop** (§6.2).
2. **Retired-format jobs at cutover.** MY-73 retires legacy checkpoint
   formats, NAS-path input maps and NAS result delivery "after migration".
   A non-production job still using them restarted in the current format; a
   production one blocked the cutover until it finished
   ([archived runbook](https://github.com/1kuna/mycelium/blob/3d6c3424e3a5e80d8e73accd32b5917a1f1838f9/docs/v7/cutover.md)).
3. **r6.77 caches are not reused.** Environments rebuild on first demand
   after cutover, and finalization retired the old caches.

## 9. Not verified by this blueprint

- The line budgets are estimates from responsibilities and the r6.77
  subsystem targets. Nothing here is prototyped; the planner and the runtime
  are the least certain.
- r6.77's adapter lowering and content-derived key rules weren't read line
  by line; P7's golden tests are what prove key stability.
- Which retired-format jobs exist in the live queue is unknown until the
  import dry run.
- The menu-bar app (`apps/macos-menubar`, Swift, outside the line count) was
  checked only for its use of `myce status --json` and `myce leave --now`.
- The Python client was read for routes and fields, not exhaustively. Any
  further job-reply field it reads gets added to `contract.Job` at
  integration.
- The timed replay leg is specified in the design (slice B) and may not exist
  in the gate script yet.
- The `contract.Job` field list comes from the Python client, the scenario
  wire types, the skill and the documented examples. A consumer reading an
  r6.77 diagnostic field outside that list would break; none was found.
