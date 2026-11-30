# Jobs and caller lifecycle

Run `myce run -- CMD` for a single installed command. For reusable project
work start with [an adapter](adapter.md). This reference covers
[batch fields](#batch-yaml), [keyed intent and cancellation](#keyed-submission-and-cancellation),
[waiting](#cli-flags-and-defaults), [fan-out](#declared-independent-pieces) and
[dependencies](#start-a-consumer-when-one-piece-is-accepted). CPU and GPU jobs use
the same queue. The caller owns business cancellation and publication fences;
queue success is attempt-specific, with exact cleanup and accepted output checks.

## One-line commands

```sh
myce run -- echo hello
myce run --gpu cuda --mem 8G --host-mem 4G --project demo -- python task.py
myce run --cpu 2 --mem 8G --detach -- python task.py
```

`run` uses the ordinary submission API and waits with transient status-read
retry. It sends command arguments literally; use `sh -c` explicitly for shell
syntax. Defaults are CPU-only, one logical core, project `default`, class
`experiment`, and non-resumable execution. Without `--mem`, the job's memory is
`auto`: the queue learns it from measured runs (see
[measured job envelopes](#measured-job-envelopes)). With `--gpu
cuda|xpu|metal`, `--mem` means accelerator RAM and `--host-mem` is additional
host RAM (default 1 GiB when `--mem` or `--host-mem` is given; otherwise
learned). `G`/`GiB` and `M`/`MiB` use binary units; a bare
number is GiB. `--name`, `--class`, legacy `--priority` and RFC3339 `--deadline`
cover common scheduling declarations. Deadline priority requires a deadline.

Status changes go to stderr; command logs go to stdout. A successful command
exits zero; a recorded positive command exit code is propagated, and other
failures or cancelled jobs exit 1. Killing a waiter never cancels its job.
Ctrl-C, SIGTERM or parent exit detaches with code 126 and prints the job ID and
submission key. Re-attach by rerunning the same command with the same `--key`;
inline commands create a fresh key by default, so supply `--key NAME` when you
want to recover by rerunning. Stop work only explicitly with `myce cancel --wait
JOB_ID` (or `--project PROJECT --key KEY`). `--detach` prints only the job ID
and leaves the job running.

An installed worker's private joining authority supplies the queue credential
and TLS certificate pin automatically, with the installed queue config as a
fallback. `--config` selects another installation; `--joining-file` or
`MYCE_JOINING_FILE` selects private joining authority explicitly. `--queue`
changes its endpoint without removing the pin. Explicit `MYCE_TOKEN` (or
`--token`) and `MYCE_QUEUE` select the existing direct client, useful for dev.
Use YAML below for shared-storage workdirs, environments, file mappings,
checkpoints and other advanced options.

For repeatable project commands with frozen source, recoverable JSON receipts and
a detached completion notifier, use `myce run --profile NAME`; see
[agent offload](adapter.md). Profile and entry submissions started together from
one checkout prepare one at a time: a later one prints the current holder of the
checkout's submission lock and waits. The wait ends at the caller's context
deadline, the job's `--deadline`, or 30 minutes, whichever is first; only then
does it exit `75` with `submission_busy` naming the holder.

## Pause queued work

```sh
myce pause JOB --reason "review new inputs"
myce pause JOB --reason "wait for review" --until 2026-12-01T15:00:00Z
myce resume JOB
```

Pause moves a queued job to `paused`, outside scheduling, preparation demand,
qualification demand and fairness. Its ID, submission key, frozen inputs,
submission time and fairness age/position remain intact. Assigned/running
attempts return HTTP 409 `job_pause_conflict` unless explicitly yielded below.
Cancellation also works while paused. Production `start_by` and `give_up_at`
continue to advance and may fail a paused job. Clock maintenance resumes at
`until` (RFC3339 absolute time); omission requires an explicit resume.

`POST /api/jobs/JOB/pause` accepts `{"reason":"review inputs","until":"2026-12-01T15:00:00Z"}`
with optional `until`. Status and job GET expose `state: paused`, `pause.reason`,
optional `pause.until`, and `pause_revision`. To resume, post
`{"if_revision":1}` to `/api/jobs/JOB/resume` using the current revision.
Stale revisions return 409 `job_pause_revision_conflict`. The CLI reads that
revision before resuming. Both commands accept the installed-client flags above.

For a running resumable job, use `myce pause JOB --yield --project NAME --reason
TEXT`. This uses the existing planned maintenance TERM/stop grace and requeue
semantics. Saved generations and the job ID stay intact; no infrastructure loss
is charged and no host policy changes. The job remains `stopping`, with
`yield_pause` recording the pending hold, until its exact attempt confirms
release. Missing heartbeats and elapsed grace never mark it paused early.
Then `myce resume JOB` restores normal placement. Non-resumable work requires
`--confirm-restart`, acknowledging that progress is lost.

The HTTP pause form adds `"yield":true`, `"project":"example"`, and
`"if_attempt":N` from the current job; non-resumable work also needs
`"confirm_restart":true`. Missing project/attempt returns `job_pause_invalid`,
a different project returns `job_project_mismatch`, and an obsolete attempt is
stale. Project attribution is checked against the job; shared credentials remain
the authentication boundary, as for other owner operations. Python provides
`client.pause(job_id, project="example", reason="capacity", yield_=True)` and
`client.resume(job_id)`. Optional `until` remains an absolute auto-resume time.

Pausing a fan-out parent pauses its queued children, including later retries;
assigned children finish. Parent-owned children resume with their parent, while
independently paused children retain their own pause. A parent can settle if all
already assigned children finish while it is paused. Shared preparation and
qualification are recomputed from the remaining queued jobs. Unstarted
preparation offers are revoked and reissued on the next check-in. Started
preparation retains its existing interruption/cleanup rules; assigned
qualification checks drain. An unstarted
automatic qualification with only paused demand waits in `waiting` and resumes
the same invocation when runnable demand returns. Real failures retain their
existing negative cache.

Pause metadata is additive JSON in the existing SQLite job record; no table
rewrite is needed. Reopen preserves pauses and revisions. Use forward fixes:
older binaries do not understand these non-runnable states.

### Fenced job control

Check the serving queue's `GET /api/status` for `queue_capabilities` containing
`fenced_job_control` before using these routes. Use exact job IDs and keep the
same request body across retries. A predecessor returns a route error.

- `POST /api/jobs/JOB/control/pause` takes `project`, `reason`, `if_attempt`
  and `control_generation`. The current attempt must match. A new generation
  can hold queued work or replace a direct hold and always advances the revision.
  Supply the optional `if_revision` from the same read as `if_attempt` to
  require that the hold revision still matches. Use zero when `pause_revision`
  is absent. Require `fenced_job_control_if_revision` in `queue_capabilities`
  before relying on this comparison. Omitting `if_revision` preserves the
  generation-and-attempt contract.
- `POST /api/jobs/JOB/control/resume` takes `control_generation` and
  `if_revision`. Use the current `pause_revision`, treating omission as zero.
  A matching or newer generation can release a direct hold. On a queued job it
  records the resume fence while keeping the job runnable and preserving its
  start window. A parent-owned hold can only be released through its parent.
- `POST /api/jobs/control/cancel-by-key` takes `project` and `submission_key`. It uses
  the durable keyed exclusion and exact-attempt stop/release protocol described
  under [Abort and wait for release](#abort-and-wait-for-release).

Use positive, increasing generations per job. A pause and its matching resume
may share a generation. Resume seals its generation against delayed pauses.
Exact retries return the current job while their fence remains current. If the
pause committed first, a resume using the pre-pause revision conflicts. Read the
hold's revision before resuming it. Superseded generations return HTTP 409
`job_control_generation_conflict`, mismatched revisions return HTTP 409
`job_pause_revision_conflict`, and cancellation returns HTTP 409
`job_control_cancelled` on further fenced pause or resume requests.
After a lost reply, read `GET /api/jobs/JOB` for `control.generation`,
`control.action`, `control.revision`, current `pause_revision`, and job state.
These fields persist with the job across queue restarts. A legacy or parent-owned
transition can advance `pause_revision` beyond the stored control receipt.

The same job GET returns `execution_release` for retained jobs. It covers the
job's execution copies and host-held stage obligations. For fan-out parents
it also covers their materialized cancellation scope. `pending` means custody
remains. `confirmed` means custody cleared after an attempt. `not_applicable`
means there is no pending custody or recorded attempt. A caller can use the
latter two values to check for release without cancelling. Treat a missing field
as unknown. An expired job still returns HTTP 410 `job_expired`.

## Batch YAML

`myce submit job.yaml` accepts exactly one YAML document, at most 1 MiB, and
rejects unknown fields. Its output is the job ID. No field is a hidden shell
command: `run.command` is an argument array. Use `[sh, -c, '...']` explicitly
when shell expansion is needed.

Production `POST /api/jobs` returns after the durable submission commit without
rebuilding optional diagnostics over retained history. Queued production receipts
mark `deadline_guidance.details_deferred: true`; fetch the accepted job for full
current blockers. Submission writers and other control writers alternate when
both are waiting, FIFO within each class, so a heartbeat backlog cannot consume
every writer turn. The contention regression checks a 20-second submit budget;
this is not a queue-start promise or a bound on input/storage I/O. A failed input
verification, unavailable storage/memory measurement or shutdown still reports
its typed cause. Keep the original key/spec when recovering an uncertain reply.

Check a YAML or JSON job before submission with `myce spec check job.yaml`.
This uses submit's strict decoder and `Spec.Validate()` offline, without fleet
authority, network requests, uploads or fleet changes. Exit status is 0 for a
valid spec, 1 for an invalid or unreadable spec, and 2 for incorrect usage.
Errors identify the file and rejected field or rule. This checks static validity
only: live eligibility, admission and qualification, registered extensions,
input availability and current fleet policy still require live checks.

Add `--resolve` for that live check, read-only, before submitting:

```sh
myce spec check --resolve --files-from ./inputs job.yaml
myce spec check --resolve .mycelium/profiles/NAME.yaml
myce spec check --resolve --entry NAME .mycelium/adapter.yaml
```

The CLI stats local inputs and verifies explicitly declared local shared-input
hashes (it never uploads them) and sends the job
to `POST /api/resolve`. The queue reads the environment exactly as submit does
and evaluates every known target with submission's permanent-capacity fit
checks, so a target's reason is the refusal `require_target` would give. Each
target is `eligible` (with environment prepared or prepare-needed), blocked
with its first failed condition, or unknown when its inventory is stale. Each
finding names the field, the side that cannot see or run it (`submitter`,
`queue` or `worker`) and a fix. Findings cover missing inputs, inline
environment paths the queue cannot read, absolute data paths in the command,
system-Python commands, a host pin that more targets could serve once the data
is staged, and source archives dominated by large members (16 MiB or more),
which defeat store deduplication because every source change repacks them.
`--json` prints the report. Exit status is 0 when some target is eligible, and
1 when the spec is invalid or no target is. Resolve creates no job, upload,
build or reservation, and grants nothing: submit revalidates every fence.

Each command target also reports the immutable environment
key, backend and `ready`, `prepare-needed` or `blocked` state. A cold uv/Pixi
builder can prepare a locked Python 3.12 environment even when system Python is
older; use `python3` from the managed PATH, rather than an absolute system
interpreter. Pixi locks can include media tools such as ffmpeg. Resolve never
runs the builder. File-store inputs report `ready` only after read-only hash/size verification;
missing or corrupt bytes and submitter placeholders are `needs-staging`.
The bounded local observation can return `unknown` if verification is busy or
incomplete; repeat the check or let submission perform its full validation.
The check shares submission's single I/O slot, runs outside the queue lock, and
never performs a publication fsync. Submit verifies hashes and sizes again.

For optional NAS existence evidence, add `--inspect-nas` and repeat after worker
heartbeats. This authenticated request checks only declared `shared_inputs.nas`
paths under each worker's checkpoint root, using metadata, with no payload
execution or byte reads. Per-target `nas_inputs` reports `pending`, `unverified`,
`present` or `missing`, with queue receipt timestamps adjusted for worker sample
age. Results expire after one minute. A missing source blocks that resolve row
unless the worker already reports verified cached bytes. Absent, stale or
older-worker evidence stays unverified. A present path still has unverified
bytes; staging and submission retain every fence. The cache is transient and
bounded to 256 entries per API listener, eight requests per heartbeat and one
outstanding metadata operation per worker. Saturation stays unverified. No jobs
or reservations are created. This signal requires the inspection-capable worker
upgrade; an upgraded CLI/queue alone cannot establish visibility.

Native variant adapter entries now return the existing portability metadata
alongside resolve, including lock-input gaps, preparation and qualification.
Only directory-source lock metadata is inspected locally. Git/snapshot lock
coverage stays explicitly unknown, so excluded or commit-only files cannot be
replaced by working-tree files. Local authored metadata has no frozen registration; eligibility stays unknown
until registration and qualification. Resolve never registers a recipe or runs
a qualification payload. Use `myce portability --extension NAME@VERSION` for
already registered evidence.

The fields an agent states up front:

| Field | Required / default | Meaning |
|---|---|---|
| `name` | Required, nonempty | Human-readable job name; not a deduplication key |
| `submission_key` | Optional | Project-scoped 1–128 ASCII `[A-Za-z0-9._:-]`; identical spec replays the same job; see [identity/cancellation](design-proposal.md#submission-identity-and-cancellation) |
| `project` | Required, nonempty | Project label |
| `priority` | Required | `production`, `deadline`, or `experiment`, in that order |
| `deadline` | Required for `deadline`; optional otherwise | RFC3339 time; ordering hint, not an execution timeout |
| `run.command` | Required, nonempty argv | Executable and arguments; resolved from its environment, then worker PATH |
| `run.workdir` | Absent: managed `{work}` | Native cwd must resolve within the private attempt directory; stage source/data as inputs or a profile |
| `run.env` | Empty map | String overrides over the worker's safe environment allowlist; attempt/device/temp controls remain worker-owned |
| `needs.cpu_cores` | Default one | Runtime thread count for the attempt and its sidecars. The queue uses comparable measured demand for CPU admission when available. Omit GPU selectors for CPU-only work. |
| `needs.memory_gb` | Omit for automatic sizing | Starting estimate in GiB for CPU RAM or GPU memory |
| `needs.host_memory_gb` | Omit for automatic sizing | Starting estimate in GiB for additional GPU host RAM |
| `needs.min_host_memory_gb` | No hard minimum | Required host RAM in GiB, even when comparable runs use less |
| `needs.min_device_memory_gb` | No hard minimum | Required accelerator memory in GiB, included in the RAM pool on unified targets |
| `needs.min_cpu_cores` | No hard minimum | Required logical CPU cores even when comparable CPU use is lower |
| `needs.memory` | Omitted uses the same estimator | `auto` uses available evidence, with authored figures as starting hints |
| `needs.platform` | GPU work: required; CPU input: omitted or `cpu` | `[cuda]` shorthand, `{required: [cuda, xpu]}`, `{preferred: [metal]}`, or `any` / `{any: true}`; exactly one mode |
| `needs.model` | Absent | Batch affinity hint; does not load a model |
| `needs.network` | Omitted / `false` | Native payload outbound opt-in. `true` requires a host advertising protected egress or submission is refused; reserved sidecar loopback and preparation need no opt-in. [Platform limits](native-isolation.md) apply, including fallback's partial network isolation. |
| `environment` | Absent | Catalog name, `{name: torch-cuda}`, or `{lock_file: /shared/project/requirements.txt, python: "3.12", platforms: [cuda]}`; never both name and lock file |
| `targets` | Empty: any OS/arch | Exact `{os, arch, platform}` alternatives, enforced at dispatch and launch |

Platforms are `cuda`, `xpu`, `metal`, `cpu`, and `fake` (laptop tests). A preference
permits other platforms, so the command itself must support them. GPU work
(any platform other than `cpu`, including `any` and a preference) never runs on a
CPU target unless it sets `advanced.allow_cpu_fallback` (MY-54). An environment
restricts eligibility to its supported platforms. Workers build
immutable recipes on demand and report ready content hashes. See
[environments](environments.md) for catalog and project-lock contracts.

### Advanced settings

Everything else sits under one `advanced:` mapping (MY-54). Each setting has a
good default; set one only when the work needs it:

```yaml
name: train
project: example
priority: experiment
run: {command: [python, train.py]}
needs: {platform: cuda, memory_gb: 12}
advanced:
  resumable: true
  wall_time: 6h
```

| Field | Default | Meaning |
|---|---|---|
| `allow_cpu_fallback` | `false`: GPU work waits for a GPU | `true` lets GPU work run on a CPU target when no GPU target fits it at placement time. The attempt then reserves host RAM (its `memory_gb` becomes host memory), gets `MYCE_DEVICE=cpu` and `MYCE_GPU_COUNT=0`, and a requeue tries a GPU again. Plain commands only: extension work runs on CPU through a declared `cpu` variant; refused with `needs.model` or a `needs.gpu.devices` pin |
| `exclusive_device` | `false`: measured single-card work may share a card | `true` keeps each attempt's whole accelerator card on any platform: no other attempt joins its card, and it never joins a card another attempt holds or is still releasing. Use it while you qualify output on an exclusive card and have not yet measured co-residency parity. It overrides `fan_out.share_xpu`. Model-server, multi-card and unmeasured work already keeps its card |
| `worker_data` | Omitted: ordinary retention | `ephemeral` removes attempt-private worker payload and delivered logs synchronously after durable result acceptance and before release; supports offline non-resumable commands, extensions, environments, sidecars, `after` and fan-out on v2-capable Linux namespace workers. Shared software caches stay read-only. Unsupported combinations return `job_worker_data_unsupported`. Check `worker_data_cleanup` and its attempt-history receipt; unlink is not SSD secure erasure. Queue/NAS retention stays unchanged ([contract](files.md#ephemeral-worker-data)) |
| `checkpoint` | Existing configured checkpoint mode | Use `local_files` for the [worker-local file checkpoint helper](files.md#local-file-checkpoint-generations) in resumable plain commands. Existing `local_first` entries use the [JSON generation protocol](files.md#local-first-checkpoints-1600). |
| `memory_limit_gb` | Absent: estimate-based admission with physical containment | Explicit host RAM limit. Set it when the job must respect an authored bound. |
| `resumable` | `false` | Set true only for a command implementing the checkpoint/stop contract |
| `start_by` | Production: submission + effective start window (readiness for dependents); absent for other priorities | Absolute RFC3339 first-start deadline, production batch only; takes precedence over `start_window`; a started infrastructure interruption renews its original-length window, while waits and unstarted retries cannot extend it |
| `start_window` | Production: `150s`; absent for other priorities | Relative Go duration string, `0 < duration <= 1h`, production batch only; inherited by physical fan-out children |
| `give_up_at` | Absent: wait indefinitely | RFC3339 expiry while queued; not a running-job timeout |
| `expected_minutes` | `0` | Rough planning hint, never enforced |
| `require_target` | `false` | Refuse a new submission without an online qualified target of sufficient total admitted capacity; busy qualified targets may queue |
| `allowed_machines` | Empty: any eligible worker | Machine-name allow-list |
| `excluded_machines` | Empty: no exclusions | Machine-name exclusions, intersected with job and project allow-lists; never widens eligibility |
| `logs` | Omitted / `keep` | `none` discards command stdout/stderr; no queue log rows or worker attempt `.log` file |
| `resume_compatibility` | Absent: resume stays on the target that wrote the newest checkpoint | Targets whose checkpoints are tested to resume on each other |
| `preemptible` | `false` | A disposable non-resumable experiment that may be stopped and restarted from scratch to free a scarce host |
| `isolation`, `reason` | Plain commands: unsandboxed | `sandboxed` or `ci` opt in; `unsandboxed` stated explicitly needs a nonempty `reason` ([native isolation](native-isolation.md)) |
| `wall_time` | Absent: unlimited | Per-attempt Go duration from accepted Started ([wall time](#per-attempt-wall-time)) |
| `disk` | Absent: manifest sizes and learned peaks | Byte hints for the first runs of large work |
| `size_hint` | Absent | Memory hint for kind/program work before measurements exist |
| `portable` | `false` | Asserts the whole payload runs on every target its locks cover ([portable entries](adapter.md)) |
| `requirement_reasons` | Absent | Why a hard host or device requirement exists; frozen, redacted in status |
| `output_delivery` | Absent: ordinary verified outputs | Asynchronous NAS output delivery |
| `quality_tolerance` | Absent | Per-metric output-parity tolerances |
| `keep_on_failure`, `diagnostics` | Absent | Failure evidence published from a failed attempt |

Mycelium does no model conversion, so there is no lossy conversion to opt into;
if conversion is ever added it stays off by default as an advanced opt-in.
`fan_out` tuning (`max_concurrency`, `share_xpu`) stays inside `fan_out`.

**Compatibility.** For one release these fields are still accepted at the top
level, where older specs put them; `myce submit`, `myce spec check` and adapter
and profile reads print a deprecation note naming them. A field set both at the
top level and under `advanced` with different values is refused. Stored and
replied specs keep the flat fields this release so older workers and clients
read them unchanged. Status and job GET add a read-only `advanced` object
holding only the settings that differ from their defaults; it is absent when
none do. `allow_cpu_fallback` and `exclusive_device` are new and exist only
under `advanced` (their HTTP wire forms are `spec.allow_cpu_fallback` and
`spec.exclusive_device`). A queue older than `exclusive_device` refuses a spec
that sets it with `request_invalid` (unknown field) rather than dropping it, so
the job is never accepted without the guarantee. Those queues do not share
cards between attempts, so omit the field only when submitting to one.

Attempts get `MYCE_JOB_ID`, `MYCE_ATTEMPT`, and `MYCE_CHECKPOINT_DIR`. The last
is writable for every job. Non-resumable jobs without declared checkpoint bytes use an attempt-local folder and
do not wait for NAS checkpoint storage, regardless of priority. Writes there
are not restored or published as portable progress. Declare `resumable: true`
(or `advanced.resumable: true` in an entry) when the job depends on saved progress.
For new resumable plain commands use `advanced.checkpoint: local_files` with
the [checkpoint helper](files.md#local-file-checkpoint-generations).
Existing direct NAS checkpoint jobs keep the
saved-progress-storage hold while the queue or worker checkpoint root is unavailable.
Declaring `disk.checkpoint_bytes` greater than zero also retains checkpoint
storage preparation and that hold, even without resumability; it does not enable
resumable preemption or portable file-store publication. Ephemeral worker data
always uses attempt-local checkpoints, including any declared checkpoint bytes.
The worker also sets `MYCE_PROCESS_ID` for process ownership. It removes
`MYCE_TOKEN`, even if supplied in `run.env`. These are plain processes with the
worker user's permissions, not a sandbox.

A job does not inherit the worker's whole environment. It starts from `PATH`,
`HOME`, `USER`, `LOGNAME`, `LANG`, `LC_*`, `TZ`, `TMPDIR` and the GPU runtime
controls the installer saves for the service (`LD_LIBRARY_PATH`, `CUDA_*`,
`ZE_*`, `ONEAPI_*`, `SYCL_*`), and the proxy and CA settings `HTTPS_PROXY`,
`HTTP_PROXY`, `NO_PROXY`, `ALL_PROXY` (and their lowercase forms),
`SSL_CERT_FILE`, `SSL_CERT_DIR`, `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE` and
`NODE_EXTRA_CA_CERTS`. Any proxy or CA setting whose value contains `@` is dropped
and the worker logs the variable name once, without its value. Mycelium then
adds `run.env`, environment activation, device and placement selectors and the
`MYCE_*` attempt variables. Session variables such as `SSH_AUTH_SOCK`,
`DISPLAY`, `DBUS_*` and `XDG_RUNTIME_DIR`, and the worker's own `MYCE_QUEUE` and
`MYCE_JOINING_FILE`, are dropped; pass anything else a job needs, including an
authenticated proxy, through `run.env`. The same base applies to native
helpers, extension setup/check/run, environment builds and model servers.

Environment builds also keep these operator uv settings: `UV_LINK_MODE`,
`UV_CONCURRENT_BUILDS`, `UV_CONCURRENT_DOWNLOADS`, `UV_CONCURRENT_INSTALLS`,
`UV_CONCURRENT_CACHE_READS`, `UV_COMPILE_BYTECODE`, `UV_NATIVE_TLS`,
`UV_SYSTEM_CERTS`, `UV_INDEX_STRATEGY`, `UV_INDEX`, `UV_DEFAULT_INDEX`,
`UV_INDEX_URL`, `UV_EXTRA_INDEX_URL`, `UV_FIND_LINKS`,
`UV_PYTHON_INSTALL_MIRROR` and `UV_TORCH_BACKEND`. An index, find-links or
mirror setting whose value contains any `@` is dropped. uv credentials
(`UV_INDEX_*_USERNAME`, `UV_INDEX_*_PASSWORD`, `UV_PUBLISH_*`,
`UV_KEYRING_PROVIDER`, `UV_GITHUB_TOKEN`) are never forwarded, because recipe
build code is arbitrary.

## CPU example

```yaml
name: cpu-shard
project: example
class: experiment
run:
  command: [python3, compute.py]
needs:
  cpu_cores: 2
  memory_gb: 4
```

For CPU-only work `memory_gb` is host RAM. The stored job lowers this to zero
GPU memory and `host_memory_gb: 4`, with explicit CPU platform. GPU work keeps
its existing memory meanings and can add `cpu_cores`. Several worker views on
one physical host share a single CPU/RAM ledger. R1 runs one attempt per worker.
See [CPU capacity and allowances](reference/host-capacity.md#cpu-capacity-and-allowances-r1).

## Scheduling and results

Jobs that fit memory, platform, environment and allow-list are ordered by
priority, combined environment/model readiness, earliest deadline, then waiting age.
Within a priority tier, both ready beat either ready, which beats cold setup.
At equal combined readiness a loaded model beats a cached one. Competing
experiment projects first share by weighted recent usage. Placement
includes estimated environment build and model-copy time.
Production and deadline jobs may displace lower-priority work when no idle
worker fits. Deadline jobs displace only resumable work. A planned move asks
the attempt to save and exit. Local-file jobs use their measured save time for
the grace, and their worker publishes the final save after exit. Older resumable
jobs without save timing get a worker control window to respond. Non-resumable
CPU work can requeue immediately to start over. Priority preemption spends
no infrastructure-loss retries.

States are `queued`, `running`, `stopping`, `succeeded`, `failed`, and `cancelled`. Status
includes a reason for waiting or failure. A command's own nonzero exit fails
immediately. Production infrastructure interruptions requeue at most twice,
then fail with `infrastructure_retries_exhausted`;
`queue --production-infrastructure-retries` configures the nonnegative limit (values above two are clamped to two).
The durable optional `infrastructure_retries` job/status field counts requeues used
(omitted at zero). Worker/queue recovery, worker interruption/release, leave and
reboot share that budget; release acknowledgements do not refund it. Production OOMs
and job-caused command/container failures fail without retry. Experiments and
deadline work keep the three-loss limit; their planned pauses do not consume it. Resumable work restarts from the latest
complete checkpoint. An attempt is an execution identity, not a retry budget.
Logs and results are accepted only for the current execution identity.

### Per-attempt wall time

Optional `advanced: {wall_time: 30m}` (a positive
Go duration string) stops an attempt once its execution allowance is exhausted.
Omit it for unlimited execution; there is no fleet-wide default because no
measured duration fits all workloads. Choose a limit from measured runs or a
real consumer deadline. It is separate from `expected_minutes` (an estimate),
`deadline` (priority) and client wait timeouts.

Accounting starts at accepted Started, excluding queue wait and preparation.
The queue persists that boundary. Before opening the main execution gate, the
worker durably records the remaining allowance in its own clock domain;
request/response transit can shorten it, never extend it. Reconnect and restart
do not renew that receipt. During a queue outage the existing attempt supervisor
still stops the owned main, sidecars and descendants, using ordinary TERM/grace/
KILL cleanup. This is a supervisor wall-time guard, not kernel time containment:
control/observation I/O and cleanup can extend time until confirmed release.

Expiry records `execution_cause: {operation: execution, class: wall_time_limit}`
and the exact copy's `stop_cause: wall_time_limit`. It follows ordinary
job-caused failure policy: no automatic retry, no infrastructure loss or retry
charge, including for resumable jobs. Cancellation and independently observed
failures retain precedence. A completion arriving after queue expiry cannot
publish success; its exact release evidence can still discharge custody.
Partial files/checkpoints and opt-in failure diagnostics use existing retention
and collection; terminal state or elapsed grace never proves cleanup.

Job GET/status expose `wall_time.limit`, `expires_at` and `remaining_seconds`
(the latter two appear after Started). The CLI labels the wall allowance
separately from estimated completion time. Profiles and adapter entries accept
the same `wall_time` field, frozen into submitted intent.

Use top-level `logs: none` for private batch output, matching the model/server
catalog field. Both streams go directly to the OS null device, so large output
cannot fill an undrained pipe or reach the worker's journal. The queue also
discards log chunks for that job after checking execution identity. Success,
failure (including the command exit-status diagnostic), cancellation and lifecycle
timestamps remain available through the existing result/status paths.
Omitted or `logs: keep` retains existing capture and retention behavior. This
does not remove older logs or control files/telemetry written by the payload or
environment-build logs held under their own environment records. These logs are
not copied into a `logs: none` job or returned by its logs endpoint. `myce status`
shows the log policy; `myce logs` reports when logs are disabled. Keep submitted
metadata non-sensitive.

Workers advertise `capabilities: [logs_none]`. The queue leaves `logs: none`
jobs and server loads waiting, with a capability reason, until a compatible
worker checks in. Omitted/`keep` entries use normal log capture; all workers still need the current wire protocol.

Roll workers and queue together. An old queue silently treats `logs: none`
jobs as `keep`, and an old worker refuses saved state containing the field.
Upgrading the queue first drains live `logs: none` servers on older workers;
they cannot load or serve calls again until their host's worker is upgraded.
Upgrade queue and workers together; first stop and drain incompatible work.
Do not downgrade while `logs: none` jobs or server entries are live; first stop
and drain them with the compatible versions.

From the adaptive-loss release (#661), automatic loss follows the current
session's measured check-in allowance in available control-service time, with
no class-specific default seconds. Queue service delay never charges a loss or
retry. Wall-time silence separately marks capacity suspect and withholds new
work without interrupting existing attempts. Saved explicit timeout settings
remain minimums. These allowances are not job execution limits; see
[adaptive worker loss](status.md#queue-restart-grace).
A strict-majority worker outage retains assignments, and queue restart allows a three-minute
recovery grace. Partitioned copies can overlap until connectivity returns:
checkpoint isolation and reconciliation do not guarantee exactly-once side effects.

## CLI flags and defaults

Queue API clients accept `--queue` (`MYCE_QUEUE`, otherwise
`http://127.0.0.1:7331`) and `--token` (`MYCE_TOKEN`, otherwise required).
Prefer the environment over a token argument visible in process listings.
Dev alone defaults to `dev-token`. Use `myce <command> --help` for the live parser.
Flags belong before the positional argument except that `logs ID --follow`,
`submit FILE`, `cancel ID`, and `wait ID [ID...] --timeout DURATION` also work.

| Command / flag | Default | Purpose |
|---|---|---|
| `queue --listen` | `127.0.0.1:7331` | HTTP bind address |
| `queue --upload-spool-bytes` | `17179869184` | Positive total held model-upload bytes (16 GiB); full budget returns HTTP 507 |
| `queue --upload-spool-dir` | OS temporary directory | Local model-upload spool location; files removed after completion/abort |
| `queue --db` | `myce.db` | Durable local SQLite file; one queue owner |
| `queue --shared-authority` | empty | PostgreSQL DSN without a password; runs the queue as a [shared-queue member](design-queue-beyond-one-host.md#install-the-members) |
| `queue --shared-authority-password-file` | empty | Private file (mode 600) holding the authority password |
| `queue --file-store` | `DB.files` | Authoritative file store; every shared-queue member uses the same one (`myce install queue --file-store` saves it) |
| `queue --checkpoints` | `./checkpoints` | Shared root; create on mounted NAS first |
| `queue --restart-grace` | `3m` | Worker reconciliation after queue restart; also how long an announced worker restart holds its attempts |
| `queue --production-infrastructure-retries` | `2` | Maximum production infrastructure requeues (clamped to 2; zero disables) |
| `queue --production-loss-timeout` | `0` | Minimum production loss allowance; zero learns it from check-in timing |
| `queue --deadline-loss-timeout` | `0` | Minimum deadline loss allowance; zero learns it from check-in timing |
| `queue --experiment-loss-timeout` | `0` | Minimum experiment loss allowance; zero learns it from check-in timing |
| `join --name` | Hostname | Unique stable worker name |
| `join --host-id` | OS hostname | Physical host identity; every per-card worker on the same machine must use the same stable value |
| `host placement HOST --last-resort=true\|false` | `false` | Queue-owned placement policy; ordinary admissible hosts first, unchanged MY-18 order within each group, immediate fallback without waiting or reservation; may change while enabled. For model calls, a ready or loading engine on a last-resort host beats a cold ordinary host (readiness before value). |
| `join --device` | Sole detected CUDA card / platform default | One physical card per worker; CUDA resolves to a stable UUID for inventory/execution; select explicitly on multi-GPU hosts |
| `join --gpu` | Auto-detected | Override with `cuda`, `xpu`, `metal`, or `fake`; same detection as `install worker` |
| `join --heartbeat` | `1s` | Worker check-in interval |
| `join --checkpoint-root` | `MYCE_CHECKPOINT_ROOT`, otherwise queue-provided root | Local mount of the same shared NAS root; may differ from queue path |
| `join --state-dir` | Per-queue/per-machine user cache directory | Durable local spool; explicitly set for services |
| `join --environments` | Empty | Legacy preinstalled labels without a catalog |
| `queue/dev --environment-config` | Empty | NAS environment catalog; recipes resolved at submission |
| `join --environment-root` | Empty | Worker-local catalog directory for relative NAS binaries |
| `join --environment-cache` | `STATE_DIR/environment-cache` | Local software cache |
| `join --environment-cache-bytes` | `21474836480` | 20 GiB active published cache limit; in-use entries protected |
| `join --models` | Empty | Comma-separated externally loaded batch affinity hints |
| `queue/join --model-config` | Empty catalog | Same model YAML on queue and workers |
| `queue/join --model-idle` | Catalog value (`10m`) | Override idle unload time |
| `queue/join --model-wait` | Catalog value (`5m`) | Override load/placement wait; not inference duration |
| `join --model-listen` | `127.0.0.1:0` | Authenticated worker proxy bind; engines stay loopback |
| `join --model-advertise` | Local proxy URL | Explicit URL reachable by queue for LAN workers |
| `leave --name` | Hostname | Stop assigning work; ask wait/stop for non-resumable jobs |
| `leave --now` | `false` | Signal all jobs, still allowing checkpoint grace |
| `wait ID [ID...] --timeout DURATION` | Unlimited | Wait for every final state; timeout never cancels jobs |
| `logs ID --follow` | `false` | Follow until terminal and drain final logs |
| `dev --workers` | `2` | Fake workers, real command runner |
| `dev --fake-memory-gb` | `64` | Per-worker fake budget |
| `dev --gpu` | `fake` | Simulated platform; does not detect hardware |

Host policy status: `host status HOST` returns `policy.last_resort` (boolean).
The status API's machine `last_resort` field is present when true; CLI and web
status also label last-resort hosts. Queued job `reason` and assigned attempt
`timing.placement_reason` explain fallback when no ordinary host can admit the
work now in the current plan, alongside the existing value ranking. Reasons are
diagnostic text, not stable machine-readable codes. The policy is keyed by
physical host, persists across queue restarts and worker sessions, and does not
alter fairness, tiers, preemption, eligibility or cleanup custody.

`dev` also accepts listen/db/checkpoints, environments, models, and model catalog
settings. Its root is local and created automatically. Custom dev catalogs must
use the fake engine. Explicit `myce dev --checkpoints X` selects NAS-mode
checkpoints even with `--file-store`, matching the real queue.
`status`, `submit`, `logs`, `wait`, `cancel`, and `leave` use the API;
`leave` does not disable a service's automatic restart policy.

`wait` prints each full ID, final state (`succeeded`, `failed`, `cancelled`),
and reason once. It polls every three seconds and backs off to ten seconds
through network errors, queue restarts, HTTP 408/429 and server errors. Use full
submitted IDs; unknown IDs and other HTTP client errors fail immediately.
Exit codes: `0` all succeeded (also help), `1` any failed/cancelled, `2`
usage/auth/API error, `3` timeout, `4` interrupted. `--timeout` must be positive;
omit it to wait indefinitely. Timeout/interruption leaves the jobs running.
`cancel JOB_ID` or `cancel --project PROJECT --key KEY` prints the
[cancel acknowledgement](schemas/cancel-ack-v1.schema.json). It exits `0` only
when the cancel is confirmed: `will_not_run` and `release` is `confirmed` or
`not_applicable` (the job will not run and no attempt holds resources). It exits
`75` when the cancel is acknowledged but release is still `pending` (or `null`
for expired coverage). `--wait` rereads the stored acknowledgement every three
seconds until confirmed and exits `0`; interruption, or a `null` release that
can never confirm, exits `75`. Other errors exit `1`; usage errors exit `2`.
Keep foreground waits owned by their agent session. Profile/adapter commands
with a notifier use one managed completion observer per user; do not launch
`wait --observer-dir ... --detached` yourself.

### Managed completion observers
<a id="managed-completion-observers-next-release"></a>

An ordinary same-key profile/adapter replay starts an observer when its lifetime
lock is free. It discovers every durable armed registration in the user registry,
including registrations written by other processes and worktrees. A completed
receipt is marked `not_armed` with `delivery_status: delivered` after its notifier
returns successfully; repeating the keyed command does not send it again.
The notifier must deduplicate its stable `delivery_id`: a crash between the
external side effect and durable acknowledgement can require replay.

`myce wait --observer-status` reads local diagnostic metadata without queue access
or notifier execution. See [observer status](status.md#local-completion-observer-diagnostics)
and [upgrade/recovery](reference/completion-observer.md#completion-observer-upgrade-and-recovery-next-release).
Newer versioned clients request a cooperative handoff from supporting older
observers at a delivery boundary, preserving all registrations and the lifetime
lock. Legacy observers without this protocol require explicit operator recovery.

Terminal jobs that predate observer startup are paced by notifier executable
binding: the first is eligible immediately, then its measured mean delivery
service time times remaining binding demand separates subsequent deliveries.
Other bindings and fresh completions remain eligible. This reduces consecutive
backlog wakes; it measures notifier cost, not the duration of the awakened agent.
Bindings must use a distinct executable path per receiving thread.

Inside a worker attempt or a dev session, managed observers retain that session
so attempt cleanup can stop them. CLI test owners stop their exact observer
executables before deleting fixture state; failed teardown retains the fixture.

## HTTP and models

Batch `POST /api/jobs` supports project-scoped `submission_key`.
`POST /api/jobs/cancel` cancels by `{project, submission_key}`;
`POST /api/jobs/ID/cancel` cancels by ID. Replies are durable typed
acknowledgements. See [submission/cancellation](design-proposal.md#submission-identity-and-cancellation)
and [examples](jobs.md#keyed-submission-and-cancellation).

`GET /api/status`, `GET /api/jobs/ID`, `POST /api/jobs` (JSON job spec),
`POST /api/jobs/ID/cancel`, `GET /api/jobs/ID/logs?after=SEQ`,
`POST /api/workers/NAME/leave` (`{"now":false}` or `true`) and
`POST /api/workers/NAME/restart` (`{"session":"..."}`, sent by a stopping
worker) require bearer auth.
The read-only HTML status page also requires authentication: use HTTP Basic
username `myce` with the fleet token as the password.

Model calls support `POST /v1/embeddings`, `/v1/completions`, and
`/v1/chat/completions` (including chat SSE streaming). Required headers are
`Authorization: Bearer TOKEN`, `X-Myce-Project`, `X-Myce-Priority`, and, for
deadline priority, `X-Myce-Deadline` in RFC3339. Body limit is 64 MiB; `model`
must name a catalog entry. Remaining OpenAI JSON is passed unchanged.

Catalog fields: `idle_timeout` defaults to `10m`; `max_wait` to `5m`; `models`
defaults to empty. Each entry requires unique `name`, `engine` (`llama.cpp`,
`server`, `vllm`, or explicit test-only `fake`), NAS master `path`, positive `memory_gb`, optional finite nonnegative `host_memory_gb` (additional CPU-side RAM in GiB), and nonempty
`platforms`. Real models also require positive `size_bytes` and a 64-digit
hex `sha256`. `direct_nas` defaults false; enable only for small models.
Optional `max_in_flight` defaults to `0` (unlimited), otherwise a positive
integer caps simultaneous requests per loaded copy; excess calls wait by
priority/deadline. Optional `args` defaults empty. For llama.cpp, adapter-owned host/port/model/alias
flags cannot be overridden; default GPU layers is 99. Embedding models need
appropriate engine embedding args. Server/vLLM fields and multi-file manifests
are described in [general servers](services.md). Catalog hashes must match
between queue and workers. Model reservations include loading and draining until unload succeeds.
See [model guide](services.md) for transport retries, stream failures,
engine setup, and the required model-card/inference-contract verification.

## Retained per-job ledger

`GET /api/jobs/ID/ledger?after=0&limit=100` is an authenticated, read-only
batch execution/custody receipt. Use the full job ID. `myce ledger ID [--after N]
[--high-water N] [--limit N]` prints one page as JSON, using the same installed
client configuration as `status`. Go: `Client.JobLedger(ctx, id, after,
highWater, limit)` (`highWater = -1` starts a snapshot). Python:
`Client.ledger(id, after=0, high_water=None, limit=100)`.

Job GET and Python `get()` include `ledger: {complete, high_water}` as a small
summary; entries are returned by the ledger endpoint. The supported wire types
are [Job](schemas/job-v1.schema.json) and
[ledger page](schemas/job-ledger-v1.schema.json).

A page contains `job_id`, `complete`, `high_water`, `next`, `has_more`, and
`entries` (always an array). Omit `high_water` on the first request to capture
the last durable sequence, then pass that same value with `after=next` until
`has_more=false`. Entries through that high-water mark are immutable; new
assignments or custody generations cannot extend that snapshot. An empty
snapshot has `high_water=0`, `next=0`, `has_more=false`. The default page size
is 100, maximum 256. Invalid cursors return HTTP 400
`job_ledger_cursor_invalid`. Sequences are local to the job, start at 1, and
never reset during retention. No total row cap applies.

Each entry includes `sequence`, queue-clock `at`, `attempt`, `machine`,
`session`, `kind`, `reason`, and `release` (`pending` or `confirmed`).
`execution_id` is the queue's existing execution identity rendered as
`JOB_ID/ATTEMPT`. Optional `process_id` is the worker's durable native process
identity (`MYCE_PROCESS_ID`), shared across custody generations in that execution;
it is unknown at assignment and omitted then. `state` is the queue state at that
transition. Reasons explain the transition using existing
sanitized queue diagnostics; reason text is not a machine contract.

Kinds are `assigned`, `started`, `outcome`, `released`, `custody_reserved`,
`custody_started`, and `custody_released`. Assignment does not prove execution.
`started` records the existing durable Started authorization before payload
execution, not proof that a payload reached its first instruction. Native
custody is reserved durably before even the gated supervisor starts;
`custody_started` records the created supervisor before payload gates open.
Custody entries carry a distinct `custody_id`, optional `custody_start`, and
optional `custody_end`. Started custody also records `supervisor_pid` and
`supervisor_birth` from the existing process receipt, so PID reuse cannot merge
generations. The timestamps are queue observations, avoiding
cross-machine clock comparisons; absent timestamps are unknown, never zero.
A reserve followed directly by release can mean launch failed or the worker
restarted before reporting its start. Port-collision preparation retries keep
the same attempt/execution ID and native process identity but receive distinct custody IDs. Each old group
is verified empty and its release committed before replacement. Final cleanup
and restart reconciliation reuse the existing exact copy-release authority to
settle every outstanding generation; diagnostics never authorize release.

`complete` describes historical coverage, independently of `has_more`.
Jobs created with ledger support start with complete coverage. Older retained
jobs and native attempts reported without custody receipts by an older worker
report `complete=false`. Releasing a native reservation without a supervisor
birth receipt also marks coverage incomplete. The queue cannot tell whether
that supervisor forked and failed before reaching its first payload gate.
An incomplete ledger cannot prove all historical execution. Native custody
generations describe native supervisors.

Ledger retention follows the [job record](retention.md#job-records) and keyed
replay answer. A keyed job can retain its ledger after ordinary job GET returns
`job_expired`. An unkeyed ledger expires with its job. Unknown or expired
ledgers return HTTP 410 `job_ledger_unavailable`. Treat incomplete coverage
as incomplete even when a page is empty. Exact unresolved custody survives
history cleanup.

## CLI control calls under load

The installed CLI, the fleet helpers and the Python client set no fixed request
timeout; Python raises `QueueStalledError` for `queue_stalled`. A call
still waiting after one transport recovery period (1 s, RFC 6298) reads
`GET /api/ping`, which takes no queue lock and reports `queue_progress`: lock
`releases`, callers `waiting` on the lock, and the queue's own `p99_ms` request
latency. The call keeps waiting while releases advance or nobody waits. It
fails with `queue_stalled` once the release count has not moved, with callers
waiting, for four measured p99 periods (at least four recovery periods), or when
ping gives no answer for that long. The queue may still finish that request;
resolve, file preflight, identical extension registration and keyed
submissions are safe to repeat. A queue whose ping lacks `queue_progress` (an
older release) leaves the call to the caller's own deadline. Resolve, file
preflight and extension registration also retry overload refusals (429/503)
after the server's `Retry-After`. Other POSTs are never replayed by the client.

## Python client defaults

`mycelium-client` imports as `mycelium`. `Client(url=None, token=None,
timeout=None, poll_interval=None, transfer_timeout=None)` reads `MYCE_QUEUE` (otherwise loopback:7331)
and requires `MYCE_TOKEN` unless passed explicitly. Time values are seconds.
`submit` accepts a mapping or YAML/path with the optional YAML extra;
`submit_yaml` explicitly parses YAML. `status`, `list`, `get`, and `cancel` use
the same authenticated API. `wait(timeout=None)` waits indefinitely by default
and returns failed/cancelled states too. A wait timeout does not cancel the job.
`logs(follow=False, after=0)` yields log chunks; retain `seq` to resume. Errors propagate as `APIError` or transport
errors, and client timeouts do not cancel jobs.

`Client.openai(project=..., priority="experiment", deadline=None)` needs the
OpenAI extra, defaults to a 600-second SDK timeout and `max_retries=0`, and
returns the standard SDK client, which must be closed. Deadline priority requires
a deadline. `Checkpoint(directory=None)` defaults to `MYCE_CHECKPOINT_DIR`;
`save(value, name="checkpoint.json")` atomically saves JSON and `load(default=None)`
loads the newest complete JSON. `StopSignal` handles cooperative SIGTERM/SIGINT
on the main thread; callers explicitly save and exit. See the
[client guide](../clients/python/README.md) and [examples](jobs.md).

## Model cache and catalog serving

| Option / command | Meaning |
|---|---|
| `join --model-root DIR` | This worker's NAS master-model folder; relative catalog paths resolve here; evictions go to its `.Trash` |
| `join --model-cache DIR` | Local disk cache; defaults to `STATE_DIR/model-cache` |
| `join --model-cache-bytes N` | Active cache allowance in bytes; default 107374182400 (100 GiB) |
| `join --secret-root DIR` | Worker-local named secret files for server entries |
| `join --model-copy-parallel N` | Maximum concurrent NAS model copies during load; default 1 |

Catalog calls load a model on demand. See [catalog setup and retired commands](services.md#stage-model-masters).
Status JSON includes `loaded_models`, worker `cached_models`, `cache_free_bytes`,
`cache_error`, and each job's `started_at` and `start_latency_seconds`.
Latency is submission to the worker startup acknowledgement, using queue time; the real dev timing check also observes
command start. Infrastructure losses remain separate from execution attempts.

Status includes worker `copy_reports` (state, bytes, total,
error and measured bytes/s), `copy_bytes_per_second`, and `model_copy_seconds`.
Available cache bytes include unwritten copy reservations and are bounded by
both filesystem free space and cache allowance. Loaded affinity precedes cached
affinity; otherwise placement uses remaining NAS bytes / measured speed, with
40 MB/s until measured. This estimates transfer, not engine startup. `needs.model`
is still batch metadata: commands must use a local model path themselves.

## Machine setup

`myce install worker --nas DIR --queue URL [--dry-run]` detects OS, CPU and
GPU, writes private configuration/credentials, copies this binary, and enables a
Linux systemd user service or macOS launchd agent. Installation starts workers under queue-owned maintenance policy; disable admission on the queue before upgrading. See [installer overlay/rollback](operations.md#install-and-upgrade). `myce install queue --nas DIR
--listen ADDRESS [--dry-run]` creates the queue service. No dry run writes files
or invokes service managers. Use `--environment-config FILE` and `--model-config
FILE` for shared catalogs. `--root DIR` changes the local installation root.
Installer defaults are `~/.local/share/mycelium/ROLE` (binary/config/state) and
macOS `local.mycelium.ROLE` labels; these differ from the manual deploy templates.
GPU selection can be overridden with `--gpu`. Capacity comes from hardware
detection and live measurements. See [host capacity](reference/host-capacity.md)
for operator policy and owner reserves.

`myce doctor [--config FILE]` checks GPU visibility, a writable NFS/SMB NAS mount,
authenticated queue access, uv, Linux user lingering, and at least 1 GiB local
free disk space. Linux doctor fails if lingering is disabled.
`myce uninstall [--config FILE] [--dry-run]` stops/disables the boot service and
moves its files, credentials and local state to recoverable Trash. It leaves NAS
data intact. See [operations](operations.md) for boot/login requirements.

## General model servers and joint measurement

Catalog `engine: server` owns a foreground HTTP process with `start_command`,
`health_url`, `ready_timeout`, optional `stop_command`, `stop_timeout`, named
`environment`, `memory_gb`, and `device`/`device_env`. `engine: vllm` is a preset
with served name, context, KV dtype, utilization and extra parser arguments.
Single-file masters or immutable `files` manifests use the same cache and pins.
See [general server contract](services.md) for full fields and examples.

Call `/models/NAME/PATH` with any method, body and end-to-end headers, plus the
usual fleet token, project and priority. Responses stream; request bodies have
an explicit 8 GiB generic disk-spool limit (OpenAI JSON retains 64 MiB).
The worker streams generic uploads to the engine. Batch `needs.model` remains a scheduling hint, not a
request to launch a server. Queued commands never inherit the fleet token.

`join --device ID` isolates commands/engines to one card and binds CUDA memory
probes. XPU fixed admission cannot detect other owners. Before enabling warm production
pins, collect representative native load/request peaks and OS headroom in an
authorized maintenance window. Retain the selected device and worker identity
with those observations; see [native qualification](development.md).

## Production start deadline

Production jobs must acknowledge command startup before `start_by`. Set an
absolute RFC3339 timestamp, for example `start_by: 2026-10-12T14:00:30Z`.
For a relative budget, declare **`start_window: 600s`** on the job or the selected
entry in `.mycelium/adapter.yaml`. It accepts a Go duration string (for example
`600s` or `10m`), strictly positive and at most **1 hour**. The cap bounds
unavailable-worker and stuck-preparation detection; qualified capacity waiting
does not spend this budget. Choosing a longer window delays stuck-start failure
by that budget. Zero, negative, malformed, overflowing and over-cap values are rejected.
It is a startup budget, not a runtime limit. Experiments have no start deadline
and must omit both fields. If both are supplied, the explicit absolute `start_by`
wins, including for every physical fan-out child.

Without `start_by`, the queue saves submission time plus `start_window`, which
defaults to **150 seconds**. That budget covers cleanup, reporting and launch.
A job's checkpoint grace is measured separately. A shorter caller-owned deadline can trigger fallback sooner.
Ordinary unstarted retries, re-delivery and queue restarts never renew it. Older unfinished
production records without the field receive the same default from their original submission.
A started infrastructure interruption receives the original-length window from
interruption detection, including when an explicit first-start `start_by` supplied
that length. Its renewed absolute cutoff is not paused by capacity or device
recovery waiting; `give_up_at` is unchanged.
For a dependent job, its generated window starts at dependency readiness; for
each physical fan-out child it starts at that child's assignment. The declared
length survives both transitions. A logical fan-out parent's generated cutoff
does not expire its capacity wait, even before its first child is assigned. Use
an explicit absolute `start_by` or `give_up_at` to bound that orchestration wait.
No preparation step or ordinary unstarted retry renews a physical child's cutoff.
Retained jobs from before this declaration existed preserve their stored cutoff
as absolute: older records did not record whether it was generated or submitted.

Qualified resource contention and typed, uncharged
launch-capacity refusals suspend **every relative** startup window, including an
explicit `start_window: 600s` and the omitted `150s` default. This extends #1011's
generated-window behavior. Memory, device and host-capacity waits use the same
eligibility and refusal checks; a busy peer of the same tier is a fair wait.
The same logical job remains queued without spending infrastructure retries or
losses. Assignment restores the original relative window for command preparation;
unchanged capacity evidence cannot cause repeated offers. This also applies to
recovery after a prior attempt failed and to a typed refusal after Started
authorization. Exact release custody still gates reuse.
Explicit absolute `start_by`, `give_up_at`, `deadline` and cancellation keep their
existing semantics, with one exception: when the queue's own start fence refuses
an attempt before main runs (launch authorization, start placement or hand-off,
with exact `main: not_started` evidence after Started), the time from that
attempt's assignment to the refusal is returned to an explicit `start_by`. The
remainder the caller had at assignment applies from the requeue, so repeated
refusals never exhaust it; time spent queued afterwards still counts. Missing,
incompatible or unreachable workers and an assigned
start without an accepted startup acknowledgement still consume the window.
This adds no timeout or retry-budget increase.

A typed `device_fault_last_healthy` hold separately pauses the **remaining**
relative startup/recovery budget, preserving it across restart. Status shows
`paused for device recovery`; clearance resumes the saved amount.
Subsequent capacity waiting preserves that saved amount, including across
restart, rather than restoring time spent before the hold. To bound
permanent quarantine, this hold fails with `device_fault_recovery_timeout` one
existing maximum start window (one hour) after queue-recorded fault loss. Earlier
absolute `start_by` or queued-only `give_up_at` still wins. This never clears
quarantine, charges another retry or proves old attempt release. See
[device-fault recovery](reference/accelerator-quarantine.md#accelerator-driver-fault-quarantine).

Job GET exposes the authored duration at `spec.start_window`, the current cutoff
at `spec.start_by`, and the effective original length at top-level `start_window`
in **nanoseconds** (`600000000000` for 600 seconds). The effective length is
available before command startup, including while dependencies block.

`give_up_at` keeps its queued-only meaning; the earlier applicable expiry wins.
`deadline` remains an ordering hint. A command that has started may finish after
`start_by`. After a started attempt loses its machine (including worker restart),
a relative recovery window renews from the queue's loss-detection time:
loss time plus the original effective window. An explicit absolute `start_by`
never moves on a loss (a queue start-fence refusal is the one exception above). That original window length is durable and does not grow across
repeated losses. Brief outages can
resume; a recovery attempt that does not start within its window fails with
`production start deadline exceeded: <blocker>` so the caller can run fallback.
Production worker interruption/release uses the same bounded recovery window. Planned
leave keeps its original start deadline; both use the infrastructure retry budget.
`start_by` covers production **batch jobs only**. Model HTTP calls rely on their
own request timeouts and the separate `max_wait` contract; they do not honor
`start_by`. Models loaded inside a batch command are outside its start hand-off.

Status, the status page and the job record show the blocker and seconds left.
During qualified capacity waiting they show the restored start budget with
`paused for capacity`; the suspended `spec.start_by` is not an active cutoff.
New queued production fails immediately when every known eligible host is disabled
by the operator. An interrupted production job may wait for reopening until its
recovery start window expires. Unknown inventory may still join within the deadline. Pending stops,
worker recovery and environment preparation
can exhaust an active budget. Qualified capacity waiting pauses relative windows;
absolute cutoffs keep counting down. At `now >= start_by`, an unstarted job with
an active budget fails with
`production start deadline exceeded: <blocker>`; a past deadline fails on submit
without preempting anything. `myce wait` exits **1** and prints the reason; Python
`Client.wait()` returns the failed record with its reason.

Assignment alone is not startup. Before executing a production batch command,
the worker asks the queue to durably record its exact attempt as started. The
queue serializes that hand-off with expiry in one SQLite transaction: at the
deadline expiry wins; a previously accepted start is not failed by `start_by`.
This records an accepted hand-off, not proof of successful physical exec or
model readiness. A private exec-helper pipe holds plain-command execution until
the positive reply. From the release containing #1028, a slow control-plane response
retains the same gated execution and custody without charging a loss or
retry. Ambiguous transport replies replay the same exact identity with measured
request-RTT pacing and jitter. Typed refusal, stale custody and cancellation
refuse execution. A Started replay rechecks live fences and returns the original
start and remaining wall-time allowance without another ledger start. The worker stores launch intent before
asking, so restart reconciles/cleans that attempt and replays buffered results
instead of executing it again. A lost positive reply leaves the
attempt started in the queue but unexecuted until that same worker reconciles
the reply. Cancellation can stop a stalled handshake and release only its exact
local execution; elapsed time never proves release. There is no automatic
handshake lifetime: caller cancellation, explicit job deadlines, and actual
refusals remain authoritative. A completed connection-establishment failure ends
the handshake with `control_unreachable`; it cannot authorize payload execution
or prove that an earlier request was not committed. Exact local cleanup and
release reconciliation still apply before replacement.
Deploy the matching queue and workers together. Check-in requires the durable-start
protocol marker; older workers receive HTTP 426 before assignment. Production
workers also require an explicit matching durable-start answer and `start_by`,
so an older queue cannot authorize execution. Current queue maintenance is checked at Started; cleanup retains exact attempt
custody across later maintenance changes.
Late result messages cannot
revive failure. Assigned expiry sends an attempt-specific kill and retains release custody and memory accounting;
status says `release pending` until the matching cleanup acknowledgement.
Experiment stops continue independently after production fails.
Failure does **not** authorize a fallback to reuse uncertain resources.

Expiry runs on queue ticks and API mutations (including status), so observation
adds tick/poll delivery latency. Queue downtime or local storage failure cannot
promise timely durable failure; the caller still owns its outage watchdog and safe
fallback. Do not downgrade to workers/queues that ignore `start_by`.

## Production hold on a GPU host

No machine is reserved for production (MY-50). Production priority on a host
claims only what production needs: the GPU devices and their memory, plus its
own declared CPU and RAM. The host's other cores and memory keep serving other
work. Ordinary tier preemption does this on every host; a host hold adds exact
release custody. Opt in with `queue --host-config hosts.yaml` (also accepted by
`dev` and `sim`) or live with `myce policy set`:

```yaml
hosts:
  example-host:
    production_hold: true
    production_hold_scope: device
```

`production_hold` defaults false, and `production_hold_scope: device` is the
only scope. Each per-card worker uses the same physical `--host-id` and a
distinct `--name`. The hold keeps release custody (retained release
obligations, model recovery after queue restart, prior-session cleanup).
Production uses ordinary admission and priority preemption. Lower tiers keep
using the sibling cards and the CPU. When production needs a card, memory or
preparation that lower-tier work holds, it stops only that work. Resumable
work receives the original production save grace, and non-resumable work
restarts from scratch without an infrastructure loss. Production starts after
those exact attempts confirm release. Unknown custody remains charged across
stop expiry, worker loss and queue restart; elapsed grace never proves
release. Pins remain protected and can prevent placement.

There is **no idle production cooldown**. Once the final production demand and
cleanup settle, ordinary admission resumes. Displaced experiments rejoin the
shared queue and can run on any eligible machine. Queue host maintenance and
consumer cancellation are separate contracts, described in
[operations](reference/queue-maintenance.md#queue-maintenance). No CPU publication/session lock
is implied by a GPU production hold.

The whole-machine hold (an omitted or `host` scope) was removed. `myce policy
set` refuses it with a message naming `production_hold_scope: device`. A
startup file or saved queue state from the previous release that still sets it
converts to device scope on start and logs `event=host_policy_converted`.

The startup file only seeds host policy. Change a live host's scope with
`myce policy` ([live policy](reference/queue-maintenance.md#change-live-project-policy)).
Restarting with the last accepted startup file keeps the live policy; a
different startup file is still refused.

## Attempt placement environment

Every command attempt receives worker-owned `MYCE_PLATFORM` (`cuda`, `xpu`,
`metal`, or `cpu-fake`), `MYCE_DEVICES` (the worker's selected `--device` string,
empty when no device is selected; comma-separated device IDs for a multi-card
attempt), `MYCE_GPU_COUNT` (visible cards: `0` for CPU work, otherwise `1` or
more, for example vLLM `--tensor-parallel-size $MYCE_GPU_COUNT`), and
`MYCE_MACHINE` (worker name, not host ID).
Queue-managed model servers receive the same variables on every load.
`run.env` and catalog overrides cannot change them. Existing CUDA/XPU visibility
selectors still apply; these variables describe placement, not a hardware fence.
`MYCE_DEVICES` contains physical selectors, not framework-local indices. XPU
`ZE_AFFINITY_MASK=1` is paired with `ONEAPI_DEVICE_SELECTOR=level_zero:0`: use
`xpu:0` inside that process. A mask `0,1` uses `level_zero:0,1`. CUDA also
renumbers `CUDA_VISIBLE_DEVICES`: one selected physical card is `cuda:0`.
`MYCE_JOB_ID`, `MYCE_ATTEMPT`, and `MYCE_CHECKPOINT_DIR` retain their existing
command-only contract. `MYCE_TOKEN` remains removed from payload environments.

## Project machine allow-list

The existing `queue/dev --project-config projects.yaml` accepts:

```yaml
transcribe:
  weight: 1
  allowed_machines: [gpu-host-a, gpu-host-b]
study:
  weight: 1
  # Unset/empty allowed_machines means unrestricted.
```

This restriction covers **every priority**, command and model call (including
pin placement). It intersects a command's own `allowed_machines`; weights and
experiment caps keep their existing meaning. An empty intersection fails
submission with `project transcribe allowed_machines has no overlap with job
allowed_machines`. If every permitted worker is known and structurally
incompatible with the required platform, device, capacity or environment,
submission fails with `no compatible machine in project transcribe allowed_machines (last-known platform, capacity and environment)`.
This check uses last-known inventory, not current free memory: busy/offline
workers can return, and unreported machine names are allowed to join later.
Resubmit after correcting restrictions or updating incompatible inventory.
Policies persist across restart when the configuration flag is omitted.

## Containers: managed Docker was retired

Mycelium no longer runs Docker containers. Managed Docker was retired on
2026-11-12 ([MY-49](DECISIONS.md#my-49)) after its last consumer moved its model
jobs to native execution. A job spec, profile or adapter entry that still sets
`run.docker`, `run.docker_network`, `run.docker_memory_gb`,
`run.docker_memory_swap` or `run.docker_sidecars` is refused at submission with
`job_docker_retired`; it is never run as a native command. Run the same software
as a native job: a pinned [environment](environments.md) supplies its packages,
[native sidecars](services.md#native-job-sidecars) supply services, and `model_snapshots` supply
weights. See [a model server in a native job](services.md#a-model-server-in-a-native-job-instead-of-a-container-image).

A plain command may still call a container runtime the host provides, like any
other host tool, but Mycelium neither manages nor contains those containers.

## v3 extension jobs

Jobs can describe a `kind` (with `args`) or a `program`
(`type`, `file`, `args`), plus NAS-relative `inputs`, `outputs` and optional
`size_hint`. Their commands and hardware reservations come from a qualified,
frozen extension version. Plain command forms above remain supported. See
[write an extension](adapter.md) for the common YAML/JSON/Python
form, setup/check qualification and per-attempt output contract.

Native server entry placement, `env`/`secret_env`, local model approval and
OpenAI client defaults: [operator configuration](services.md#shared-entries-and-local-secrets).

`GET /api/extensions` lists extension metadata and may include an optional
`files_ref` bundle reference (`sha256` and `size_bytes`) instead of embedded
files. Job GET replies continue to omit extension payloads.

### Pooled memory admission

On workers advertising `pooled_memory_v1`, typed RAM and device memory values
seed placement until comparable runs provide evidence. Job status shows each
pool's typical estimate, charge, evidence and measured peak. Unified memory
uses one RAM pool. New work on a discrete card gets exclusive access to the
card until it has comparable device evidence.

The worker's launch check uses the typical estimate. A physical shortfall
reports `memory_wait` and requeues the same job. An admission refusal keeps
its issued attempt identifier and refunds its start count. Relative start
windows pause during memory waits. The Linux slice ceiling, card capacity and
explicit limits such as `advanced.memory_limit_gb` provide containment.
Lower-priority work can be stopped and requeued during a shortage. Work that
cannot resume starts from scratch.

### Measured job envelopes

These rules apply to legacy assignments and Linux workers without confirmed
slice containment during the adjacent-release transition.

Installed Linux workers put their service and detached attempts under one
`myce.slice` memory ceiling. The worker applies the queue's existing host
allowance, including measured updates, before consuming assignments; each
attempt keeps its own inner ceiling. The common parent is not an OOM group,
so exceeding it can kill a lower-tier attempt without killing every job.
Launchers in the highest owner tier keep the worker's inherited
`oom_score_adj`; lower tiers use `1000`, inherited by main and sidecars.
Promotion returns a model to that inherited score, never below the kernel's
inherited minimum. Unchanged scores require no write. A required write that
cannot be confirmed reports `oom_priority_unavailable`. Intermediate tiers share
the lower-tier score.
This orders kernel victims without reserving idle memory or making production
immune when it alone exhausts the allowance. Model plans carry the same owner
tier on supporting workers. Upgrades retain the service identity and change
its slice on restart; install dry runs show that unit placement. Foreground
joins keep their existing admission-only behavior.

After a CPU auto-memory stop, the durable retry floor retains the exact
attempt's largest resident/cgroup/guard observation plus measured growth or
guard overshoot. A smaller final sample cannot erase it. Recovery retains the
same logical job across restart and target movement, and physical capacity
bounds increasing retries. Transferred probes keep their no-retry contract.


Native main and sidecars share one Linux attempt cgroup. Sidecar `memory_gb`
and main `run.memory_gb` are optional additional member caps; omit them to let
members share the job envelope. Sample whole-group anon + kernel + shmem
from `memory.stat` every 200 ms and retain the total `memory.peak`. Learned host
reservations for Linux CPU work use a complete non-reclaimable peak (anon +
kernel + shmem + unevictable + file_dirty + file_writeback) plus the largest of
the observed attempt-peak range, 25% of the retained peak, and the snapshot drift
floor (128 MiB). At least two comparable complete measurements are required for
every contributing local observation; two samples establish a range, not tail
confidence. All observed resident peaks remain a floor. Kernel/shmem, locked
and dirty/writeback pages are conservatively retained; clean file cache is
excluded. Discrete Linux xe/XPU work can use that same margin only with
complete per-attempt driver and whole-host evidence too. `memory_peak.gpu_host`
retains deduplicated DRM client system/GTT allocations plus independently read
xe debugfs GTT-manager usage for every participating card (deliberately counting
overlap between both sources and cgroup charges), and the whole-host MemAvailable drop from an
empty-cgroup, prelaunch baseline. At each synchronized sample, outside-cgroup
use is conservatively estimated as max(driver allocations, host drop minus
current non-reclaimable use, zero); `outside_gb` retains its maximum. Never
subtract independent lifetime peaks. The base is non-reclaimable peak plus
outside peak, also floored by the whole-host drop. Independent component,
resident and driver maxima remain floors. At least two complete attempts per
contributing local observation are required; `gpu_host_range` records the range separately from CPU components.
Host swap growth/swap-out or OOM during observation rejects GPU samples too.
Resident/component and host-pressure sampling remain independent of driver I/O.
Every driver collection must finish within one 200 ms resident sampling period;
a gap or final age beyond two periods makes GPU evidence incomplete. A blocked
driver read cannot prevent resident sampling or indefinitely delay attempt
completion. Missing DRM client identity rejects the whole GPU observation, even
when other clients are readable. Runtime debugfs reads use the worker's existing
permissions, or an operator-configured `--gpu-telemetry-helper` supplies fresh
GTT-manager text through the same parser. The helper is an exact executable path,
not a job command; see [its contract](reference/host-capacity.md#optional-privileged-gpu-telemetry-source).
Missing, unreadable, stale or malformed GTT-manager evidence keeps conservative sizing. Absolute driver allocations are
retained independently of net host deltas, which unrelated RAM release can mask.
Other GPU drivers, CUDA, unified memory, older/incomplete samples and transfers
retain the larger resident/total peak times 1.25. Missing readings are unknown,
not zero. Sampled host/DRM counters remain observations, not instantaneous
bounds; native coexistence still requires workload output and pressure proof.
Any pressure still invalidates comparable memory evidence and its range. macOS remains
admission-only and does not promise a kernel RAM ceiling. There, the worker learns the summed RSS of the attempt's process
groups every 500 ms (single-command jobs: at least main's exit max RSS), recorded
as unenforced evidence. It omits compressed pages and members that left the group,
so it can read low. It is never marked constrained and never invalidates learned
peaks; a real OOM still does. Darwin Metal jobs still explore. Linux peaks keep `memory.events` max/high/OOM counts beside them. OOM is a job failure with an explicit resource-limit cause.

For qualified extension work, opt into automatic sizing. A submitter hint is
optional:

```yaml
extension: example.stage@1
needs: {memory: auto}
workload: {input_shape: recording-v1, units: 1500}
# Optional submitter hint:
advanced:
  size_hint: {host_memory_gb: 14, memory_gb: 30}
```

A matching variant reference enables accepted slice-1 observations.
For one-shot XPU extension work whose card peak tracks decoded duration, set
`unit: audio-seconds` on the matching variant reference. Set the reference's
`units` to the check fixture's decoded duration and each job's `workload.units`
to its own decoded duration in seconds, using the matching `input_shape`.
The job needs immutable staged inputs. Once clean measurements bound that
duration, a new input can share a card at the measured upper-band charge
plus observed same-duration variation. An explicit card `size_hint` can
raise that charge. Inputs outside the measured interval run alone.

For host memory, prefer
complete local CPU or discrete xe host evidence plus the margin above
(other GPU and legacy local peaks × 1.25), then another machine's peaks for
the same recipe/work/shape
× 1.25 × 1.5 for the same OS/architecture/accelerator/memory-layout family, or
× 1.25 × 2 for another family. Cross-machine estimates are labelled in status.
Unknown, constrained, stale-identity or failed measurements are excluded. Use whole-attempt evidence for learning; a main-process RSS sample omits other attempt members. Next use
the optional hint. Otherwise a cold accelerator workload uses measured physical
room bounded by the host allowance, idle history, launch gaps and slack. When
another reservation would lower that offer, status reports
`exploratory first run waiting for occupied host RAM`. The workload can use
another eligible host or start when ordinary admission has room. Accepted
exploratory peaks train later runs.
A CPU first run bounded by similar work's peak plus the spread between its
runs explores the same way on a host whose allowance holds every accepted peak
but not that bound, never below the measured peak, rather than refusing a
host that has already run the work.
Input-size/duration scaling is a follow-up. The chosen
source, reservation and enforcement mode appear in `memory_envelope` on the job.
Finished attempt facts are also stored in `memory_attempts` on the job GET,
without joining `work_curves`. Each entry has exact `attempt`, `machine`,
`session`, the envelope it ran with (`memory_envelope`), and its observed
`memory_peak` when measured. For physical offers and ceiling-censored
accelerator retries, the envelope's `sizing_inputs` retain the assignment's
signed ledger remainder, allowance, idle-history bound when known, ceiling
slack and launch gap. When a physical offer used a different projected
remainder, that value and the drift reserve also appear. Recovery records the
target's usable host capacity and any constrained native-check host lower bound.
The envelope's `source` describes the sizing path. The peak includes `host_gb`, `cgroup_gb`,
`device_gb`, Linux `swap_gb` (`memory.swap.peak`), `events`
(`high`, `max`, `oom`, `oom_kill`, `oom_group_kill`), and `constrained`
(omitted false). Optional readings are absent when unavailable, distinct from
measured zero. Event counts and swap peaks are from the hierarchical attempt
parent, including main and sidecars, with maxima retained across samples.
`memory.swap.current` still signals pressure but is not reported as a peak.
Constrained and failed observations remain on the attempt even when learning
rejects them, including constrained first runs. Records survive queue restart
and retain at most 32 rows (the first plus the latest 31), independently of
diagnostic history. `memory_attempts_dropped` counts evicted rows (omitted zero).
Prelaunch attempts without a peak do not create rows or count as dropped.
Release-only kill-time acknowledgements preserve their observations. Historical
readings cannot be reconstructed. Go `Client.GetJob` returns
`Job.MemoryAttempts`; Python `Client.get` returns the same array in its dict.
GPU counters are process-scoped sampled lower bounds, using NVIDIA compute-process
accounting or XPU DRM resident VRAM deduplicated by device/client on Linux.
Unavailable counters remain unknown, including unsupported Metal per-attempt
counters. Until unified-memory CUDA accounting is qualified, measured unified host/GPU peaks
are added with 25% headroom; an unknown device peak prevents an exact estimate.
GPU queries run every five seconds; empty rows and transient timeouts retry,
while unsupported or unparseable accounting stops sampling. When only host
memory was measured, the source names the retained GPU recipe default.
The existing driver/system reserve and attempt slack still apply. Measurements
never override an existing attempt or opt an explicitly declared job into auto.
Resumed attempts may use accepted estimates but do not train them. Peaks are
constrained by OOM, swap-out or anonymous workingset refault. `memory.events`
`max > 0` or `high > 0` also constrains a peak, including capped-member pressure
and file-backed working sets with low resident-only use. Older-worker results
and stored curves with these counters cannot supply accepted memory estimates.
This supersedes #184's cache exception; file-heavy jobs may reserve more or
explore again to avoid repeatedly learning a binding ceiling. Ceiling-bound peaks
from explicit-memory runs cannot seed auto estimates. An auto OOM or native constrained
attempt clears comparable learned memory across machines without forbidding the
work, including a successful attempt with nonzero ceiling events. The censored
peak is diagnostic lower-bound evidence, never an accepted sample or an upper
bound. Earlier accepted peaks may remain recovery priors with zero accepted
evidence; they do not take precedence over a submitter host hint.
On startup, the queue also repairs older retained successful constrained
completions that left a stale accepted aggregate, preserving newer clean peaks.

For a measurement run after ceiling pressure, keep the same extension, work,
arguments and input shape and set `needs: {memory: auto}` with
`advanced: {size_hint: {host_memory_gb: 14, memory_gb: 30}}`, choosing figures
appropriate to the work. With no unconstrained accepted estimate, this uses a
hint-sourced 14 GiB host reservation, subject to retained measured lower bounds,
member caps, OOM retry floors and normal host/device admission. The deprecated
top-level `size_hint` form has the same behavior during its compatibility
release. A hint cannot bypass insufficient physical capacity or production
protection. Omit optional member caps that would censor the measurement.
Without a hint, the next run uses recovery evidence or explores available
headroom; a constrained invalidation can report
`exploratory (previous peak constrained)`. A successful unconstrained run teaches
a new peak. Ceiling pressure alone leaves the job outcome unchanged. When an
auto accelerator workload reports exact-attempt cgroup OOM and its peak reached
the applied ceiling, the queue keeps the device reservation and sizes the host
retry from observed growth, target capacity and any constrained check floor for
the same frozen extension and work. The retry waits for admission without
interrupting other work. Other accelerator failures without this evidence retain
their existing retry path, including the legacy 25% increase where applicable.
Verified stopped members with a vanished parent release custody with unknown
memory/cause and supply no learning data. A surviving parent's post-exit reading
cannot train an estimate when the running sampler was lost during restart.

### Per-piece dependencies

`after: {job: FULL_PARENT_ID, piece: KEY, outputs: {LOCAL_INPUT: PRODUCER_OUTPUT}}`
predeclares one consumer of an accepted fan-out piece in the same project. Use an
ordinary command or extension job; see [fan-out dependencies](jobs.md#start-a-consumer-when-one-piece-is-accepted)
for validation, exact-attempt binding, deadlines, cancellation and retention.
`queued` includes blocked jobs; inspect structured `dependency.state` and
`dependency.execution`, rather than parsing `reason`. Parent failure preserves
accepted independent pieces; explicit cancellation aborts unfinished consumers.


## Keyed submission and cancellation

Start the [laptop dev queue](START-HERE.md#five-minute-start). Persist the
key and identical spec in the consumer before the first request. For this demo:

```sh
export MYCE_QUEUE=http://127.0.0.1:7331
export MYCE_TOKEN=dev-token
cat > job.json <<'JSON'
{"name":"keyed-demo","project":"demo","submission_key":"demo-operation-1","priority":"experiment","run":{"command":["sh","-c","echo done"]},"needs":{"memory_gb":1,"platform":{"any":true}},"resumable":false}
JSON
curl --fail-with-body "$MYCE_QUEUE/api/jobs" \
  -H "Authorization: Bearer $MYCE_TOKEN" -H 'Content-Type: application/json' \
  --data-binary @job.json > first.json
# Retry the stored identical request after a lost response, while intent is open:
curl --fail-with-body "$MYCE_QUEUE/api/jobs" \
  -H "Authorization: Bearer $MYCE_TOKEN" -H 'Content-Type: application/json' \
  --data-binary @job.json > retry.json
```

Both replies have the same `id`; identity echoes in `spec.project` and
`spec.submission_key`. A changed spec under that key is HTTP 409
`submission_key_conflict`. Terminal replies never rerun a job. This does not
promise exactly-once external effects; keep writes attempt-safe.

When the consumer closes its operation, fence late publication and **cancel**
its stored keys. Never recover a closed operation by resubmitting:

```sh
curl --fail-with-body "$MYCE_QUEUE/api/jobs/cancel" \
  -H "Authorization: Bearer $MYCE_TOKEN" -H 'Content-Type: application/json' \
  -d '{"project":"demo","submission_key":"demo-operation-1"}' > cancellation.json
```

Persist and verify the exact project/key echo and `will_not_run: true`.
Wait for `release: confirmed`, or `not_applicable` when never attempted.
`pending` means an already assigned attempt may still run briefly and remains
unreleased. Terminal state alone does not prove every attempt released.
Retry cancellation to recover a lost acknowledgement. An unseen key creates
an `absent` cancelled reservation: its first later valid submit can only bind a
minimal terminal cancelled job. It never executes or conflicts on spec.

Current queues retain keyed answers and unbound cancellation reservations
without an age deadline. Historical digest-only markers still return HTTP 410
`submission_key_expired` on submit and `unknown` with null release on cancel.
Unknown coverage blocks the consumer's reopen. See the
[identity contract](design-proposal.md#submission-identity-and-cancellation)
and [wire schemas](schemas/job-v1.schema.json).

## Maintenance

Close consumer publication intent and persist exact cancellation acknowledgements
independently. Use `myce host drain HOST` or `host disable HOST --stop --wait` for
queue maintenance. Inspect exact pending cleanup and worker freshness, then use
`host resume HOST` when authorized. Queue outage leaves maintenance unavailable;
ordinary service tools have no queue release guarantee. Check the application's
own runtime/model identity and health before directing traffic to it. Integrate
through the submission API; no local host-control client is required.

For a Python caller use [Client](../clients/python/README.md); resumable commands
use [the checkpoint contract](files.md). Dependency recipes,
server-local named secrets and immutable model sources are in
[environments](environments.md) and [servers](services.md).


## Declared independent pieces

The [slice 4 amendment](design-proposal.md#pieces-and-dependencies)
defines this contract. It uses ordinary extension jobs and existing artifact
transport. Applications supply homogeneous independent pieces and own semantic
splitting and reduction. Mycelium runs, retries and gathers them.

```yaml
name: parameter-sweep
project: research
priority: experiment
extension: example.sweep@1
workload: {input_shape: fixed-v1, units: 100}
files: {}                       # immutable common input manifest, or NAS inputs
outputs: {metrics.json: results}
fan_out:
  max_concurrency: 8             # at most 8 pieces unfinished at once
  pieces:
    - {key: first, args: ["--seed", "1"]}
    - {key: second, args: ["--seed", "2"]}
```

Keys must be unique clean names; there are at most 256 pieces. `workload.units`
describes **one** piece, using the matching variant reference's unit and shape.
Each piece is an ordinary serial job: the variant's command with the piece's
arguments appended, placed, retried and measured like any other job. Pieces run
in parallel wherever ordinary admission finds capacity, up to `max_concurrency`
(1..64) unfinished pieces at once, so a project can throttle an external
resource. Pieces beyond it stay queued under the parent with a `fan_out_cap`
hold naming the cap, and the next starts when one finishes; a requeued retry
counts toward the cap. There are no measured waves or batch plans (MY-49). The existing `resumable` contract applies to each piece.
Arbitrary programs, dynamic enumeration, general stage graphs and timed input
accumulation are outside this slice. Whole-parent dependencies below are the
bounded #180 extension. Common inputs are staged through the normal
file-store/NAS path for each piece; arguments select the relevant data.

The returned parent job's `fan_out` has a dispatch cursor, child job IDs and
`results` keyed by original piece key. Each result names the accepted execution
and its output references. The parent succeeds only after every piece succeeds;
its final `output_refs`/`output_files` use `KEY/OUTPUT_NAME`. A failed piece
fails the parent. Infrastructure loss and planned interruption use existing
retry policy on that piece alone, keeping its membership. Late attempts cannot
replace accepted results. Parent cancellation stops its children and reports
outstanding cleanup. Persisted membership/results survive queue restart.

### Plain-command pieces

A plain adapter entry, with no extension, runs one command over many inputs with
`pieces:`. This replaces a submit-and-wait loop or one entry per input:

```yaml
entries:
  score:
    run: {command: [python, score.py]}
    needs: {cpu_cores: 2, host_memory_gb: 4}
    targets: [{os: linux}]
    inputs: {model.bin: weights/model.bin}   # every piece
    outputs: {score.json: results}
    pieces:
      - {key: slot-a, args: [--slot, a], inputs: {slot.yaml: slots/a.yaml}}
      - {key: slot-b, args: [--slot, b], inputs: {slot.yaml: slots/b.yaml}}
```

`myce run --entry score` is one submission. It returns one parent job; wait on
that parent once.

- **Arguments:** each piece runs the base command, then any CLI arguments, then
  the piece's `args`.
- **Inputs:** a piece's `inputs` reach only that piece, at their destination
  names. They are frozen, uploaded and keyed with the entry's other inputs.
- **Wire form:** they are stored files named `.myce-pieces/KEY/DEST`. A raw job
  spec may declare `fan_out: {pieces: [{key, args}]}` on a plain command and use
  that prefix itself.

At submission the queue creates one ordinary child job per piece. There is no
measured-batch planning. The usual scheduler places, retries and recovers each
child. Each child's `batch.parent` names the parent, and its `batch.pieces`
holds its one key.

- **Results:** the parent succeeds when every piece succeeds. `fan_out.results`
  is keyed by piece. The parent's outputs are `KEY/OUTPUT_NAME`, so
  `myce result PARENT --out DIR` returns one folder per key.
- **Stale attempts** cannot replace a piece's accepted result.
- **Failure:** a failed or cancelled piece does not stop the others. The parent
  fails once every piece has settled, and its reason names the failed keys.
  The accepted pieces stay in `fan_out.results`, and each child keeps its own
  outputs.
- **Cancel:** cancelling the parent cancels every unfinished piece, and
  `cancellation_scope` lists them all. Pausing the parent pauses its children.

Limits: 1 to 256 pieces, with unique lowercase keys. A piece input must not
overlap a common input or an output. Omit `max_concurrency` and `share_xpu`.
Plain pieces cannot be combined with `after:`, `workdir`,
kind/program, `workload` or `fan_out:`. Native entries keep `fan_out:`.

### Fixed warm pieces

Use `advanced: {warm_pieces: fixed}` when a main command can load a model
once and process a finite serial list. The queue places one parent
attempt and holds its CPU, accelerator and memory reservations for the
life of the group. Native sidecars stay with main. Each accepted result
appears under the original piece key in `fan_out.results`. The parent
can release the group at an item boundary when competing work wins the
same resources. A higher tier wins at the next boundary. A same-tier
contender wins only after the attempt has done at least one measured load
time of item work, so each reload is repaid by at least as much item time.

This adapter entry uses the [Python example](../clients/python/examples/warm_score.py)
as its main command. Include the script in the source snapshot and make
the [Python client](../clients/python/README.md) available in its environment.

```yaml
entries:
  score:
    run: {command: [python, warm_score.py]}
    needs: {cpu_cores: 2, host_memory_gb: 4}
    targets: [{os: darwin}, {os: linux}]
    advanced: {warm_pieces: fixed, portable: true}
    inputs: {model.json: weights/model.json}
    outputs: {score.json: results}
    pieces:
      - {key: slot-a, inputs: {input.json: slots/a.json}}
      - {key: slot-b, inputs: {input.json: slots/b.json}}
```

Submit with `myce run --entry score` and retain the parent ID. Main opens
`mycelium.warm_pieces.WarmPieces()` in its own process, initializes the
model, then calls `next()` until it returns `None` at completion or a
planned stop. Main exits when it receives `None`. Each item supplies
its key, arguments, absolute input paths and an output directory. Write
each declared output in that directory and call `success()` to verify and
accept it, or call `failure()` to record an item error and continue. The
worker retries a transient upload or report error. Either call returns
`False` when a stop, or a queue that stayed unreachable, left the item
unsettled. The queue reruns that item later, and the next `next()` returns
`None`. `success()` also returns `False` when the queue rejected the
outputs. That item is recorded as failed and `next()` continues. The
worker gives the helper descriptor to main. Main may deliberately pass
it to a descendant acting for the same job. Keep one caller at a time
on the stream. Sidecars receive no helper descriptor.

`myce result PARENT --out DIR` fetches the accepted `KEY/OUTPUT_NAME`
files, including a partial result. A failed item fails the parent after
the loop finishes. An interruption that requeues the parent starts at the
first unsettled key. Use repeatable operations for each key because a
worker can lose an item before accepting its receipt. With `resumable: true`
and file-store checkpoints, write a complete generation to
`item.checkpoint_dir` and call `checkpoint()` to publish it while main is
active. The worker retries a transient error and skips a generation it
already published for this item. `checkpoint()` returns `False` when the
save could not be published; keep working, since a later save can still
publish. The worker also tries to publish a complete final save before
acknowledging release and retries a transient publication error while the
attempt remains current. If the final save is invalid, the worker records
the reason and releases the attempt. The next attempt restores the last
accepted generation for the same unsettled item. File-store checkpoints
remain available when the worker's NAS is absent.
See [the checkpoint contract](files.md#resumable-jobs).

Fixed warm pieces require a worker that advertises support, synchronous
file-store outputs, and CPU or one accelerator device. Plain pieces' input
and key bounds apply. Omit job-level `after`, result-check wrappers,
NAS inputs or output delivery, ephemeral worker data, explicit
checkpoint policies, multi-device requests, programs and checks. Other
jobs can use the ordinary `after.piece` binding to consume a warm receipt.
The [warm pieces design](design-warm-jobs.md) describes the rollout stages.

#### Extension stages

An extension job takes the same opt-in. Declare `extension`, a `workload`
that describes **one** item, `fan_out.pieces` without `max_concurrency` or
`share_xpu`, and each item's stored inputs under `.myce-pieces/KEY/DEST`:

```yaml
name: stage-batch-1
project: research
class: production
submission_key: operation-42.stage.batch-1
extension: stage@1
workload: {input_shape: item-v1, units: 1}
advanced: {warm_pieces: fixed}
files:                              # common inputs, then one folder per key
  .myce-pieces/rec-001/audio.wav: {sha256: ..., size_bytes: ...}
  .myce-pieces/rec-002/audio.wav: {sha256: ..., size_bytes: ...}
outputs: {words.json: results}
fan_out:
  pieces:
    - {key: rec-001, args: [--language, en]}
    - {key: rec-002, args: [--language, en]}
```

The queue selects, qualifies and places the variant as for one ordinary
extension job, then runs the variant's main and sidecars once for every
item. Variant parity holds and the automatic qualification check are
unchanged; the check still runs the variant's one-shot `check` command.
The variant's main must use the helper loop when `MYCE_WARM_PIECES_FD`
is set, and may keep its one-shot behaviour otherwise. Item paths are
absolute, so main can run in `{extension}` or any other working directory.
Memory and duration evidence for a warm attempt is kept apart from the
variant's one-shot runs, so the first warm run is sized like new work.
Older workers hold the job with a `capability` reason.

#### Per-item dependencies

Each piece of a warm parent may declare its own `after`, with the ordinary
grammar, so a downstream stage can consume each upstream item as soon as it
is accepted. The local names land in that item's own folder:

```yaml
extension: naming@1
workload: {input_shape: item-v1, units: 1}
advanced: {warm_pieces: fixed}
outputs: {labels.json: results}
fan_out:
  pieces:
    - {key: rec-001, after: {job: UPSTREAM_JOB_ID, piece: rec-001, outputs: {segments.json: words.json}}}
    - {key: rec-002, after: {job: UPSTREAM_JOB_ID, piece: rec-002, outputs: {segments.json: words.json}}}
```

- The piece list is fixed at submission. Each producer must already exist
  in the same project and store its results in the file store. A piece may
  name a different producer, or a whole parent with `KEY/OUTPUT_NAME`
  outputs. Job-level `after` stays refused.
- `next()` returns the first unsettled item whose inputs are ready, in
  declaration order. Items therefore arrive in readiness order. The parent
  is placed once any item is ready, and a production start window starts
  then.
- An item receives exactly the files its `after.outputs` names, never the
  producer's other outputs. The worker stages them before the item starts
  and removes the item's folder, including its own stored inputs, once its
  receipt is accepted.
- If a producer ends without that output, only the bound item fails, with
  `upstream_failed` (or `result_expired`). A cancelled producer fails only
  its bound items with `upstream_cancelled`. The other items continue, and
  `fan_out.warm.dependencies` shows each binding's state. The producer's
  cancellation scope lists the warm parent under each bound piece.
- When no item is ready, `next()` blocks while the attempt keeps its
  reservation. It waits at most the attempt's own measured load time, and
  less if another job needs the resources. Then the attempt ends as a
  planned requeue, with no failure or loss charge, and runs again once an
  item is ready, paying one more load.
- Workers advertise `warm_pieces_dependencies_v1`. Older workers hold the job.

Submit one warm parent per stage per group of items. A downstream group is
submitted once its producers exist, so matching group boundaries across
stages keeps that order free.

## Observing parents and native children

Save the parent job ID returned by submission. For a keyed submission, bind that
ID using the exact `spec.project` and `spec.submission_key` echo in the Job reply
([identity contract](design-proposal.md#submission-identity-and-cancellation)).
Read the parent with authenticated `GET /api/jobs/{id}` (Go `GetJob`/`Wait`, Python
`get`/`wait`). Its top-level `fan_out.children` lists the native child job IDs
materialized so far; more can appear as dispatch proceeds. Fetch those jobs by ID.
Each child's top-level `batch.parent` is the parent job ID, and `batch.pieces`
identifies its original piece key. A child has its own job ID and no
`spec.submission_key`; the parent's key is not copied to children. Each piece
has one child, retried in place.

An assigned child's top-level `extension` reports the selected `name`, `version`
and frozen `digest`. This identifies the executable selection, not the parent:
many unrelated jobs can select the same extension. Use `fan_out.children` and
`batch.parent` for the relationship, and `fan_out.results` for accepted per-piece
executions and outputs. An unassigned logical parent may omit top-level
`extension` because selection occurs when a child is assigned.

GET `spec` is a redacted view, not the original submission. As documented in the
[status/Job view contract](status.md), GET retains payload
redaction while echoing project/key identity. It omits `spec.extension`,
`spec.extension_digest` and `spec.fan_out`, including the declaration's piece
arguments; observe top-level progress and child selection instead. Retain the
submitted declaration if you need arguments before dispatch. Use
`cancellation_scope.pieces` for every declared key, including undispatched keys;
`fan_out.children` lists only materialized pieces.

## Abort and wait for release

Cancel the parent once with `myce cancel PARENT` or
`myce cancel --project PROJECT --key KEY`. Both routes fence all declared pieces
and registered dependents, including blocked/ready consumers and retried pieces.
Valid future consumers of the retained cancelled parent are cancelled on admission.
Terminal results remain intact; cancellation adds durable exclusion metadata.

Read `GET /api/jobs/PARENT` (Python `client.get(parent_id)`) to observe
`cancellation.release`, or use `myce status PARENT`, which prints cancellation,
pieces and members. Wait until release is `confirmed` or `not_applicable`;
terminal job state alone does not establish release. `pending` covers all old
and current producer/consumer copies until exact cleanup. The logical parent
reports `confirmed` after attempted descendants settle even though its own
`release_confirmed` stays absent. Never-attempted cancelled members explicitly
report `not_applicable`, without manufacturing a physical release.

`cancellation_scope.pieces` includes each `key`, `materialized`, `accepted`,
optional `wave_id` (the piece's child job), `will_not_run`, aggregate `release`,
and registered dependent IDs in `dependents`. Its `members` lists all retained
piece/dependent jobs with
`job_id`, `state`, `will_not_run` and aggregate `release`. Empty lists are explicit.
Before abort, release only describes attempts so far; inspect `will_not_run`
for exclusion. No child cancellation loop is needed.

Scope survives restart and includes future registered consumers on later reads.
It enumerates retained records. When the source is unavailable, GET cannot
enumerate it and new dependencies are rejected. Artifact expiry does not erase retained scope or
settle custody. Keep parent identity and acknowledgement locally across outages.

## Declared model-call groups

Requests may still send `X-Myce-Fan-Out` (group key), `X-Myce-Input-Shape` and
`X-Myce-Work-Units`. A declared group runs one call per engine at a time; there
are no measured call curves or batch plans (MY-49), and the model catalog's
`measurement` field is accepted and ignored for the adjacent release. Requests
without the declaration keep their existing routing/caps, including
zero-as-unlimited. Model calls retain their existing ephemeral
request/retry/streaming semantics; this is not a durable workflow API.

## Start a consumer when one piece is accepted

Submit the producer first, then predeclare an ordinary next-stage job for each
known piece. The queue owns readiness even after the submitter exits:

```yaml
name: consume-first
project: research
submission_key: operation-42.consume.first
extension: summarizer@1
after:
  job: FULL_PRODUCER_JOB_ID
  piece: first
  outputs: {input.json: metrics.json}
```

`outputs` maps the consumer's local input name to the producer's declared output
name. The full parent ID, project, piece and output names are checked at submit.
One selected-piece edge is supported; it cannot be combined with `fan_out`, checks, programs
or a caller-selected working directory. Dependency inputs cannot collide
with other inputs or outputs, or mix stored-file and NAS input transports.

The wire state stays `queued`. `dependency.state` is `blocked` until acceptance,
then `ready`; `dependency` records the parent, piece, exact producing `execution`,
`ready_at`, and immutable `files` or NAS `inputs`. The submitted `spec.after`
remains unchanged. A piece is accepted after its complete output manifest is
verified. Availability means normal scheduling
eligibility; it reserves no resources. Consumers stage and verify the bound input
through the existing artifact transport before command execution.

The generated production start deadline and runnable wait age start at readiness.
Declare `start_window: 600s` on a production consumer job to give it a ten-minute
relative budget. Omission keeps the `150s` default; experiments omit it and have
no start deadline. The declaration also works on a selected adapter entry in
`.mycelium/adapter.yaml`. It accepts positive Go duration strings up to `1h`;
the cap bounds unavailable-worker and stuck-preparation detection. Qualified
capacity waiting pauses the budget, even for an explicit declaration; after
capacity recovers, assignment restores the full window. Longer budgets delay
stuck-start failure accordingly.
Explicit `start_by` remains absolute during waiting and unstarted retries; a
started infrastructure interruption renews its original-length recovery window.
`give_up_at` and `deadline` remain absolute. Accepted pieces
survive sibling failure; consumers of unaccepted pieces fail with structured
`diagnostic_code: upstream_failed`. Cancelling the parent is a pipeline abort,
including after gather: unfinished consumers stop, future consumers are cancelled,
and the cancellation acknowledgement stays `release: pending` until all exact
producer/consumer copies are released. Terminal results remain intact. Cancelling
one consumer has no reverse effect.

Producer gather still requires every producer piece and does not wait for
consumers. Save the consumer IDs if the application needs all downstream results.
Submission keys make an interrupted finite submission list safe to resume; they
do not make the pipeline atomic. Partial parent results and bound consumer inputs
use their existing artifact retention windows. A new binding to an expired result
returns HTTP 410 `result_expired`; an existing key still replays its original job.

## Start a consumer after every producer piece succeeds

Omit `after.piece` to wait for the whole fan-out parent. Map its gathered
`KEY/OUTPUT_NAME` names to explicit local inputs. Even when only one output is
mapped, every declared producer piece must succeed before the consumer is ready:

```yaml
name: reduce
project: research
run: {command: [sh, -c, 'cat first/input second/input > combined']}
needs: {platform: cpu, cpu_cores: 1, memory_gb: 0.1}
after:
  job: FULL_PRODUCER_JOB_ID
  outputs: {first/input: first/metrics.json, second/input: second/metrics.json}
outputs: {combined: results}
```

The consumer may itself declare `fan_out`:

```yaml
name: next-stage
project: research
class: production
advanced: {start_window: 600s}
extension: summarizer@1
workload: {input_shape: fixed-v1, units: 100}
after:
  job: FULL_PRODUCER_JOB_ID
  outputs: {first/input: first/metrics.json, second/input: second/metrics.json}
outputs: {summary.json: results}
fan_out:
  max_concurrency: 8
  pieces:
    - {key: first, args: [--input, first/input]}
    - {key: second, args: [--input, second/input]}
```

Inputs are explicit immutable common inputs, staged for each piece. Piece args
select the keyed paths; there is no implicit key substitution or input
filtering. Register subsequent consumers against
this stage's parent ID, then wait only on the final job. No caller-side gather wait
is needed. Membership and accepted bindings survive queue restart.

The logical consumer's generated deadline is recorded at readiness but does not
expire the parent while it waits for capacity, including before the first piece.
Each executing child inherits `start_window` and gets that full relative budget
from its own assignment, including later pieces. An explicit absolute `start_by` takes
precedence and is preserved by every child instead. If it expires before all
pieces are assigned, the tail never dispatches. Materialized children keep their
own startup/recovery windows and accepted commands may finish; the parent fails
after those children settle.
After a started child loses
its machine, recovery gets the original window length from loss detection;
unstarted retries keep their cutoff. Job GET shows `spec.start_window`, current
`spec.start_by`, and effective top-level `start_window` in nanoseconds. See
[production start deadline](jobs.md#production-start-deadline).

For this form `dependency.executions` records the exact accepted producing
execution for each mapped source key. `dependency.execution` is zero-valued;
it applies only to the selected-piece form. Parent failure fails a blocked
consumer with `upstream_failed` without an attempt. Cancellation propagates through
downstream parents, their children and ordinary consumers, and release includes
every exact attempt. Terminal results remain intact. Existing readiness clocks,
absolute deadlines, expiry and transport checks still apply.

Only one already submitted producer in the same project may be named.
Multiple-parent joins, forward references, dynamic piece creation, timed
accumulation and atomic graph submission remain out of scope.

### Ordinary producer outputs

An ordinary producer uses the same `after` binding. Omit `piece` and map its
declared output names directly, without a fan-out key prefix:

```yaml
after: {job: FULL_PRODUCER_JOB_ID, outputs: {input.json: result.json}}
```

The consumer waits for producer success and verified output acceptance, then
records the exact producer attempt in `dependency.execution`. Existing
readiness clocks, immutable input staging, replay, failure, retention and
transitive cancellation/release apply. As with a succeeded fan-out parent,
cancelling a succeeded producer stops its existing unfinished consumers but
keeps its successful outputs available to new consumers until expiry. Internal
pieces, check jobs and program jobs cannot be named as producers. Consumer
check/program/workdir restrictions remain unchanged.

Adapter entries declare this `after` field and submit with `myce run`. Rejections
retain the queue's typed code and reason in stderr and receipt
`refusal_code`/`refusal_reason`, including dependency field rules. The saved
intent remains recoverable; use a new key for changed intent. The submission
lock retains its inode for concurrent waiters, but clears its retired holder
text on exit; file existence alone never means another submitter holds it.
`myce spec check --resolve` validates the same existing producer and declared
output mapping before submission.

## Per-recording stage chains

For an ASR → separation → naming → render pipeline, submit a separate fan-out
parent for **each stage of each recording**. Naming can be a one-piece fan-out;
render is the ordinary sink. Submit stages in order using their returned parent
IDs, then wait only on render. Different recordings' chains can progress
independently.

A stage-wide fan-out across recordings cannot feed independent per-recording
downstream stages as each recording becomes ready: `after.piece` supports only an
ordinary sink, ordinary results cannot be upstream sources, and a whole-parent
edge waits for every recording in that parent. Keep the parent boundary at one
recording when you need per-recording progress.

This illustrative recipe uses two known chunks and extension-defined filenames,
arguments and workload shapes. Supply the actual extension recipes and immutable
ASR inputs for the recording; Mycelium does not discover chunks:

```python
project, recording = "research", "recording-1"

def stage(name, pieces, outputs, *, after=None, files=None):
    return client.submit({
        "name": f"{recording}-{name}", "project": project,
        "submission_key": f"operation-42.{recording}.{name}",
        "extension": f"{name}@1",
        "workload": {"input_shape": f"{name}-v1", "units": 1},
        "files": files or {}, "outputs": outputs,
        "fan_out": {"max_concurrency": 8, "pieces": pieces},
        **({"after": after} if after else {}),
    })

asr = stage("asr", [
    {"key": "a", "args": ["--input", "a.wav"]},
    {"key": "b", "args": ["--input", "b.wav"]},
], {"words.json": "results"}, files=recording_files)
separation = stage("separation", [
    {"key": "a", "args": ["--input", "a/input"]},
    {"key": "b", "args": ["--input", "b/input"]},
], {"segments.json": "results"}, after={"job": asr["id"], "outputs": {
    "a/input": "a/words.json", "b/input": "b/words.json"}})
naming = stage("naming", [
    {"key": "whole", "args": ["--input", "a.json", "--input", "b.json"]},
], {"labels.json": "results"}, after={"job": separation["id"], "outputs": {
    "a.json": "a/segments.json", "b.json": "b/segments.json"}})
render = client.submit({
    "name": f"{recording}-render", "project": project,
    "submission_key": f"operation-42.{recording}.render", "extension": "render@1",
    "after": {"job": naming["id"], "outputs": {"input.json": "whole/labels.json"}},
})
result = client.wait(render["id"])
```

Repeat those submissions with a distinct recording identity/key namespace for
each recording, registering every chain before waiting on the final sink IDs.

### Situational host exclusions

A raw job spec may set `excluded_machines: [worker-a]` for a hardware or locality
requirement. Names are worker machine IDs, just like `allowed_machines` (not host
aliases). Unlisted and future workers remain eligible subject to all other needs
and project policy. Empty means no exclusions. Submission rejects empty or
whitespace-padded names, retired machine names, and exclusions that exhaust a
job or project allow-list. Unknown names are retained, as with an allow-list;
workers may join later. `require_target: true` additionally refuses when no
compatible known target remains. `myce spec check --resolve` reports excluded
targets with `excluded_machines` reasons; queued reasons retain the exclusion
list. Use this optional constraint for a real requirement, not queue safety or
priority; Mycelium owns ordinary placement.

## Production leases

Queued production jobs are protected without a lease, including stages
submitted with `after:` that still wait on their upstream (#1374); that
protection ends when the stage runs, is cancelled or its upstream fails. A
project opens a lease only for production stages it cannot submit ahead, so
maintenance never breaks an in-flight pipeline (#1009):

```sh
myce fleet lease open --project P --key RUN --for 4h --platform cuda --memory-gb 24
myce fleet lease close --project P --key RUN
myce fleet lease list
```

Python: `client.open_production_lease(project, key, "4h", stages)`,
`client.close_production_lease(project, key)`, `client.production_leases()`.
HTTP: `POST /api/production-leases` (`project`, `key`, `ttl`, optional `stages`),
`DELETE /api/production-leases/PROJECT/KEY`, `GET /api/production-leases`.

Each stage carries the placement fields of a job (`needs`, `allowed_machines`,
`excluded_machines`); without stages the lease covers any host the project may
use. Reopening the same key renews it with a new expiry. The lease always ends
on its own; the project picks the duration. It grants no priority and reserves
no capacity. While it is open:

- `myce host drain` of an enabled host refuses with HTTP 409
  `production_work_open` when that host is the last enabled one able to start a
  lease stage or a queued production job (a stage waiting on `after:`
  included). `myce host status HOST` shows the
  same reason as `production_blocker`. `myce host disable` remains the explicit
  out-of-service action and is not refused.
- `myce fleet upgrade` leaves that host pending with admission open, as above.
