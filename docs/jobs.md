# Jobs

Run `myce run -- CMD` for one installed command. For project work, start with
[an adapter entry](adapter.md). This page is the job reference: commands, spec
fields, pieces, stages and control.

## One-line commands

```sh
myce run -- echo hello
myce run --gpu cuda --project demo -- python task.py
myce run --cpu 2 --detach -- python task.py
```

Arguments pass literally; use `sh -c '...'` for shell syntax. Defaults: CPU,
one core, project `default`, class `experiment`, not resumable. Mycelium
learns memory from measured runs. Use `--gpu cuda|xpu|metal` to select a
backend and `--name`, `--class` and `--deadline RFC3339` to label and
schedule the work.

Status goes to stderr and logs to stdout. The command's exit code is passed
through; other failures exit 1. Ctrl-C detaches (exit 126) and prints the job
ID and key; the job keeps running. Rerun with the same `--key` to reattach.
`--detach` prints only the job ID. Stop work with `myce cancel --wait JOB_ID`.

Installed machines read their own credentials. `--config` picks another
installation; `MYCE_QUEUE` plus `MYCE_TOKEN` select a queue directly (as in
`myce dev`). Two submissions from one checkout run one at a time; the second
waits up to 30 minutes, then exits 75 with `submission_busy`.

## Batch YAML

`myce submit job.yaml` takes one YAML document (at most 1 MiB, unknown fields
refused) and prints the job ID. `myce spec check job.yaml` validates offline;
`--resolve` asks the queue, read-only, which targets could run it and names
each missing input, path or tool with the side that must fix it:

```sh
myce spec check --resolve --files-from ./inputs job.yaml
myce spec check --resolve --entry NAME .mycelium/adapter.yaml
```

`--inspect-nas` adds whether each worker can see declared NAS inputs.

| Field | Default | Meaning |
|---|---|---|
| `name` | Required | Display name, not a key |
| `project` | Required | Project label |
| `priority` / `class` | `experiment` | `production`, `deadline`, `experiment`, `ci`, `test`, `batch`, `rollout`, `eval` |
| `deadline` | Required for `deadline` | RFC3339; orders work, not a timeout |
| `submission_key` | None | 1–128 of `[A-Za-z0-9._:-]`; the same spec under the same key is the same job |
| `run.command` | Required | Argument array; never a hidden shell |
| `run.env` | Empty | Extra environment variables |
| `needs.cpu_cores` | 1 | Threads the job gets; admission uses measured use when known |
| `needs.min_host_memory_gb`, `min_device_memory_gb`, `min_cpu_cores` | None | Hard minimums |
| `needs.platform` | `cpu` | `cuda`, `xpu`, `metal`, `any`, `{required: [...]}` or `{preferred: [...]}` |
| `needs.tools` | None | PATH executables the command needs |
| `needs.network` | `false` | Allow outbound network ([isolation](native-isolation.md)) |
| `environment` | None | Catalog name or `{backend, lock_file, python}` ([environments](environments.md)) |
| `targets` | Any | Exact `{os, arch, platform}` alternatives |
| `inputs`, `shared_inputs`, `model_snapshots` | None | Files the job reads ([files](files.md)) |
| `outputs` | None | Files, folders or globs to return |
| `pieces`, `after` | None | [Pieces](#plain-command-pieces) and [stages](#start-a-consumer-when-one-piece-is-accepted) |

Platforms are `cuda`, `xpu`, `metal`, `cpu` and `fake` (laptop tests). A
preference allows other platforms, so the command must support them.
On measured-memory routes, a first run starts at its minimum. Mycelium
learns the memory it needs from measured attempts.

### Advanced settings

Every other setting sits under `advanced:` and has a good default:

```yaml
name: train
project: example
priority: experiment
run: {command: [python, train.py]}
needs: {platform: cuda}
advanced:
  resumable: true
  wall_time: 6h
```

| Field | Default | Meaning |
|---|---|---|
| `resumable` | `false` | The command implements the [checkpoint contract](files.md#resumable-jobs) |
| `checkpoint` | Configured mode | `local_files` for the Python checkpoint helper |
| `wall_time` | Unlimited | Per-attempt limit (Go duration) |
| `allow_cpu_fallback` | `false` | GPU work may run on CPU when no GPU fits; it gets `MYCE_DEVICE=cpu` |
| `exclusive_device` | `false` | Keep a whole card; otherwise measured single-card work may share |
| `memory_limit_gb` | None | Hard host RAM cap |
| `start_window` / `start_by` | Production: 150 s | Production must start within this (at most 1 h), or by an absolute time |
| `give_up_at` | None | Expire if still queued at this time |
| `require_target` | `false` | Refuse submission unless a qualified target could ever fit it |
| `allowed_machines`, `excluded_machines` | Any | Machine-name lists, for real hardware requirements only |
| `requirement_reasons` | None | Why a minimum or restriction exists |
| `resume_compatibility` | Same target | Targets whose checkpoints resume on each other |
| `preemptible` | `false` | A non-resumable experiment that may restart from scratch to free a scarce host |
| `isolation` | Unsandboxed | `ci` or `sandboxed` ([native isolation](native-isolation.md)) |
| `worker_data` | Normal | `ephemeral`: remove the attempt's data after acceptance (Linux) |
| `portable` | `false` | The payload runs on every target its lock covers |
| `disk` | Learned | Byte hints; `min_scratch_bytes` is a hard minimum |
| `keep_on_failure` | None | Files a failed attempt publishes |
| `logs` | `keep` | `none` discards stdout and stderr |

### What a job sees

The command runs in a private attempt folder. It gets `MYCE_JOB_ID`,
`MYCE_ATTEMPT`, `MYCE_CHECKPOINT_DIR`, `MYCE_DEVICE`, `MYCE_PLATFORM`,
`MYCE_GPU_COUNT`, `MYCE_MACHINE`, `MYCE_CPUS` and thread defaults
(`OMP_NUM_THREADS` and similar), `TMPDIR` in its scratch, and `run.env`. It
does not inherit the worker's whole environment: only `PATH`, `HOME`, locale,
time zone, GPU runtime settings, and proxy and CA settings (any containing `@`
are dropped). `MYCE_TOKEN` is always removed. Pass anything else through
`run.env`.

## Plain-command pieces

`pieces:` runs one command over many inputs in one submission:

```yaml
entries:
  score:
    run: {command: [python, score.py]}
    inputs: {model.bin: weights/model.bin}   # every piece
    outputs: {score.json: results}
    pieces:
      - {key: slot-a, args: [--slot, a], inputs: {slot.yaml: slots/a.yaml}}
      - {key: slot-b, args: [--slot, b], inputs: {slot.yaml: slots/b.yaml}}
```

Each piece runs the base command, then CLI arguments, then its `args`; its
`inputs` reach only that piece. The queue makes one child job per piece and
places, retries and recovers each. The parent succeeds when every piece
does; a failed piece doesn't stop the others, and the parent's reason names
failed keys. `myce result PARENT --out DIR` returns one folder per key.
Cancelling or pausing the parent covers every unfinished piece. Limits: 1–256
pieces with unique lowercase keys; not combined with `after:` or `workdir`.

## Start a consumer when one piece is accepted

Submit the producer, then each later stage with `after:`. The queue starts a
stage when its inputs are accepted, even after the submitter exits:

```yaml
name: consume-first
project: research
extension: summarizer@1
after:
  job: FULL_PRODUCER_JOB_ID
  piece: first
  outputs: {input.json: metrics.json}
```

`outputs` maps the consumer's input name to the producer's output name. Omit
`piece` to wait for every piece and map `KEY/OUTPUT` names; for an ordinary
producer, map its output names directly. Status shows `dependency.state`
(`blocked`, then `ready`). A failed or cancelled producer cancels its
dependents (`upstream_cancelled`); expired producer outputs give
`result_expired`.

## Keyed submission and cancellation

Store the key and the identical spec before the first request; after a lost
reply, send it again and get the same job. A changed spec under the same key
is refused (HTTP 409). Cancel by ID or by project and key:

```sh
myce cancel --wait JOB_ID
myce cancel --wait --project PROJECT --key KEY
```

`POST /api/jobs`, `POST /api/jobs/ID/cancel` and `POST /api/jobs/cancel`
(`{project, submission_key}`) are the HTTP forms.

## Abort and wait for release

Cancelling a parent fences all its pieces and registered dependents. `--wait`
returns once the queue confirms each attempt released its machine
(`execution_release: confirmed` or `not_applicable`); exit 75 means release
was still pending at the deadline. Accepted results stay intact.

## Pause queued work

```sh
myce pause JOB --reason "review new inputs" [--until 2026-12-01T15:00:00Z]
myce resume JOB
myce pause JOB --yield --project NAME --reason TEXT   # a running job, through a save
```

A paused job keeps its ID, key, inputs and queue age, and is left out of
scheduling. A production start window is suspended while paused. A yield
stops a running job through the normal save path and waits for its exact
release; non-resumable work needs `--confirm-restart`. Pausing a parent pauses
its pieces. HTTP: `POST /api/jobs/JOB/pause` and `/resume` with
`{"if_revision": N}` from the job's `pause_revision`. Python:
`client.pause(job_id, project=..., reason=..., yield_=True)` and
`client.resume(job_id)`.

The same resume command and route reopen settled, infrastructure-failed jobs
with a retained checkpoint and exact evidence that main and sidecars never
started. The next attempt uses the selected generation. Command failures
remain terminal.

### Fenced job control

Automation adds a positive `control_generation` to the same pause and resume
routes; require `fenced_job_control` in `queue_capabilities`:

- `POST /api/jobs/JOB/pause` with `project`, `reason`, `if_attempt`,
  `control_generation` and optional `if_revision`. A fenced pause may replace
  a direct hold's reason; it takes no `until` and can't yield.
- `POST /api/jobs/JOB/resume` with `control_generation` and an explicit
  `if_revision` (the current `pause_revision`; send 0 when the job shows
  none). On runnable work it only seals the generation.

Fenced writes take the exact job ID, not a prefix.

Use rising generations per job; a pause and its resume may share one, and a
verbatim retry of the last write succeeds without a second change. A stale
generation returns 409 `job_control_generation_conflict`, a stale revision 409
`job_pause_revision_conflict`, a cancelled job 409 `job_control_cancelled`.
After a lost reply, read `GET /api/jobs/JOB` for `control`, `pause_revision`
and state before sending a new intent. A previous-release queue takes these
bodies only at `/api/jobs/JOB/control/pause` and `/control/resume`; this
release still serves those paths, and `/api/jobs/control/cancel-by-key`, for
its callers.

## Production start deadline

Production must start within `start_window` (default 150 s, at most 1 h) or
by `start_by`. Waiting for a parent (`after:`) or a pause doesn't use the
window; a job that can't start in time fails visibly rather than waiting
silently. Infrastructure interruptions requeue production at most twice; its
own command failures and out-of-memory exits don't retry.

After a driver fault or staging failure on one host, that host cools down for
the job (`host_cooldown`, recorded in `host_avoidance`); another eligible host
can take it meanwhile, and after repeated stops placement prefers a ready
alternative. A quarantined device still needs its own clearance.

## Production stages and drains

Queued production jobs, including stages waiting on `after:`, are protected
from drains and upgrades: a planned drain keeps at least one host able to start
each one. Submit later stages up front with `after:`. Production leases were
removed (MY-69); `myce fleet lease` and the lease routes return
`production_lease_removed`.

## Logs, ledger and waiting

`myce logs JOB [--follow]` prints output. `myce wait JOB...` follows up to 256
jobs and exits 0 on success; `--timeout` bounds watching, not the job. Calls
have no fixed request timeout and fail with `queue_stalled` only when the
queue stops making progress; reads, and submissions with the same key, are
safe to repeat. `myce ledger JOB` prints the job's execution history as JSON.

## Containers

Managed Docker was retired ([MY-49](DECISIONS.md#my-49)); `run.docker*` fields
are refused with `job_docker_retired`. Run the software natively with a locked
environment and [native sidecars](services.md).
