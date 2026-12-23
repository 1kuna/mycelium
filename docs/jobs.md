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
myce spec check --resolve --entry NAME
```

`--inspect-nas` adds whether each worker can see declared NAS inputs.

| Field | Default | Meaning |
|---|---|---|
| `name` | Required | Display name, not a key |
| `project` | Required | Project label |
| `priority` | `normal` | `urgent`, `normal` or `low` across projects within a class band. [Change a live job](scheduling.md#job-priority-and-owner-policy). |
| `class` | `experiment` | `production`, `interactive`, `deadline`, `experiment`, `ci`, `test`, `batch`, `rollout`, `eval`. |
| `deadline` | Required for `deadline` | RFC3339; orders work, not a timeout |
| `submission_key` | None | 1–128 of `[A-Za-z0-9._:-]`; the same spec under the same key is the same job |
| `run.command` | Required | Argument array; never a hidden shell |
| `run.env` | Empty | Extra environment variables |
| `needs.cpu_cores` | 1 | Threads the job gets; admission uses measured use when known |
| `needs.min_host_memory_gb`, `min_device_memory_gb`, `min_cpu_cores` | None | Hard minimums. A positive `min_device_memory_gb` requires that much total device memory and excludes CPU even on a mixed platform list. |
| `needs.memory_gb` | Auto | Total first-run device memory for GPU work, or RAM for CPU work |
| `needs.gpu.shardable` | `false` | The command can partition across the assigned cards when its model outgrows one card |
| `needs.platform` | `cpu` | `cuda`, `xpu`, `metal`, `any`, `{required: [...]}` or `{preferred: [...]}` |
| `needs.tools` | None | PATH executables the command needs |
| `needs.network` | `false` | Allow outbound network ([isolation](native-isolation.md)) |
| `environment` | None | Catalog name or `{backend, lock_file, python}` ([environments](environments.md)) |
| `placement` | Any machine that fits | Where the job may run ([placement](#placement)) |
| `inputs` | None | Files, shared data and models the job reads ([files](files.md#inputs)) |
| `outputs` | None | Files, folders or globs to return |
| `fan_out.pieces`, `after` | None | [Pieces](#plain-command-pieces) and [stages](#start-a-consumer-when-one-piece-is-accepted) |

Platforms are `cuda`, `xpu`, `metal`, `cpu` and `fake` (laptop tests). A
preference allows other platforms, so the command must support them.
For a registered extension, a job may narrow the allowed platforms and
raise the recipe's CPU, RAM, device memory and scratch space minimums.
Only the implementation can declare that it supports sharding.
Mycelium chooses the smallest card set that fits the model on one host.
A first run uses its declared device size, or one card's reachable capacity
when the size is unknown. Clean measurements let matching recipes and
fan-out siblings share cards. On a unified GPU, device and host needs add
in the same RAM pool.

For a large model, set the expected total device peak and the command's
sharding capability:

```yaml
needs:
  platform: xpu
  memory_gb: 48
  host_memory_gb: 8
  gpu: {shardable: true}
```

Read `MYCE_GPU_COUNT` in the command and use that many visible cards.
Plan for an even partition, including memory duplicated per card. A job
without sharding support still runs on a single card or unified GPU if
its memory fits. Memory stops require free RAM at or below the host
reserve. XPU attempts receive SIGTERM.


### Placement

Mycelium chooses the machine. Narrow its choice only for what the software
or its data requires, and say why:

```yaml
placement:
  targets: [{os: linux, arch: amd64, platform: cuda}]
  reasons: {targets: "architecture: custom CUDA kernels with no XPU, Metal or CPU build yet"}
```

| Field | Meaning |
|---|---|
| `targets` | Exact `{os, arch, platform}` alternatives |
| `machines` | Run only on these machines. One machine with a reason is a hard pin. |
| `exclude_machines` | Never run on these machines |
| `device` | Run on this device ID. With a reason it is a hard pin. |
| `reasons` | Why, keyed by the field it explains: `targets`, `machines`, `exclude_machines` or `device` |

The queue refuses any job that no machine could ever run.

### Replaced fields

Files that use the old names are refused with the exact replacement. `myce
spec rewrite FILE...` changes them in place and keeps comments.

| Old field | Write instead |
|---|---|
| `job_priority: LEVEL` | `priority: LEVEL` |
| `priority: production`, `deadline` or `experiment` | `class` with the same value |
| `targets` | `placement.targets` |
| `allowed_machines`, `excluded_machines` (also under `advanced`) | `placement.machines`, `placement.exclude_machines` |
| `needs.gpu.devices: [ID]` | `placement.device: ID` |
| `advanced.pin: {host: X, reason: WHY}` | `placement: {machines: [X], reasons: {machines: WHY}}` |
| `advanced.pin: {device: X, reason: WHY}` | `placement: {device: X, reasons: {device: WHY}}` |
| `advanced.pin: {target: OS/ARCH/PLATFORM, reason: WHY}` | `placement: {targets: [{os: OS, arch: ARCH, platform: PLATFORM}], reasons: {targets: WHY}}` |
| `requirement_reasons.host`, `excluded_machines`, `device`, `target` or `targets` | `placement.reasons.machines`, `exclude_machines`, `device` or `targets` |
| `require_target` | Delete it |
| `files.DEST` | `inputs.DEST`, same fields |
| `shared_inputs.NAME` | `inputs.NAME`, same fields. Add `shared: true` if it has only `sha256` and `size_bytes`. |
| `model_snapshots.NAME` | `inputs.NAME`, same fields |

### Advanced settings

Every other setting sits under `advanced:` and has a good default:

```yaml
name: train
project: example
class: experiment
run: {command: [python, train.py]}
needs: {platform: cuda}
advanced:
  resumable: true
  checkpoint: local_files
  wall_time: 6h
```

| Field | Default | Meaning |
|---|---|---|
| `resumable` | `false` | The command implements the [checkpoint contract](files.md#resumable-jobs) |
| `checkpoint` | Configured mode | `local_files` for the Python checkpoint helper |
| `wall_time` | Unlimited | Per-attempt limit (Go duration) |
| `allow_cpu_fallback` | `false` | GPU work may run on CPU with `MYCE_DEVICE=cpu` when no GPU fits. Incompatible with a device pin or device memory minimum. |
| `exclusive` | None | `device` keeps each attempt's whole card; otherwise measured single-card work may share. `exclusive_device: true` still means `device` for one release |
| `memory_limit_gb` | None | Hard host RAM cap |
| `start_window` / `start_by` | None | Production must start within this window, or by an absolute time |
| `give_up_at` | None | Expire if still queued at this time |
| `requirement_reasons` | None | Why a resource minimum or required backend exists. Placement reasons go in `placement.reasons`. |
| `resume_compatibility` | Same target | Targets whose checkpoints resume on each other |
| `preemptible` | `false` | Allow restarting from scratch to free room for higher-priority work or a scarce route |
| `isolation` | Credential protection for plain commands | `ci`, `sandboxed`, or `unsandboxed` with a reason ([native isolation](native-isolation.md)) |
| `worker_data` | Normal | `ephemeral`: remove the attempt's data after acceptance (Linux) |
| `disk` | Learned | Byte hints; `min_scratch_bytes` is a hard minimum |
| `keep_on_failure` | None | Files a failed attempt publishes |
| `logs` | `keep` | `none` discards stdout and stderr |

### What a job sees

Each attempt gets four sibling folders: `work/` (the working directory, with
the source and staged inputs; outputs and kept files are
read here), `tmp/` (`TMPDIR`, `TMP`, `TEMP`), `checkpoint/`
(`MYCE_CHECKPOINT_DIR`) and `scratch/` (`MYCE_SCRATCH_DIR`). Read them from the
environment. r6.77's scratch at `.scratch` inside the work folder under
`job-files/JOB/ATTEMPT` is gone; `./.scratch` now lands in `work/`.

The command also gets `MYCE_JOB_ID`, `MYCE_ATTEMPT`, `MYCE_DEVICE`,
`MYCE_PLATFORM`, `MYCE_GPU_COUNT`, `MYCE_MACHINE`, `MYCE_CPUS`,
`MYCE_PROGRESS_FILE`, thread defaults (`OMP_NUM_THREADS` and similar) and
`run.env`. It
does not inherit the worker's whole environment: only `PATH`, `HOME`, locale,
time zone, GPU runtime settings, and proxy and CA settings (any containing `@`
are dropped). `MYCE_TOKEN` is always removed. Pass anything else through
`run.env`. A plain job on a macOS worker's job account gets the attempt's
private temp directory as `HOME`, and `CFFIXED_USER_HOME` matches it so system
frameworks such as Vision can keep their per-user caches there.

## Plain-command pieces

For `myce submit job.yaml`, put the pieces under `fan_out`. Each piece
appends its arguments to the command.

```yaml
name: labels
project: example
submission_key: labels-run-1
run:
  command: [sh, -ec, 'printf "%s" "$1" > report.txt', task]
outputs: {report.txt: results}
fan_out:
  max_concurrency: 2
  pieces:
    - {key: red, args: [red]}
    - {key: green, args: [green]}
```

Repeat the same file and key to recover the parent ID. Give a new run a fresh key.

For `myce run --entry score`, put `pieces` directly on the adapter entry.
An entry also accepts per-piece input files.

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
failed keys. `myce wait --out DIR PARENT` waits once and verifies one folder
per key on success. Cancelling or pausing the parent covers every unfinished
piece. Use 1–256 pieces with unique lowercase keys. A fan-out consumer can
depend on a whole producer by omitting `after.piece`.

## Start a consumer when one piece is accepted

Submit the producer, then each later stage in the same project with `after:`.
When a dependent stage is waiting before the producer gets a grant, a
worker with room can cache the outputs locally. For a whole fan-out, only
pieces named by the output mapping receive that request. The queue still publishes
the files and weighs saved transfer time against other eligible workers’
predicted finish times. Ephemeral jobs use private staging.
Use the full producer job ID. The queue starts a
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
(`blocked`, then `ready`). A failed producer fails waiting consumers
(`upstream_failed`). Cancelling the producer cancels waiting consumers
(`upstream_cancelled`). Expired producer outputs give `result_expired`.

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
returns once the queue confirms each attempt released its machine (the
reply's `release` is `confirmed` or `not_applicable`); exit 75 means release
was still pending at the deadline. Accepted results stay intact. A job reply's
`release_confirmed: true` proves the current attempt released; it replaces
r6.77's `execution_release`. r6.77's `storage_attempts` has no successor:
Mycelium learns disk use, and `advanced.disk` takes hints.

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

## Production start deadline

Production that sets `start_window` or `start_by` must start within it.
Without either, production has no start deadline. Waiting for a parent (`after:`), a pause, or an active
shared GPU environment build before the grant doesn't use the relative
window. The window also pauses while waiting for busy capacity or for a
host or card an operator turned off, including a withdrawn offer's release.
An operator withdrawal pauses the window for up to one hour.
A host or card that returns sooner gives the release a fresh window, and
one that returns later does not. `start_by` and
`give_up_at` always apply, paused or not. A job that can't start in time fails visibly rather
than waiting silently. Infrastructure interruptions requeue production at most
twice; its own command failures and out-of-memory exits don't retry.

After an accelerator driver fault is recorded against an attempt, the job
can retry on accelerators on other eligible hosts. The recorded host stays
excluded from accelerator placement for that job. Healthy cards on that host
can still run other jobs. The quarantined device needs its own clearance.

After a staging failure on one host, that host cools down for the job
(`host_cooldown`, recorded in `host_avoidance`). Another eligible host can
take it meanwhile, and after repeated stops placement prefers a ready
alternative.

## Production stages and drains

Queued production jobs, including stages waiting on `after:`, are protected
from drains and upgrades: a planned drain keeps at least one host able to start
each one. Submit later stages up front with `after:`. The removed lease command
and routes receive generic unknown-command or unknown-route errors.

## Logs, ledger and waiting

`myce logs JOB [--follow]` prints output. `myce wait JOB...` follows up to 256
jobs through queue stalls and restarts. It exits 0 on success, 1 on failure
or cancellation, 2 on a usage or API error, 3 on `--timeout` and 4 on
interruption. A timeout or interruption leaves the jobs running. Resume the
wait with the same IDs. `myce status JOB --history` prints retained execution
history as JSON.

## Containers

Managed Docker was retired ([MY-49](DECISIONS.md#my-49)); `run.docker*` fields
receive the generic unknown-field error. Run the software natively with a
locked environment and [native sidecars](services.md).
