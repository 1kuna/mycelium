# Jobs

Run `myce run -- CMD` from your usual folder in a Git checkout. The job gets
the project from the root, including uncommitted edits to tracked files and
untracked files Git does not ignore. Outside Git, named files and local
Python imports can go along. With no local files, the command runs in an empty directory.
For reusable work with outputs, start with [an adapter entry](adapter.md). This page is the job reference: commands, spec
fields, pieces, stages and control.

An ordinary checkout run can include files the command names even when Git
ignores them. Named files outside the checkout are staged in the project root
and their arguments are rewritten. To send a file a script opens indirectly,
use `--input PATH` or `--input DEST=PATH`. See [tracked-only rules](adapter.md#send-only-tracked-files)
for stricter snapshots. Production entries need committed source.

The original Git history and refs stay on the caller. If test selection
compares with a ref such as `origin/main`, select the tests in the checkout
and send the resulting test command.

## One-line commands

```sh
myce run --portable=false -- uname -sm
myce run --cpu 2 --detach -- ./scripts/task.sh
myce run --gpu cuda --project demo -- python task.py
myce run -- python try.py --seed {} --out out/{}.json ::: 1 2 3
```

The last line runs the command once per value. Local files the command names
are sent with it, and the files it writes come back.
Without `{}`, each value goes at the end of the command. A quoted value can
stand for several arguments when it replaces a standalone `{}` and does
not name a local file. Trials share an upload and can run independently.

Inside a checkout, `--portable=false` runs a quick check in an empty directory,
as in the first line. Without it the command sends the whole project first.

Arguments pass literally; use `sh -c '...'` for shell syntax. Defaults: CPU,
one core, project `default`, class `experiment`, not resumable. Mycelium
learns memory from measured runs. Use `--gpu cuda|xpu|metal` to select a
backend and `--name`, `--class` and `--deadline RFC3339` to label and
schedule the work.

In a checkout, `myce run -- CMD` waits and prints a compact outcome. Use
`--wait` to stream logs to stdout and status to stderr. Mycelium returns
the command's exit code when available, 1 for other job failures or
cancellations, and 125 for wait or result retrieval errors. Ctrl-C detaches
(exit 126) and prints the job ID and key. The job keeps running. Rerun with
the same `--key` to reattach.
`--detach` prints only the job ID. Stop work with `myce cancel --wait JOB_ID`.

Installed machines read their own credentials. `--config` picks another
installation; `MYCE_QUEUE` plus `MYCE_TOKEN` select a queue directly (as in
`myce dev`). Two submissions from one checkout run one at a time; the second
waits up to 30 minutes, then exits 75 with `submission_busy`.

### Check a command on other platforms

`myce run --resolve -- ./program` checks an existing binary against worker
OS and architecture. To build on each target, supply matching native source
such as `program.c`, `program.cu`, `program.sycl.cpp` or `program.metal.mm`
and preview the same command to see the inferred build and required tools.
For interpreted scripts, use an executable file with a shebang such as
`#!/usr/bin/env python3` to run with the project's locked interpreter.

When it is safe to repeat the command on multiple targets, qualify against
known-good output:

```sh
myce run --qualify --reference result.txt=../expected.txt --summary --out ../accepted -- ./program
```

Omit `--out` for trials alone. See the [Python equivalent](../clients/python/README.md#run-a-portable-command).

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
| `job_priority` | `normal` | `urgent`, `normal` or `low` across projects within a class band. [Change a live job](scheduling.md#job-priority-and-owner-policy). |
| `class` | `experiment` | `production`, `interactive`, `deadline`, `experiment`, `ci`, `test`, `batch`, `rollout`, `eval`. What kind of work it is. The band comes first, then `job_priority` ([how they combine](scheduling.md#job-priority-and-owner-policy)). |
| `deadline` | Required for `deadline` | RFC3339; orders work, not a timeout |
| `submission_key` | None | 1–128 of `[A-Za-z0-9._:-]`; the same spec under the same key is the same job |
| `run.command` | Required | Argument array; never a hidden shell |
| `run.env` | Empty | Extra environment variables |
| `needs.cpu_cores` | 1 charged | Threads the job is told to run. Omitted, an experiment is told its charge plus a share of the cores its machine has spare. Admission uses measured use when known |
| `needs.min_host_memory_gb`, `min_device_memory_gb`, `min_cpu_cores` | None | Hard minimums. A positive `min_device_memory_gb` requires that much total device memory and excludes CPU even on a mixed platform list. |
| `needs.memory_gb` | Auto | Total first-run device memory for GPU work, or RAM for CPU work |
| `needs.gpu.shardable` | `false` | The command can partition across the assigned cards when its model outgrows one card |
| `needs.platform` | `cpu` | `cuda`, `xpu`, `metal`, `any`, `{required: [...]}` or `{preferred: [...]}` |
| `needs.tools` | None | PATH executables the command needs |
| `needs.network` | `false` | Allow outbound network ([isolation](native-isolation.md)) |
| `environment` | None | Catalog name or `{backend, lock_file, python}` ([environments](environments.md)) |
| `targets` | Any | Exact `{os, arch, platform}` alternatives |
| `inputs`, `shared_inputs`, `model_snapshots` | None | Files the job reads ([files](files.md)) |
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
  wall_time: 6h
```

| Field | Default | Meaning |
|---|---|---|
| `resumable` | `false` | The command implements the [checkpoint contract](files.md#resumable-jobs) |
| `checkpoint` | Configured mode | `local_files` for the Python checkpoint helper |
| `wall_time` | Unlimited | Per-attempt limit (Go duration), without the time other work kept it from a processor |
| `allow_cpu_fallback` | `false` | GPU work may run on CPU with `MYCE_DEVICE=cpu` when no GPU fits. Incompatible with a device pin or device memory minimum. |
| `exclusive` | None | `device` keeps each attempt's whole card; otherwise measured single-card work may share. `exclusive_device: true` still means `device` for one release |
| `memory_limit_gb` | None | Hard host RAM cap |
| `start_window` / `start_by` | None | Production must start within this window, or by an absolute time |
| `give_up_at` | None | Expire if still queued at this time |
| `require_target` | `false` | Retained for submission identity. Does not control placement. |
| `pin` | None | `{host \| device \| target: X, reason: "reproduce a test failure"}` |
| `requirement_reasons` | None | Why a resource minimum or required backend exists |
| `resume_compatibility` | Same target | Targets whose checkpoints resume on each other |
| `preemptible` | `false` | Allow restarting from scratch to free room for higher-priority work or a scarce route |
| `isolation` | Credential protection for plain commands | `ci`, `sandboxed`, or `unsandboxed` with a reason ([native isolation](native-isolation.md)) |
| `worker_data` | Normal | `ephemeral`: remove the attempt's data after acceptance (Linux) |
| `disk` | Learned | Byte hints; `min_scratch_bytes` is a hard minimum |
| `keep_on_failure` | None | Files a failed attempt publishes |
| `logs` | `keep` | `none` discards stdout and stderr and still reports the exit code and cause |

With `logs: none`, Mycelium skips silence-based stall warnings. The
setting applies to each piece and to all stages when set on a pipeline.
Files the command writes, including its declared outputs and logs kept by
an external container engine, follow their own storage rules.

### What a job sees

Each attempt gets four sibling folders: `work/` (the working directory, with
the source and staged inputs; outputs and kept files are
read here), `tmp/` (`TMPDIR`, `TMP`, `TEMP`), `checkpoint/`
(`MYCE_CHECKPOINT_DIR`) and `scratch/` (`MYCE_SCRATCH_DIR`). Read them from the
environment.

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
Production that asks for a result made in a [rebuilt form](scheduling.md#historical-gpu-translation)
or a trial gets `result_rebuilt`: run the producer again with `--platform` and a
new key, and submit `after` that job. Of a fan-out, only the pieces it takes
files from matter.

## Keyed submission and cancellation

Store the key and the identical spec before the first request; after a lost
reply, send it again and get the same job. A changed spec under the same key
is refused (HTTP 409). Cancel by ID or by project and key:

```sh
myce cancel --wait JOB_ID
myce cancel JOB_ID --project PROJECT
myce cancel --wait --project PROJECT --key KEY
```

For a job ID, the CLI uses the current checkout's project unless you pass
`--project`. If you pass several IDs, it checks all of their projects before
sending a cancellation. It prints one JSON acknowledgement per cancelled job.

`POST /api/jobs`, `POST /api/jobs/ID/cancel` and `POST /api/jobs/cancel`
(`{project, submission_key}`) are the HTTP forms. Add `?project=PROJECT` to the
ID route for the queue to verify the project before cancelling.

## Abort and wait for release

Cancelling a parent fences all its pieces and registered dependents. `--wait`
returns once the queue confirms each attempt released its machine (the
reply's `release` is `confirmed` or `not_applicable`); exit 75 means release
was still pending at the deadline. Accepted results stay intact. A job reply's
`release_confirmed: true` proves the current attempt released.

## Pause queued work

```sh
myce pause JOB --reason "review new inputs" [--until 2026-12-01T15:00:00Z]
myce resume JOB
myce pause JOB --yield --project NAME --reason TEXT   # a running job, through a save
```

Use `--project NAME` for any pause outside the job's checkout.

A paused job keeps its ID, key, inputs and queue age, and is left out of
scheduling. A production start window is suspended while paused. A yield
stops a running job through the normal save path and waits for its exact
release; non-resumable work needs `--confirm-restart`. Run `myce pause` again
to change the reason or end time without resuming. A piece that resumes under
a paused parent still waits and shows the parent's hold. For
`POST /api/jobs/JOB/pause` or `/resume`, use the job's `pause_revision` as
`if_revision` to guard against changes since you read it. If the reply is
lost, reread the job before sending another request. Python:
`client.pause(job_id, project=..., reason=..., yield_=True)` and
`client.resume(job_id)`.

The same resume command and route reopen settled, infrastructure-failed jobs
with a retained checkpoint and exact evidence that main and sidecars never
started. The next attempt uses the selected generation. Command failures
remain terminal.

## Production start deadline

Production that sets `start_window` or `start_by` must start within it.
Without either, production has no start deadline. Waiting for a parent (`after:`), a pause, or for
Mycelium to prepare the job's environment before the grant doesn't use the
relative window, whether that environment waits for room, is being built or
waits to be tried again. Nor does the setup of a grant that still installs its
environment or repeats its extension's check. The window also pauses while waiting for busy
capacity, for disk room, or for a host or card an operator turned off, including a withdrawn offer's release.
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

## Production stages and drains

Queued production jobs, including stages waiting on `after:`, are protected
from drains and upgrades: a planned drain keeps at least one host able to start
each one. Submit later stages up front with `after:`.

## Logs, ledger and waiting

`myce logs JOB [--follow]` prints what the job printed, unchanged. When the job
ran more than once, an `[attempt N]` line comes where the next attempt begins.
`myce wait JOB...` follows the named jobs through queue stalls and restarts.
It sends queue requests of up to 256 IDs each. It exits 0 on success, 1 on failure
or cancellation, 2 on a usage or API error, 3 on `--timeout`, 4 on
interruption and 5 for a hold you need to fix or when only
[stalled jobs](status.md#stalled-or-slow) remain. A timeout or interruption leaves the jobs running. Resume the
wait with the same IDs. `myce status JOB --history` prints retained execution
history as JSON.

Use `--summary` for totals across jobs. Use `--out DIR` to fetch verified
outputs from successful jobs in the batch. One job writes into `DIR`; a batch
uses `DIR/JOB_ID/`, with another level for piece keys on a fan-out.
Use a [completion receiver](adapter.md#completion-notification) when a
separate orchestrator needs one wake per finished parent.

A command ended by a signal has no command exit code. The reason names its
signal. Private or production failures report the cause and any exit code
without a log excerpt. Use `myce logs JOB_ID` if logs were retained.
Running attempts retain up to 256 MiB of recent output, with notices for
truncated output or capture gaps. Retrieve published failure files with
[`myce result JOB_ID --attempt N --out DIR`](files.md#keep-files-from-a-failed-attempt).
After fixing a command failure, use a fresh key to run it again.

## Containers

Mycelium doesn't run container images. Run the software natively with a
locked environment and [native sidecars](services.md).
