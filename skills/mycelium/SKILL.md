---
name: mycelium
description: "Use for fleet compute and Mycelium jobs: make work portable across machines, submit, save progress, wait for completion, inspect holds, fetch results, or pause and resume work."
---

# Mycelium

Mycelium is one job queue over a mixed fleet: Linux and macOS, arm64 and
amd64, with CUDA, Intel XPU, Apple Metal and plain CPU. You say what a job
needs; Mycelium picks a machine that fits, runs the command there, and hands
back verified output files. It creates no work of its own: you keep it full
(MY-52), and every restriction your job carries leaves machines idle (MY-26).

Use the installed `myce` CLI or Python `Client.from_installed()`. If `myce` is
missing, start with [setup](setup-project.md#find-the-installed-cli).
`myce COMMAND --help` lists each command's options. `myce dev -- COMMAND`
runs the real queue and worker on a laptop with one fake GPU per worker.

## 1. Submit

One-off command, files back:

```sh
myce run --out accepted --output result.txt -- sh -c 'uname -sm > result.txt'
```

Reusable entry, from a committed Git project:

```sh
myce init --entry report --output report.json -- python scripts/report.py
myce run --entry report --out accepted
```

- `myce init` writes `.mycelium/adapter.yaml` and picks up a `uv.lock` or
  `pixi.lock`. The entry sends committed `HEAD`. Ignore
  `.mycelium/receipts/` and your output folder; other untracked files refuse
  the run.
- Use `myce extension init FOLDER` to scaffold a version 1 extension for the
  local OS and architecture. Set the app command, check and outputs in
  `extension.yaml`, then run `myce extension check` on the target worker.
- Jobs write results as relative files in their directory and declare them
  as outputs. `--out DIR` waits, downloads each one and checks its size and
  SHA-256.
- Use `myce run --class CLASS -- COMMAND` to set the class for an inline
  command.
- Recover an unconfirmed submission by repeating the original command and
  key, including any `--supersedes` value in the receipt. To run again after
  a job fails, use `--key NEW --supersedes FAILED_JOB_ID` with the original
  entry and inputs, applying any needed fix. Keep that new key for retries
  of the submission itself.
- Without `--wait` or `--out`, an entry returns at once with a JSON receipt
  naming its `job_id`. For an inline command, `--detach` prints the job ID.
- Use `--class` (default `experiment`) and, for a real deadline,
  `--deadline RFC3339`.
- Leave sizes out. Mycelium learns memory and cores from each job's own
  runs. On measured-memory routes a first run starts at its minimum.
  A retained RAM peak sets a floor for later attempts on the same platform.
  On unified CUDA, comparable completed work also sets a floor for new
  production jobs.
  Unified CUDA retries can share when their own measured peak and the other
  attempts' outstanding memory commitments fit the live pool. A first run
  without a comparable measurement can share where the worker's immediate
  pressure stop has been measured and qualified. Other unified CUDA first
  runs and macOS jobs sized at the floor can need exclusive memory custody.
  Declare a minimum only when it is a hard requirement.
- Submit everything you know about now: `pieces:` for many items of one
  command, `after:` for later stages.

[Runnable examples](references/quickstart.md) go from one command to an
entry and Python. [Submit](references/submit.md) covers environments, inputs,
models, isolation, pieces and `myce submit FILE`.

## 2. Run anywhere

A job runs on every machine its `needs`, environment and targets allow.

- **CPU work:** omit `targets` and keep the default `cpu` platform.
- **Accelerators:** accept every backend the code supports
  (`needs: {platform: any}`) and read the device from `MYCE_DEVICE`
  (`cuda:0`, `xpu:0`, `mps` or `cpu`).
- **Environment:** lock for linux x86_64, linux aarch64 and darwin arm64 in
  `uv.lock` or `pixi.lock`. Use relative paths and portable tools.
- **Command tools:** list executable names in the entry's `needs.tools` and
  point `environment.lock_file` at the committed lock that supplies them.
  Run the entry in `myce dev`. If a wrapper checks prerequisites, report each
  missing executable on stderr and exit 127 before starting work.

Jobs must not start containers, so run the work natively with a locked environment, which Mycelium measures and protects.
  For Python jobs that build native extensions at runtime, declare the
  `uv.lock` or pinned `requirements.txt` as the job environment and run
  `python` from its PATH. Mycelium prepares CPython with `Python.h`. A venv
  built from the worker's system Python depends on the host's headers.

For an inline command, put Mycelium flags before `--` and command arguments
after it. `myce run --detach -- COMMAND` prints the job ID for `myce wait`.
  Foreground runs use the same queue observations as `myce wait` and
  stream logs while they wait.

The submitter resolves the selected adapter entry
into a job spec and packages its source. Before submitting, check where it can run:

```sh
myce portability --adapter .mycelium/adapter.yaml --entry NAME
myce spec check --resolve --entry NAME .mycelium/adapter.yaml
```

Resolve and portability advice uses the installed CLI's command names, including
when the queue is on the previous release. Close every gap each prints.
A job only one machine kind can run is a gap
to fix, not a setting. Pin only for architecture or data residency, with
`advanced.pin: {host: NAME, reason: "architecture: WHY"}` (or `device`, or
`target: os/arch/platform`, instead of `host`). Use `myce status JOB_ID` for the planner's next action.
[Make a job portable](references/portability.md) has the recipes.

## 3. Save progress

Any job that runs longer than a few minutes should save progress. A saving
job can move when its machine's owner returns, the machine sleeps or leaves,
or higher-priority work (a higher tier, or a higher-weight project in its
tier) needs it, and loses at most one save interval.

```sh
myce init --resumable --entry train --output metrics.json -- python train.py
```

This adds `advanced: {resumable: true, checkpoint: local_files}`. In the
command, use the helper from the Python client (`mycelium-client`, no
dependencies; add it to the job's lock or ship its source with the job):

```python
from mycelium import Checkpoint, StopSignal

checkpoint = Checkpoint()
step = checkpoint.load(0)                 # last saved value, or the default
with StopSignal() as stop:
    while step < 1000:
        do_one_unit(step)
        step += 1
        if stop.requested or checkpoint.due():
            checkpoint.save(step)
        if stop.requested:
            raise SystemExit(0)
```

- `checkpoint.due()` decides when to save from the measured save time and
  how often this machine gets interrupted. Check it after each bounded unit.
- On a stop request, save and exit promptly. After the command exits and cleanup
  confirms release, the host can start other work while Mycelium uploads the
  final save. The queue accepts that save while the attempt still owns the job.
  A command still
  running past its measured save time (15 minutes before its first measured
  save) is killed and resumes from its last accepted save. A sudden sleep
  or loss resumes from the last accepted save.
- Workers with the shared checkpoint mount can publish generations directly
  to the NAS when the queue file store lacks room. The queue verifies those
  bytes before accepting the save. During a large legacy save's conversion,
  the previous NAS generation remains the resume point until acceptance.
- For a legacy writer, `myce status JOB_ID --json` reports
  `last_verified_checkpoint` with the accepted generation and verification
  time when recorded. `checkpoint_conversion_failure` reports the attempted
  writer generation when known, the phase, and a sanitized reason. The last
  verified generation remains the resume point until the queue accepts a save.
- PyTorch: `checkpoint.save(state, format="torch", expected_bytes=N)` and
  `checkpoint.load(format="torch")`. This format can resume on another
  platform.
- Other files: `with checkpoint.save_files(expected_bytes=N) as path:`
  and `checkpoint.load_files()`.

The [run-anywhere example](https://github.com/1kuna/mycelium/tree/main/docs/examples/run-anywhere)
is a resumable PyTorch job. [Checkpoints](references/execution.md#checkpoints)
has the rest. Checkpoints hold job progress only, not results or caches.

## 4. Wait

Use `--notify TARGET` with `myce run` or `myce submit` and hand back with the job IDs. Workers never wait on, tail or re-check a running job.

The queue sends one completion event per submitted job, after its pieces
settle, to the receiver your project registered with `myce notify set`
([T3 webhook binding](t3-binding.md)). If a shared queue returns
`notify_receivers_unavailable` during registration, the queue operator must
finish upgrading the members and enable receiver registration on the authority.
[Waiting](references/waiting.md#wait) covers interactive use and stalled calls.

## 5. Status and holds

When a result or checkpoint is uploading, the worker's row in `myce status`
shows acknowledged bytes, including partial files, and how long those bytes
have been unchanged. A blob ETA estimates the remaining transfer for a single
file. `upload_stalled` means the transfer timed out and is retrying.

`myce status JOB_ID` prints one line with the state, the current reason and
the next action when the queue has one. Follow the action. Status, wait and run
use the same committed fleet plan. `plan_age_seconds` is the age of that plan.
If the read deadline expires during a refresh, queued jobs say the placement
plan is being refreshed.
A job awaiting its first plan shows `waiting_for_worker` with “not yet planned”.
Host memory shows the latest observed room.

The eight job hold kinds are `waiting_for_worker`, `waiting_for_room`,
`unprepared`, `upstream`, `paused`, `needs_you`, `needs_owner` and
`no_eligible_host`. Read `hold.detail` and `hold.next` for the specifics.
`--history` shows the retained evidence as JSON, including attempt history.
`--json` alone gives the current job record. A missing field is unknown.
All status views adapt queue advice to the installed CLI.
Use `myce status --sections storage --json` to see the queue's idle-history
database bytes, free pages and their total in bytes, and WAL bytes under
`idle_history_storage`.
Memory protection stops use the `memory_pressure` reason. In attempt history,
`priority_stop.cause` identifies the stop, including on older records that
store memory evidence under that field.
When `diagnostic_code` is `disk_headroom`, the hold detail shows measured free
bytes, the disk floor and the space the job or next fan-out piece needs.

- Keep the job and its key through every wait. A new submission only
  duplicates the work.
- Production stays queued while eligible hosts are disabled. Explicit start
  and give-up deadlines still apply.
- After a command failure the placement planner prefers another compatible
  host during cooldown. If a worker-local interruption temporarily blocks a
  route, the wait can include its retry time.
- After an accelerator fault, the job can retry on an eligible accelerator on
  another host. Its attempt history records the faulted host, where healthy
  cards can still run other jobs.
- `startup_device_oom` means the job log recorded a CUDA or XPU device
  out-of-memory error during startup after admission. Mycelium requeues the
  same job and tries another eligible host when one is available.
- Fix what's yours: your needs, inputs, lock or recipe. Send operator-owned
  holds to the host owner with the job ID, attempt and typed reason.
- Run heavy work through the queue, not locally around a hold.

[Holds](references/waiting.md#holds) explains the placement reasons and what to do.

## 6. Results

```sh
myce result JOB_ID --out DIR
```

It downloads accepted output and verifies each file. `myce result` and
`myce run --out DIR` retry transient result reads within the command's deadline.
`myce file get` also retries transient reads and verifies the downloaded bytes
before publishing the destination. `myce file put FILE` can upload an unscoped
blob. Pass `--project NAME` to request a claim for that project.
Fetch within 72 hours
(the default retention), then check the content against your task. [Results](references/results.md)
covers failed-attempt files and large outputs.

## Control

`myce pause JOB_ID --reason TEXT`, `myce resume JOB_ID` and
`myce cancel --wait JOB_ID` keep the job ID. An owner pause survives worker loss and replacement. A saved
memory-pressure pause from an older release requires an explicit resume.
Use `myce resume JOB_ID` or Python `client.resume(job_id)` to reopen a failed
job with a retained checkpoint when a confirmed infrastructure failure stopped
it before main or sidecars started. `myce status JOB_ID` offers this action once
the failed attempt has released custody. Resume queues a new attempt under the
same ID with the selected generation. Mycelium keeps the eligible failed job and
checkpoint until you resume or cancel it.
[Job control](references/control.md) covers yield, automated control and
resize.

## Everything else

- Classes and preemption:
  [waiting](references/waiting.md#classes-and-preemption).
- Removed features are ordinary unknown routes, fields, commands or flags and
  receive the generic error for that input. Submit later stages with `after:`,
  run model servers as sidecars, fetch outputs with `myce result`, and use the
  fleet credential.
- Card sharing and extension checks:
  [execution](references/execution.md).
- Machines: `myce invite` prints one line to enroll a new machine; paste it on that machine.
  `myce leave` stops accepting new work and prompts if a running job cannot save.
  Run `myce uninstall` on the worker to remove it after
  its work saves or finishes. `myce host status HOST` shows current health,
  release, room, attempts, and holds. Add `--history` for retained evidence and
  worker telemetry. The previous queue returns its full report until upgraded.
  If `findings` reports stale Linux device groups, ask the host operator to
  restart the user service manager or reboot once the host is idle.
  Use `myce host drain HOST` and `myce host resume HOST`
  to withhold or restore queue admission.
  Use `myce host disable HOST --stop` to stop and requeue running attempts,
  or `myce host device disable|enable HOST DEVICE` to control one device.
  Use `myce host status HOST --wait` to confirm the queue sees no remaining work
  or cleanup on the host.
  Owner writes use installed authority (`--config QUEUE_CONFIG` on the queue
  host); the [operations runbook](https://github.com/1kuna/mycelium/blob/main/docs/operations.md)
  covers exclusions, queue policy, and publisher-side release signing. A
  `fleet close` receipt and `myce status` name any remaining whole-host
  exclusion, drain owner, and pending operator memory rebase on the recovered
  host. Remove the exclusion via the owner API before resuming host admission.
- [Completion wakes](t3-binding.md) and the
  [Python client](https://github.com/1kuna/mycelium/blob/main/clients/python/README.md).

Keep the fleet credential private; jobs never inherit it. Report an
authority refusal to the installation owner with its typed reason. File
bugs on GitHub with expected and observed behavior, version, job and attempt,
and no credentials or private paths.
