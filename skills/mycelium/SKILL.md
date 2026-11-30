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
runs the real queue and worker on a laptop with fake GPUs.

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
  `pixi.lock`. The entry sends committed `HEAD`. Commit the adapter and
  ignore `.mycelium/receipts/` and your output folder; other untracked
  files refuse the run.
- Jobs write results as relative files in their directory and declare them
  as outputs. `--out DIR` waits, downloads each one and checks its size and
  SHA-256.
- Rerunning the same entry adopts the same job. After a failure, fix the
  cause and pass `--key NEW` if the corrected run would otherwise replay it.
- Without `--wait` or `--out`, an entry returns at once with a JSON receipt
  naming its `job_id`. For an inline command, `--detach` prints the job ID.
- Use `--class` (default `experiment`) and, for a real deadline,
  `--deadline RFC3339`.
- Leave sizes out. Mycelium learns memory and cores from each job's own
  runs; give `--mem` only as a hard minimum.
- Submit everything you know about now: `pieces:` for many items of one
  command, `after:` for later stages.

[Runnable examples](references/quickstart.md) go from one command to an
entry and Python. [Submit](references/submit.md) covers environments, inputs,
models, isolation, pieces, `myce submit FILE` and Python `client.submit(spec)`.

## 2. Run anywhere

Mycelium uses any worker qualified for the workload. Pin only for unavoidable
architecture or data residency. Set `advanced.requirement_reasons.host` (or
`target`, `platform`, `device`) to `"architecture: EXPLANATION"` or
`"data_residency: EXPLANATION"`. Other pins prefer a worker without fencing it.
A `placement_blocked` notice in status, wait, or your observer names the setting
to fix and gives a requeue command.

- **CPU work:** omit `targets` and keep the default `cpu` platform.
- **Accelerators:** accept every backend the code supports
  (`needs: {platform: any}`) and read the device from `MYCE_DEVICE`
  (`cuda:0`, `xpu:0`, `mps` or `cpu`).
- **Environment:** lock for linux x86_64, linux aarch64 and darwin arm64 in
  `uv.lock` or `pixi.lock`. Use relative paths and portable tools.

Before submitting, check where it can run:

```sh
myce portability --adapter .mycelium/adapter.yaml --entry NAME
myce spec check --resolve --entry NAME .mycelium/adapter.yaml
```

Close every gap each prints. A job only one machine kind can run is a gap
to fix, not a setting. Restrict placement only for a hard requirement, with
its reason in `advanced.requirement_reasons`.
[Make a job portable](references/portability.md) has the recipes, variants
and report fields.

## 3. Save progress

Any job that runs longer than a few minutes should save progress. A saving
job can move when its machine's owner returns, the machine sleeps or leaves,
or higher-priority work needs it, and loses at most one save interval.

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
- On a stop request, save and exit promptly. Mycelium uploads the final save
  after the command exits and resumes it on another machine. A sudden sleep
  or loss resumes from the last accepted save.
- PyTorch: `checkpoint.save(state, format="torch", expected_bytes=N)` and
  `checkpoint.load(format="torch")`. This format can resume on another
  platform.
- Other files: `with checkpoint.save_files(expected_bytes=N) as path:`
  and `checkpoint.load_files()`.

The [run-anywhere example](https://github.com/1kuna/mycelium/tree/main/docs/examples/run-anywhere)
is a resumable PyTorch job, with recipes for Lightning, Hugging Face Trainer
and Accelerate. [Checkpoints](references/execution.md#checkpoints) has the
contract.

Use checkpoint paths only for job progress. Keep unrelated media, libraries,
and run evidence in the project's own storage. If the data belongs under
Mycelium's shared checkpoint root, have Storage Ops declare and provision
`projects/PROJECT/` with a retention period before writing there. See
[checkpoint ownership](https://github.com/1kuna/mycelium/blob/main/docs/files.md#checkpoint-ownership).

## 4. Wait

`myce run --entry NAME --wait` streams logs and returns the command's exit
code. `myce wait JOB_A JOB_B` follows up to 256 jobs. Ctrl-C or `--timeout`
stops watching; the jobs keep running. For long work, submit without
waiting and arm one wake per batch with the [T3 binding](t3-binding.md)
or the receipt's `wake:` line. [Wait and status](references/wait-and-status.md)
covers observers, stalled queue calls and ETAs.

## 5. Status and holds

`myce status JOB_ID` prints the state and, when the job waits, one hold
with a reason and a next action. Read it once and follow
`hold.target_limit.next` when present, otherwise `hold.next` or
`finding.action`. `--json` gives every field; a missing field is unknown.
Machine status under `memory_shadow` shows projected room. Its `lent`
flag identifies a growth reserve used in that projection.

- Keep the job and its key through every wait. A new submission only
  duplicates the work.
- A `host_cooldown` gives the earliest timed retry after a host-local
  interruption. Mycelium keeps the same job, tries compatible alternatives,
  and prefers another host after repeated stops.
- A `shared_host_pressure` hold clears with fresh recovery observations or
  placement on another eligible host.
- Fix what's yours: your needs, inputs, lock or recipe. Send operator-owned
  holds to the host owner with the job ID, attempt and typed reason.
- Run heavy work through the queue, not locally around a hold.

[Holds](references/waiting.md) explains each kind.

## 6. Results

```sh
myce result JOB_ID --out DIR
```

It downloads accepted output and verifies each file. Fetch within 72 hours
(the default retention), then check the content against your task. [Results](references/results.md)
covers failed-attempt files, large outputs and NAS copies.

## Control

`myce pause JOB_ID --reason TEXT`, `myce resume JOB_ID` and
`myce cancel --wait JOB_ID` keep the job ID.
[Job control](references/control.md) covers yield, fenced automation and
resize.

## Everything else

- Unified-memory workers have one owner memory reserve. Use
  `myce host install worker --reserve-host-memory-gb` to adjust it. The
  per-device `--reserve-memory-gb` flag applies to discrete GPUs.
- Classes, preemption and production leases:
  [waiting](references/waiting.md#classes-and-preemption).
- Retry pins for exact accepted files:
  [results](references/results.md#hold-files-for-a-retry).
- Scoped credentials for a project service:
  [control](references/control.md#scoped-queue-credentials).
- Adding, lending or removing machines, host health and fleet idle time:
  [owner operations](references/owner-operations.md).
- Warm pieces, card sharing, extension checks and model serving:
  [execution](references/execution.md).
- [Harness binding](harness-binding.md) and the
  [Python client](https://github.com/1kuna/mycelium/blob/main/clients/python/README.md).

Keep the fleet credential private; jobs never inherit it. Report an
authority refusal to the installation owner with its typed reason. File
bugs on GitHub with expected and observed behavior, version, job and attempt,
and no credentials or private paths.
