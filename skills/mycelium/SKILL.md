---
name: mycelium
description: "Use for fleet compute: run work on every machine it fits, declare GPU and memory needs, submit, checkpoint, wait, read why a job waits or stopped, fetch results, or pause and resume work."
---

# Mycelium

Mycelium runs plain commands on every fleet machine that fits them: Linux and macOS, CPU, CUDA, Intel XPU and Apple Metal. Use the installed `myce` or Python `Client.from_installed()` ([set up a project](setup-project.md)). Try anything against a disposable queue with fake GPUs in `myce dev -- sh`.

## 1. Run every job on every machine it can

Machines sit idle while work queues behind GPU-only entries, pins with no reason and missing memory figures. Every entry you write or touch, by default:

- **Has a variant for every target it runs on correctly**: `cpu`, `metal`, `cuda` and `xpu`, even when slower, since an idle machine starts it now. One recipe that reads `MYCE_DEVICE` (`cuda:0`, `xpu:0`, `mps`, `cpu`) covers several backends with `needs: {platform: [cuda, xpu, metal, cpu]}`; a backend that needs its own command or environment gets its own `variants` item.
- **Locks for every OS and architecture** (Linux x86_64 and aarch64, macOS arm64), so CPU work fits every machine. Windows PCs take a `target: {os: windows, arch: amd64, platform: cpu}` variant and, through WSL2, `linux/amd64` CPU and CUDA work.
- **Tests each variant once**, with one real run on its target (`myce run --entry NAME --platform metal` narrows one run).
- **Leaves out only a target that gives wrong or unacceptable results**, such as a production path quality-validated on one backend, with the reason written beside the entry.
- **Pins only for architecture or data residency**, as `advanced.pin` with the reason. Delete `targets`, `allowed_machines` and `excluded_machines` that carry none.
- **Declares its real memory peak** ([section 4](#4-declare-gpu-and-memory-needs)), so it packs beside other work.

Split independent items into `pieces:`, chain stages with `after:`, and submit all known work at once so the queue places it in parallel.

Check coverage before submitting:

```sh
myce health                                                       # idle slot-hours per machine, and the changes that would admit waiting jobs
myce portability --adapter .mycelium/adapter.yaml --entry NAME    # machine kinds this entry covers
myce spec check --resolve --entry NAME .mycelium/adapter.yaml     # eligible targets; tools workers verify after submission
myce spec check --smoke --entry NAME .mycelium/adapter.yaml -- python -c 'import app'
```

After submitting, act on every portability advice item: `variant_advice` in `myce status JOB_ID` and `myce wait JOB_ID`, and, if present, advice in the submit reply and a per-project rollup. For your own jobs, add and test the variant, relax the pin or declare the real peak, recheck with `--resolve`, and resubmit. Actions for a machine's owner or operator (switch lending on, free memory or disk) go to them.

[Portability recipes](references/portability.md): multi-platform locks, per-backend variants, pins, smoke caches.

## 2. Submit

```sh
myce init --entry report --output report.json -- python scripts/report.py
myce run --entry report --notify TARGET
```

An entry runs your committed `HEAD`: commit its source and lock, and ignore `.mycelium/receipts/` and your result folder. Put Mycelium flags before `--`. Write results inside the job's folder and declare them as outputs.

Leave the class at its default unless the work fits another. Use `--class interactive` only for live serving, such as a live-hardware service or a local model server for agents. Only production or higher-ranked jobs can preempt it. On SIGTERM, use the stop grace to finish the current request and exit. [Classes and preemption](references/waiting.md#classes-and-preemption)

Submission checks everything it can up front and refuses with every problem it found: fix them all, then submit again. Keep the job ID and submission key. After an unconfirmed submit, rerun the same command with the same key. To rerun failed work, fix it, then pass a new `--key` and `--supersedes FAILED_JOB_ID`.

[Runnable examples](references/quickstart.md). [Submit reference](references/submit.md): keys, [private wheels](references/submit.md#prebuilt-python-wheels), inputs, models, isolation, pieces.

On macOS workers configured for plain jobs, plain jobs can use `sandbox-exec`, `ps` and their own process groups. Use `chmod` to make job-created files read-only. The worker can still collect them as outputs.

## 4. Declare GPU and memory needs

Mycelium measures every run's peak and sizes later runs of the same frozen recipe (command, environment and inputs) from it. Pieces of one job share their base recipe, so the first piece to finish sizes its siblings. Declarations size only the first run, so declare the real peak and never pad it: an inflated figure keeps the job off machines it fits. Take it from a finished job's `memory_attempts[].memory_peak` (`pools_gb` per pool; `combined_host_gb` on unified memory).

- `needs.memory_gb` is the job's total GPU memory peak, or its RAM peak for CPU work. `needs.host_memory_gb` is host RAM beside a GPU.
- A first run without a device size or recipe measurements can start on one discrete card using that card's measured usable memory. Its own measured peak sizes later runs.
- `min_device_memory_gb`, `min_host_memory_gb` and `min_cpu_cores` are hard floors. Leave them out unless the job cannot run below them.
- **Fit one card, then batch.** A job that fits one card gets one card, and shareable jobs pack onto cards already in use when their peaks fit. Each job loads its own copy of a model, so push many requests through one loaded model inside one job.
- **Share cards.** `advanced.exclusive: device` holds whole cards that nothing joins; request it only when the work truly needs a card alone.
- **Shard only a model too big for any single card.** Set `needs.gpu.shardable: true`, declare the whole footprint as `memory_gb`, and split the work across the `MYCE_GPU_COUNT` devices you are given. Mycelium picks the fewest cards on one host that hold it.
- **On the unified-memory CUDA host**, GPU and host memory are one RAM pool, so `memory_gb` plus `host_memory_gb` must fit in it.

[GPU recipes](references/gpu.md): a single-card model server, sharding, a card to yourself.

## 5. Save progress

Machines leave and memory stops move jobs; a job without a checkpoint then starts over. Personal Macs and Windows PCs lend only while their owner switches them On, and switching Off moves their jobs. Higher tiers move checkpointed work to make room, and only movable or time-bounded work backfills room a higher-ranked job is waiting for, so a resumable job with an `advanced.wall_time` reaches more capacity.

During provisional loss, the original worker has up to 75 seconds after expiry to prove custody. A replacement offer or cancellation closes the original attempt’s publication immediately. The replacement resumes from the newest save the queue accepted.

```sh
myce init --resumable --entry train --output metrics.json -- python train.py
```

Read the save before working. Check `checkpoint.due()` and `StopSignal` after each bounded unit, and on a stop signal save and exit. Mark a job resumable only after you have tested a restore. [Checkpoint recipes](references/execution.md#checkpoints).

## 6. Wait

Submit with `--notify TARGET` and hand back the job IDs; the completion is your signal, so leave polling out. The [registered receiver](t3-binding.md) wakes the project once per job, after all its pieces settle; deduplicate on `delivery_id`. A failed job's completion carries `diagnostic_code`, `reason` (every problem found) and `next`: fix everything listed and resubmit. In an interactive session, use `myce wait JOB_ID`; it exits 1 on failure.

## 7. Read why a job waits or stopped

`myce status JOB_ID` prints the job's one reason, its owner and the next action. `--json` adds `hold` (`kind`, `owner`, `next`, `detail`), `variant_advice`, `portability` and `execution_cause`. `--history` prints the retained attempt evidence.

A waiting job is alive and needs no resubmit; anything you must fix ends the job `failed` instead.

- **Owner `mycelium`:** wait, and act on any `variant_advice` or `myce health` action for your job meanwhile.
- **Owner `you`:** do `hold.next`. `cant_run_anywhere` means every machine rules the job out: add a variant or drop a requirement.
- **A memory stop** (`execution_cause.code: memory_over_expected`) is a move, not a failure. The job keeps its ID, spends no retry and requeues with a larger reservation, which Mycelium raises itself. `execution_cause.reason` names the pool and the bytes.
- **A refused launch** ends its log with `mycelium: launch refused (CODE): ERROR` (`myce logs JOB_ID`). A machine-side cause retries elsewhere; a cause in your job (a missing save, input, lock or working folder) fails the job.
- **An environment build failure** shows a finding in `myce status JOB_ID` and in `execution_cause.detail_code` in JSON, including failures before the first attempt. With `lock_newer_than_worker_tool`, use the reported compatible package-manager version to regenerate the lock or ask the worker operator to upgrade. Raw installer output stays in the worker's local log.

[Holds, classes and job reply fields](references/waiting.md).

## 8. Results

`myce result JOB_ID --out DIR` fetches accepted files and verifies their size and SHA-256. Fetch within 72 hours, then check the content for your task. [Results](references/results.md).

## Control and options

`myce pause JOB_ID --reason TEXT`, `myce resume JOB_ID` and `myce cancel --wait JOB_ID` all keep the job ID ([job control](references/control.md)). [Execution features](references/execution.md) covers ephemeral worker data and deletion receipts, progress files and extension checks. Keep the fleet credential private. Report bugs with expected and observed behaviour, release, job ID and attempt.

To enroll a personal Mac, use `myce invite --app` with the signed [menu-bar app](https://github.com/1kuna/mycelium/tree/main/apps/macos-menubar); Windows uses the [tray app](https://github.com/1kuna/mycelium/tree/main/apps/windows-tray). Both join Off.

Before reinstalling a Linux or Mac worker, run `myce leave` and wait for the worker and its job trees to exit. Use release approval for binary upgrades while jobs run. [Operations runbook](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#install-and-upgrade).
