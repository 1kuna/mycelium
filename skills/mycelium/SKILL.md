---
name: mycelium
description: "Use for fleet compute: run work on every machine it fits, declare GPU and memory needs, submit, checkpoint, wait, read why a job waits or stopped, fetch results, or pause and resume work."
---

# Mycelium

Mycelium runs plain commands on every fleet machine that fits them: Linux and macOS, CPU, CUDA, Intel XPU and Apple Metal. Every backend and machine kind your work accepts is more capacity it can start on now. Use the installed `myce` or Python `Client.from_installed()` ([set up a project](setup-project.md)). Try anything against a disposable queue with fake GPUs in `myce dev -- sh`.

## 1. Submit

```sh
myce init --entry report --output report.json -- python scripts/report.py
myce run --entry report --notify TARGET
```

An entry runs your committed `HEAD`: commit its source and lock, and ignore `.mycelium/receipts/` and your result folder. Put Mycelium flags before `--`. Write results inside the job's folder and declare them as outputs.

Submission checks everything it can up front and refuses with every problem it found: fix them all, then submit again. Keep the job ID and submission key. After an unconfirmed submit, rerun the same command with the same key. To rerun failed work, fix it, then pass a new `--key` and `--supersedes FAILED_JOB_ID`.

[Runnable examples](references/quickstart.md). [Submit reference](references/submit.md): keys, environments, inputs, models, isolation, pieces.

## 2. Use every machine

- **Accept every backend your code runs on.** `needs: {platform: [cuda, xpu, metal, cpu]}` lists them; `platform: any` means every accelerator. Read the device from `MYCE_DEVICE` (`cuda:0`, `xpu:0`, `mps`, `cpu`) instead of hard-coding one. When a backend needs its own command or environment, give the entry one `variants` item per backend.
- **Lock for every OS and architecture** (Linux x86_64 and aarch64, macOS arm64), so CPU work fits every machine.
- **Fan out.** Split independent items into `pieces:` and chain stages with `after:`. Submit all known work at once so the queue places it in parallel.
- **Pin only for architecture or data residency.** Write it as `advanced.pin` with the reason. Delete `targets`, `allowed_machines` and `excluded_machines` that carry no such reason.
- **Act on `variant_advice`.** While a job waits, `myce status JOB_ID` and `myce wait JOB_ID` print it when idle machines could take the job after an authoring change, such as `2 machines have unused capacity. Add and test a variant targeting xpu.` Other advice relaxes a pin or lowers an oversized memory declaration. Make the change, test it, check it with `myce spec check --resolve`, and resubmit. `myce status --sections idle` lists idle slots and marks with `opportunity: true` those a waiting job could use after such a change.

Before submitting, see where an entry can run and smoke-test its frozen source locally:

```sh
myce portability --adapter .mycelium/adapter.yaml --entry NAME
myce spec check --resolve --entry NAME .mycelium/adapter.yaml
myce spec check --smoke --entry NAME .mycelium/adapter.yaml -- python -c 'import app'
```

[Portability recipes](references/portability.md): multi-platform locks, per-backend variants, pins, smoke caches.

## 3. Declare GPU and memory needs

Mycelium measures every run's peak and sizes later runs of the same frozen recipe (command, environment and inputs) from it. Declarations size only a recipe's first run, so declare the real peak and never pad it: an inflated figure keeps the job off machines it fits. Take it from a finished job's `memory_attempts[].memory_peak` (`pools_gb` per pool; `combined_host_gb` on unified memory).

- `needs.memory_gb` is the job's total GPU memory peak, or its RAM peak for CPU work. `needs.host_memory_gb` is host RAM beside a GPU.
- `min_device_memory_gb`, `min_host_memory_gb` and `min_cpu_cores` are hard floors. Leave them out unless the job cannot run below them.
- **Fit one card, then batch.** A job that fits one card gets one card, and measured jobs pack onto cards already in use when their peaks fit. Each job loads its own copy of a model, so push many requests through one loaded model inside one job.
- **Shard only a model too big for any single card.** Set `needs.gpu.shardable: true`, declare the whole footprint as `memory_gb`, and split the work across the `MYCE_GPU_COUNT` devices you are given. Mycelium picks the fewest cards on one host that hold it.
- **On the unified-memory CUDA host**, GPU and host memory are one RAM pool, so `memory_gb` plus `host_memory_gb` must fit in it.

[GPU recipes](references/gpu.md): a single-card model server, sharding, a card to yourself.

## 4. Save progress

Machines leave and memory stops move jobs; a job without a checkpoint then starts over. Higher tiers also move checkpointed work to make room, so a resumable job reaches more capacity.

```sh
myce init --resumable --entry train --output metrics.json -- python train.py
```

Read the save before working. Check `checkpoint.due()` and `StopSignal` after each bounded unit, and on a stop signal save and exit. Mark a job resumable only after you have tested a restore. [Checkpoint recipes](references/execution.md#checkpoints).

## 5. Wait

Submit with `--notify TARGET` and hand back the job IDs; the completion is your signal, so leave polling out. The [registered receiver](t3-binding.md) wakes the project once per job, after all its pieces settle; deduplicate on `delivery_id`. A failed job's completion carries `diagnostic_code`, `reason` (every problem found) and `next`: fix everything listed and resubmit. In an interactive session, use `myce wait JOB_ID`; it exits 1 on failure.

## 6. Read why a job waits or stopped

`myce status JOB_ID` prints the job's one reason, its owner and the next action. `--json` adds `hold` (`kind`, `owner`, `next`, `detail`), `variant_advice` and `execution_cause`. `--history` prints the retained attempt evidence.

A waiting job is alive and needs no resubmit; anything you must fix ends the job `failed` instead.

- **Owner `mycelium`:** wait, and act on any `variant_advice` meanwhile.
- **Owner `you`:** do `hold.next`. `cant_run_anywhere` means every machine rules the job out: add a variant or drop a requirement.
- **A memory stop** (`execution_cause.code: memory_over_expected`) is a move, not a failure. The job keeps its ID, spends no retry and requeues with a larger reservation, which Mycelium raises itself. `execution_cause.reason` names the pool and the bytes.
- **A refused launch** ends its log with `mycelium: launch refused (CODE): ERROR` (`myce logs JOB_ID`). A machine-side cause retries elsewhere; a cause in your job (a missing save, input, lock or working folder) fails the job.

[Holds, classes and job reply fields](references/waiting.md).

## 7. Results

`myce result JOB_ID --out DIR` fetches accepted files and verifies their size and SHA-256. Fetch within 72 hours, then check the content for your task. [Results](references/results.md).

## Control and options

`myce pause JOB_ID --reason TEXT`, `myce resume JOB_ID` and `myce cancel --wait JOB_ID` all keep the job ID ([job control](references/control.md)). [Execution features](references/execution.md) covers ephemeral worker data and deletion receipts, progress files and extension checks. Keep the fleet credential private. Report bugs with expected and observed behaviour, release, job ID and attempt.

To enroll a personal Mac, use `myce invite --app` with the signed [menu-bar app](https://github.com/1kuna/mycelium/tree/main/apps/macos-menubar). It joins Off. Its switch uses the normal leave path when you switch it back Off.
