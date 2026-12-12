---
name: mycelium
description: "Use for fleet compute. Make jobs portable, submit work, size GPU and memory needs, checkpoint, diagnose waits and failures, control jobs and fetch results."
---

# Mycelium

## 1. Run every job on every machine it can

From the project root, `myce run --entry NAME --notify TARGET` submits an existing entry to any machine it fits. Use the project's [registered receiver](t3-binding.md). For a new project, [set up the CLI or Python client](setup-project.md) and [create an entry](#2-submit).

- Include every backend that gives acceptable results, even if slower. One command can use `needs: {platform: [cuda, xpu, metal, cpu]}` and read `MYCE_DEVICE` (`cuda:0`, `xpu:0`, `mps`, `cpu`). Use `variants` when commands, environments or checks differ.
- Lock dependencies for Linux x86_64 and aarch64 and macOS arm64. Windows PCs take native Windows CPU variants and Linux amd64 CPU or CUDA work through WSL2.
- Run each variant on real hardware at least once. Narrow a test with `myce run --entry NAME --platform metal`. Record the reason for each excluded target. Keep explicit production targets and validate output parity.
- Remove unnecessary machine lists and target restrictions. Use `advanced.pin` only for architecture or data residency, with the reason. [Locks, variants, pins and smoke tests](references/portability.md)

Check coverage before submitting:

```sh
myce health                                                       # idle slot-hours per machine, and the changes that would admit waiting jobs
myce portability --adapter .mycelium/adapter.yaml --entry NAME    # machine kinds this entry covers
myce spec check --resolve --entry NAME .mycelium/adapter.yaml     # eligible targets; tools workers verify after submission
myce spec check --smoke --entry NAME .mycelium/adapter.yaml -- python -c 'import app'
```

## 2. Submit

Create an entry once with `myce init --entry report --output report.json -- python scripts/report.py`. By default it runs committed `HEAD`. Commit the source and lock, ignore `.mycelium/receipts/` and the results directory, and write declared outputs inside the job folder. Test locally with `myce dev -- sh`.

Submit independent `pieces` together and chain dependent stages with `after`. Reserve `--class interactive` for live services. [Examples](references/quickstart.md) · [Inputs, keys, environments, isolation and pieces](references/submit.md) · [Classes](references/waiting.md#classes-and-preemption)

Keep the job ID and submission key. After an unconfirmed submission, repeat the same command with the same key. Fix all submission findings together.

## 3. Widen coverage

Read the submit reply, `variant_advice` in status and wait, and `myce health --project PROJECT`. Add and test missing variants, relax unnecessary pins or correct the peak. Recheck with `--resolve` before submitting updated work. Send lending, memory or disk actions to the machine owner or operator.

## 4. Declare GPU and memory needs

For new inference work, start from the nearest measured **inference** attempt with comparable model, precision, context and batch size. Read `memory_attempts[].memory_peak` in `myce status JOB_ID --json` (`pools_gb` per pool, `combined_host_gb` on unified memory). Use the real peak without padding. If unknown, let Mycelium measure it. Later runs of the same frozen recipe use measurements.

- `needs.memory_gb` is total device memory, or RAM for CPU work. `needs.host_memory_gb` adds host RAM beside a GPU. Both share one pool on unified memory. Set hard minimums only when required.
- Batch requests through one loaded model on one shareable card. Shard only when no single card fits. Set `needs.gpu.shardable: true`, declare the whole footprint, and split across `MYCE_GPU_COUNT`. [GPU recipes](references/gpu.md)

## 5. Save progress

A move or interruption restarts work from the last accepted save, or from scratch. Use `myce init --resumable`, restore before working, and check `checkpoint.due()` and `StopSignal` between bounded units. Save and exit on a stop. Test restores before declaring resumability or cross-target compatibility. A realistic `advanced.wall_time` also opens short gaps. [Checkpoint recipes](references/execution.md#checkpoints)

## 6. Wait

With `--notify TARGET`, hand back the IDs and let completion wake the project once all pieces settle. Deduplicate by `delivery_id`. For interactive work use `myce wait JOB_ID`, which exits 1 on failure or cancellation.

## 7. Read why a job waits or stopped

**Before relaying a delay, run `myce status JOB_ID` again.** Quote the ID, observation time, state, start count and current reason. A granted attempt can fail to start. Read `--json` for `hold`, `execution_cause` and `portability`, or `--history` for past attempts.

- **Paused** work needs its pause cleared. For a launch refusal, read `hold.detail` and `myce logs JOB_ID` before giving an estimate. Follow `hold.next`.
- **Queued** work keeps its ID. Check `hold.owner` and `hold.next`. Mycelium retries a memory stop with a larger reservation. For `cant_run_anywhere`, check coverage and remove unnecessary requirements.
- **Failed** work has a diagnostic and next action. For `lock_newer_than_worker_tool`, regenerate the lock with the reported compatible version or ask the operator to upgrade. To replace failed work, fix every cause and use a new `--key` with `--supersedes FAILED_JOB_ID`. [Holds and failures](references/waiting.md)

## 8. Results

Fetch within 72 hours with `myce result JOB_ID --out DIR`. Mycelium verifies size and SHA-256. Check the content for your task. [Results](references/results.md)

[Pause, resume or cancel](references/control.md) · [Ephemeral data, progress and checks](references/execution.md)

Keep the fleet credential private. Before reinstalling a worker, run `myce leave` and wait for its job trees to exit. Use release approval for upgrades while jobs run. [Join, leave and upgrade](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#install-and-upgrade)
