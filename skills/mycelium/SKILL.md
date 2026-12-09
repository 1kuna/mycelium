---
name: mycelium
description: "Use for fleet compute: make Mycelium jobs portable, submit, checkpoint, wait for completion, inspect holds, fetch results, or pause and resume work."
---

# Mycelium

Use the installed `myce` or Python `Client.from_installed()`. [Find the CLI and set up a project](setup-project.md). Use `myce dev -- sh` to try commands against a disposable queue with fake GPUs.

## 1. Submit

```sh
myce run --out accepted --output result.txt -- sh -c 'uname -sm > result.txt'
myce init --entry report --output report.json -- python scripts/report.py
myce run --entry report --notify TARGET
```

Run a reusable entry from a Git project. Commit its source and lock, and ignore `.mycelium/receipts/` and the result folder before submitting. Put Mycelium flags before `--`. Write results under the job directory and declare their relative paths.

Keep the job ID and submission key. For an unconfirmed submit, repeat the original request with the same key and any original `--supersedes`. To retry failed work intentionally, use a new key and `--supersedes FAILED_JOB_ID`.

Choose the [job class](references/waiting.md#classes-and-preemption) for the work. Use `pieces:` for parallel items and `after:` for dependent stages. Submit known work together so the queue can place it.

[Runnable examples](references/quickstart.md) cover the CLI and Python. [Submit](references/submit.md) covers batch files, receipts, environments, inputs, extensions, models and isolation.

## 2. Run anywhere

Declare genuine requirements so Mycelium can place the job. Use native commands, relative paths, compatible locks and all backends the code supports. Leave memory and CPU sizes to measurement. Declare a minimum only for a hard requirement. Pin only for a concrete architecture or data-residency constraint, with a reason.

A GPU job gets one card. A request for more returns `gpu_count_unsupported`.
The first run holds its discrete card whole and later runs can share based
on measured peaks. Unified machines charge device and host needs to one RAM
pool. New and pending launches wait for a current RAM reading that covers
all reservations above the reserve and for OS memory pressure to clear.
Memory stops require measured RAM at or below the reserve.
An immediate stop requires the attempt to exceed its expected RAM peak.
XPU work receives SIGTERM.

CUDA jobs receive integer ordinals in `CUDA_VISIBLE_DEVICES` with `CUDA_DEVICE_ORDER=PCI_BUS_ID`. The ordinals refer to the job’s device view, so a single assigned GPU under native device-node isolation has mask `0`. Let Mycelium set both variables.

`needs.min_device_memory_gb` is a hard minimum for the card a job gets. Leave it out unless the model can't run on a smaller card. Until a run is measured, a GPU job holds its discrete card whole, and `memory_gb` sizes only a unified-memory host's first run, where it adds to `host_memory_gb` in the one shared pool. Device exclusivity still lets CPU jobs use spare unified RAM. Measured peaks size every later run. When a job outgrows its expected peak and is stopped at the RAM reserve, it retries at double, capped where the host can offer more room than the failed run. A memory move without evidence of shortage leaves the estimate alone. `execution_cause.reason` names the pool and the bytes. A llama.cpp server as a sidecar of a job on one XPU card:

```yaml
run:
  command: [python, client.py]          # calls $MYCE_SIDECAR_LLAMA_URL
  sidecars:
    - name: llama
      command: [sh, -c, 'exec llama-server -m "$MYCE_MODEL_LLM" --host 127.0.0.1 --port "$MYCE_SIDECAR_PORT" -ngl 99']
      port: 0
      readiness: {path: /health, timeout: 15m}
needs: {platform: {required: [xpu]}, cpu_cores: 8, min_device_memory_gb: 18}
```

The server loads once per job, so put many requests in one job instead of submitting a job for each. Jobs can't share a resident model: each job's sidecar loads its own copy. Two jobs share one card only when both measured peaks fit, so keep a model on one card rather than splitting it across two.

Run `myce portability --adapter .mycelium/adapter.yaml --entry NAME` and `myce spec check --resolve --entry NAME .mycelium/adapter.yaml`. Fix gaps the resolver identifies. [Portability recipes](references/portability.md) cover backends, tools and locks.

Check for imports or data files missing from the frozen source scope by running
a short command locally from the project root:

```sh
myce spec check --smoke --entry NAME .mycelium/adapter.yaml -- python -c 'import app'
```

Smoke stages the worker's source and input overlay in a temporary directory,
then runs one plain command offline on macOS or Linux. Use installed tools or
a project-relative lock. Supply shared inputs with `local:` files. For locked
dependencies, pass `--package-cache DIR` before the adapter path and populate
the relevant `DIR/npm`, `DIR/uv` or `DIR/pixi` package cache with its tool
beforehand. Put uv-managed Python installations in `DIR/python`. Smoke
fails on a cache miss and needs no queue connection, file-store claim or
submission.

## 3. Save progress

Give long jobs a tested save and restore. Work without a checkpoint can start over after a departure, loss or preemption. Work with a checkpoint resumes from the last accepted generation after a sudden stop.

```sh
myce init --resumable --entry train --output metrics.json -- python train.py
```

Add `mycelium-client` to the job's environment or ship the helper with its source. Read the save before doing work. Check `checkpoint.due()` and `StopSignal` after each bounded unit. On a stop signal, save and exit promptly so the worker can publish the final generation. Only mark a job resumable after testing restoration.

[Checkpoint recipes](references/execution.md#checkpoints) cover JSON, PyTorch and arbitrary files, compatible targets, and accepted generations. [Run anywhere example](https://github.com/1kuna/mycelium/tree/main/docs/examples/run-anywhere) is a resumable PyTorch job.

## 4. Wait

Agents submit with `--notify TARGET` and hand back the job IDs. The [registered receiver](t3-binding.md) wakes the project for each submitted job after its pieces settle. Delivery is at least once: deduplicate on the event's `delivery_id`, which stays the same across retries and queue restarts. For an interactive session, use `myce wait JOB_ID`; the [waiting guide](references/waiting.md#wait) covers multiple jobs, Python and stalled calls.

## 5. Status and holds

`myce status` prints the fleet's state, one sentence and the next action. Use `myce status JOB_ID` for the job's current reason and next action from the queue's plan, `--json` for the job record, and `--history` for retained attempt evidence through the newest entry at the start of the read. A missing field is unknown. A worker that refused input staging for lack of storage leaves its compute capacity available to other jobs during the retry cooldown. Keep the same ID and key through a hold. Fix your inputs, requirements, lock or recipe. Send operator-owned holds to the host owner with the job ID, attempt and typed reason. Keep heavy work in the queue.

Finding `nas_path_files` or a `checkpoint_policy_unsupported` refusal names an older path being retired; switch as [inputs](references/submit.md#inputs) and [checkpoints](references/execution.md#checkpoints) say.

After a shared host yields to owner scheduling latency, fresh pressure readings govern when the job can run there again.

[Hold guide](references/waiting.md#holds) covers placement, capacity, preemption and retry evidence.

## 6. Results

`myce result JOB_ID --out DIR` fetches accepted files and verifies their size and SHA-256. Fetch before the default 72-hour retention expires and validate the content for your task. [Results](references/results.md) covers failed-attempt files, large outputs and standalone transfers.

For non-resumable work with `advanced: {worker_data: ephemeral}`, read
`worker_data_deletions["ATTEMPT"]` in `myce status JOB_ID --json`. The
receipt lists the worker's `machine`, verification time `at`, `removed`
scopes, and `verified: true`. `attempt_tree` covers the worker's staged
source, inputs, models, environment, outputs, checkpoints, scratch and logs.
`custody_payload` covers the local launch and result metadata. Check for
the receipt after the worker's next successful check-in. An absent receipt
means deletion is unconfirmed. Accepted queue files and logs follow their
usual retention.

## Control

Use `myce pause JOB_ID --reason TEXT`, `myce resume JOB_ID` and `myce cancel --wait JOB_ID`. Keep the original job ID. [Job control](references/control.md) covers running-job yield, owner pause and recovering a retained checkpoint.

[Execution features](references/execution.md) covers progress, sharing and extension checks. For fleet upgrades, approval sets the target. The queue updates first and workers converge on eligible check-ins. Use `myce status` to see the target, versions and blockers. For adding, leaving, maintaining or recovering machines, follow the [operations runbook](https://github.com/1kuna/mycelium/blob/main/docs/operations.md). Keep the fleet credential private. Report bugs with expected and observed behavior, release, job ID and attempt.
