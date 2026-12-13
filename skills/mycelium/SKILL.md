---
name: mycelium
description: "Use for fleet compute. Make jobs portable, submit work, size GPU and memory needs, checkpoint, diagnose waits and failures, control jobs and fetch results."
---

# Mycelium

## 1. Run every job on every machine it can

From the project root, `myce run --entry NAME --notify TARGET` submits an existing entry to any machine it fits. Use the project's [registered receiver](t3-binding.md). For a new project, [set up the CLI or Python client](setup-project.md) and [create an entry](#2-submit).

- Include every backend that gives acceptable results, even if slower. One command can use `needs: {platform: [cuda, xpu, metal, cpu]}` and read `MYCE_DEVICE` (`cuda:0`, `xpu:0`, `mps`, `cpu`). Use `variants` when commands, environments or checks differ.
- Lock dependencies for Linux x86_64 and aarch64 and macOS arm64. Windows PCs take a `target: {os: windows, arch: amd64, platform: cpu}` variant and, through WSL2, Linux amd64 CPU or CUDA work.
- Run each variant on real hardware at least once. Narrow a test with `myce run --entry NAME --platform metal`. Record the reason for each excluded target.
- For production, list explicit targets only for machine kinds whose output parity you've accepted. Compare output on a new kind, then run `myce parity add --project PROJECT --work extension:NAME --kind OS/ARCH/PLATFORM --evidence JOB_ID`.
- Remove unnecessary machine lists and target restrictions. Use `advanced.pin` only for architecture or data residency, with the reason. [Locks, variants, pins and smoke tests](references/portability.md)

Check coverage before submitting:

```sh
myce health                              # idle capacity and how to use it
myce portability --entry NAME            # coverage, including new local variants
myce spec check --resolve --entry NAME   # eligible targets and tools still to verify
myce spec check --smoke --entry NAME .mycelium/adapter.yaml -- python -c 'import app'
```

Smoke runs a plain entry offline with its frozen lock. For cached dependencies, add `--package-cache DIR` before the adapter path. [Prepare the cache](references/portability.md#smoke-test-the-frozen-source)

## 2. Submit

In a fresh project, create the adapter with `myce init --entry report --output report.json -- python scripts/report.py`. By default it runs committed `HEAD`. Commit the source and lock, ignore `.mycelium/receipts/` and the results directory, and write declared outputs inside the job folder. Test locally with `myce dev -- sh`.

Submit independent `pieces` together and chain dependent stages with `after`. Reserve `--class interactive` for live services. [Examples](references/quickstart.md) · [Inputs, keys, environments, isolation and pieces](references/submit.md) · [Classes](references/waiting.md#classes-and-preemption)

For a shared chat model, run a [project HTTPS gateway](https://github.com/1kuna/mycelium/blob/main/docs/services.md#chat-gateway) with `python -m mycelium.serving`. Select its model in an OpenAI client. To prewarm capacity, send `PUT /v1/replicas` with the model and either `agents` or `replicas`. On HTTP 409 read `error.available` and `error.message` before requesting less.

For persistent capacity, send `{"model":"chat","replicas":2,"queue":true}` to `PUT /v1/replicas`. HTTP 202 reports ready and requested copies. Production comes first. Replicas can move resumable work and wait for non-saving work to finish. Repeat the request to check readiness.

Give each gateway a private, stable `--state-file`. To shrink, send a smaller positive count with `queue: true`. To change engine size, set the desired count with `queue: true`, then restart with the same file and the new job and slots. Allow room for both sets. Old engines serve until every replacement is ready and keep serving on startup failure. A queued pool survives clean shutdown. Set `replicas` to zero to release it. Serve the TLS leaf first in the certificate chain.

On a gateway with [model deployment](https://github.com/1kuna/mycelium/blob/main/docs/services.md#deploy-from-a-hugging-face-link) enabled, send an authenticated `PUT /v1/deployments` with `model` (alias), `repo` (official Hugging Face GGUF URL), full commit `revision`, per-agent `context`, optional `quantization`, and either `replicas` or `slots`. Use the returned alias for chat. Check `GET /v1/deployments` for ready slots. Resize with `PUT /v1/replicas`. Zero releases the pool and removes an on-demand alias. On refusal read `error.code`, `error.available` and `error.message`.

On workers with a macOS plain-job account pool, each attempt gets a fresh UID. Use declared outputs or checkpoints to pass files between attempts.

For cleanup, read `.myce-job-monitor` in the attempt root as the worker account. Accept the [launch monitor inheritance guarantee](https://github.com/1kuna/mycelium/blob/main/docs/native-isolation.md#launch-monitor-guarantee) only when `PID` and `Birth` (decimal process unique ID) match the live monitor, `SupervisorVersion` and `SupervisorCodeHash` (macOS CDHash) match a trusted build, and `MonitorIsolated` is true. Refuse missing, unreadable, incomplete or mismatched receipts, including older records with only PID and birth.

Keep the job ID and submission key. After an unconfirmed submission, repeat the same command with the same key. Fix all submission findings together.

## 3. Widen coverage

Read the submit reply, `variant_advice` in status and wait, and `myce health --project PROJECT`. Add and test missing variants, relax unnecessary pins or correct the peak. Recheck with `--resolve` before submitting updated work. Send lending, memory or disk actions to the machine owner or operator.

## 4. Declare GPU and memory needs

For new inference work, start from your project's nearest measured **inference** job with comparable model, precision, context and batch size. Read `memory_attempts[].memory_peak` in `myce status OLD_JOB_ID --json` (`pools_gb` per pool, `combined_host_gb` on unified memory). Use the real peak without padding.

- **Discrete GPUs.** With no comparable measurement, leave `memory_gb` out: the first run takes one card's reachable capacity and its measured peak sizes later runs.
- `needs.memory_gb` is total device memory, or RAM for CPU work. `needs.host_memory_gb` adds host RAM beside a GPU. Both share one pool on unified memory. Set hard minimums only when required.
- Batch requests through one loaded model on one shareable card. Shard only when no single card fits. Set `needs.gpu.shardable: true`, declare the whole footprint, and split across `MYCE_GPU_COUNT`. [GPU recipes](references/gpu.md)

## 5. Save progress

For an existing adapter, follow the [checkpoint recipe](references/execution.md#checkpoints). In a fresh project without an adapter, use `myce init --resumable --entry train -- python train.py`.

A move or interruption restarts work from the last accepted save, or from scratch. Restore before working and check `checkpoint.due()` and `StopSignal` between bounded units. Save and exit on a stop.

Test a restore before declaring `resumable`. A resume stays on the target that wrote the save unless you declare tested `resume_compatibility`, so test restores across targets to keep every machine open. The Python helper's single-file PyTorch save can resume on any eligible target. A realistic `advanced.wall_time` lets the job backfill room held for higher-ranked work.

## 6. Wait

With `--notify TARGET`, hand back the IDs and let completion wake the project once all pieces settle. Deduplicate by `delivery_id`. If `give_up_at` expires, the saved holds describe the previous wait. Follow the completion’s top-level `next` for recovery. Once all blockers clear, resubmit with a new key, a fresh time window and `--supersedes JOB_ID`. For interactive work use `myce wait JOB_ID`, which exits 1 on failure or cancellation.

## 7. Read why a job waits or stopped

**Before relaying a delay, run `myce status JOB_ID` again.** Quote the ID, client time, state, start count and current reason. A granted attempt can fail to start. Read `--json` for `hold`, `execution_cause` and `portability`, or `--history` for past attempts.

Wait, attached runs, log followers, Python waits, extension checks and health show the same `hold` with `code`, `owner`, `detail`, `next` and `deadline`. Parents group identical child holds by count in `piece_holds`.

- **Paused** work stays paused until `myce resume JOB_ID` or the pause expires. For `needs_you`, fix what `hold.detail` names and read `myce logs JOB_ID` before resuming.
- **Queued** work is alive: keep its ID and key, resubmit nothing, and follow `hold.next` for `consumer` holds. For `mycelium`, wait for automatic action by `deadline`. Send `operator` holds to the operator with the job ID. Repeated macOS account repair failures need investigation and have no forecast.
- **Upstream failure or cancellation** before launch: follow the job’s top-level `next` to recover the producer’s outputs if the work is still needed.
- **Environment build failed** before the first attempt? Read the finding and installer exit in `myce status JOB_ID`, then the installer output in `myce logs JOB_ID` if logging is enabled.
- **Failed** work: do the `next:` line `myce status JOB_ID` prints. A launch refused for a cause in your job (save, input, lock, working folder) fails it. With logging enabled, the log ends `mycelium: launch refused (CODE): ERROR`.

[Holds and failures](references/waiting.md)

### Lend capacity for a limited time

Before yielding a service, reserve room on its host for queued jobs. Use full IDs in start order and a future RFC3339 time with a UTC offset. Use the same expiry for the lender's pause so it requeues automatically even if the borrowers cannot start.

```sh
myce host reserve HOST JOB_ID_1 JOB_ID_2 --until "$UNTIL"
myce host status HOST
myce pause LENDER_ID --yield --project PROJECT --reason "lending capacity" --until "$UNTIL"
```

For a non-resumable lender, add `--confirm-restart` only if losing progress is acceptable. A previously resumed service that is already queued can go last in the reservation. A queued fan-out expands to its live pieces in order.

Each job must fit the host's registered capacity. The queue skips jobs waiting for upstream results or no longer compatible with the host. They keep their place and claim room only when eligible again.

One reservation per host protects the pending jobs' estimated room as it frees. The reservation waits for natural release. Normal rank and preemption apply to spare room and other hosts. Each confirmed start, cancellation or pause removes that job's claim. `myce status` shows the reservation ID, remaining jobs and expiry. To end it early use `myce host unreserve HOST RESERVATION_ID`. To end the lender's pause early use `myce resume LENDER_ID`.

## 8. Results

Fetch within 72 hours with `myce result JOB_ID --out DIR`. Mycelium verifies size and SHA-256. Check the content for your task. [Results](references/results.md)

[Pause, resume or cancel](references/control.md) · [Ephemeral data, progress and checks](references/execution.md)

Keep the fleet credential private. Before reinstalling a worker, run `myce leave` and wait for its job trees to exit. Use release approval for upgrades while jobs run. [Join, leave and upgrade](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#install-and-upgrade)
