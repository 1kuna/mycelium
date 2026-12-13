---
name: mycelium
description: "Use for fleet compute. Make jobs portable, submit work, size GPU and memory needs, checkpoint, diagnose waits and failures, control jobs and fetch results."
---

# Mycelium

You make each job able to run on every machine it truthfully can: a variant for every platform that gives acceptable results, a shardable split where the code allows one, its true peak memory, and checkpoints. Mycelium owns placement and timing: it chooses the machine, cards and start time for the fastest finish, so free memory and idle cards are its inputs, not your plan.

## 1. Make the job portable

From the project root, `myce run --entry NAME --notify TARGET` submits an existing entry. Use the project's [registered receiver](t3-binding.md). For a new project, [set up the CLI or Python client](setup-project.md) and [create an entry](#2-submit).

- Include every backend that gives acceptable results, even if slower. One command can use `needs: {platform: [cuda, xpu, metal, cpu]}` and read `MYCE_DEVICE` (`cuda:0`, `xpu:0`, `mps`, `cpu`). Use `variants` when commands, environments or checks differ.
- Lock dependencies for Linux x86_64 and aarch64 and macOS arm64. Windows PCs take a `target: {os: windows, arch: amd64, platform: cpu}` variant and, through WSL2, Linux amd64 CPU or CUDA work.
- Run each variant on real hardware at least once. Narrow a test with `myce run --entry NAME --platform metal`. Record the reason for each excluded target.
- For production, list explicit targets only for machine kinds whose output parity you've accepted. Compare output on a new kind, then run `myce parity add --project PROJECT --work extension:NAME --kind OS/ARCH/PLATFORM --evidence JOB_ID`.
- Remove unnecessary machine lists and target restrictions. Use `advanced.pin` only for architecture or data residency, with the reason. [Locks, variants, pins and smoke tests](references/portability.md)

Declare every platform you know the job supports, then check those declarations before submitting. Platforms you missed show only after submission ([Widen coverage](#3-widen-coverage)).

```sh
myce portability --entry NAME            # declared targets and why each matching host admits or refuses
myce spec check --resolve --entry NAME   # eligible targets and tools still to verify
myce spec check --smoke --entry NAME .mycelium/adapter.yaml -- python -c 'import app'
```

Smoke runs a plain entry offline with its frozen lock. For cached dependencies, add `--package-cache DIR` before the adapter path. [Prepare the cache](references/portability.md#smoke-test-the-frozen-source)

## 2. Submit

In a fresh project, create the adapter with `myce init --entry report --output report.json -- python scripts/report.py`. By default it runs committed `HEAD`. Commit the source and lock, ignore `.mycelium/receipts/` and the results directory, and write declared outputs inside the job folder. Test locally with `myce dev -- sh`.

Rehearse storage with `myce dev --workers 3 --storage three -- sh`. Use `single` with one worker or `nas` or `part-time` with five. Domains are simulated on temporary local disk. **One copy · no failover** means losing that base loses access to the files.

Changes for `no-retained-data` workers

- Interactive workers and hosts with a shared profile use this role automatically. On Linux and macOS, operators can select it on a stopped worker with `myce install worker --storage-role no-retained-data`. Windows personal workers use the app's On/Off switch.
- These workers lend compute, skip prewarming and stay out of storage bases and fleet caches. Each grant stages its inputs and builds its own environments, including public packages.
- The worker waits for process exit and queue acceptance or abandonment before removing the attempt tree. Pending results survive disconnects. Interrupted deletion resumes on restart.
- Declare disk needs for inputs, scratch, checkpoints and outputs. Placement includes the cold build and staged copies above the disk floor and routes oversized jobs to other eligible hosts.

Submit independent `pieces` together and chain dependent stages with `after`. Reserve `--class interactive` for live services. [Examples](references/quickstart.md) · [Inputs, keys, environments, isolation and pieces](references/submit.md) · [Classes](references/waiting.md#classes-and-preemption)

For [local coding with Codex](https://github.com/1kuna/mycelium/blob/main/docs/services.md#run-codex-on-the-shared-model) on macOS or Linux, install Codex CLI and the Python client's `agent` extra. From the authorized project run `python -m mycelium.agent --origin "$HTTPS_ORIGIN" --cert "$GATEWAY_CERT_FILE" --key "$CALLER_KEY_FILE"`. Keep the caller file private outside the project. Codex resolves trust, sandboxing, networking and approvals as in a native session. Attach an authorized Codex server with `--mcp NAME`.

Set `model_reasoning_effort = "xhigh"` in Codex's `config.toml`, append `-c model_reasoning_effort=xhigh` for one launch, or change effort in Codex per turn. `none`, `low`, `high` and `xhigh` pass through. The template defaults to high. The adapter reports mappings on stderr (`minimal` to low, `medium` to the template default high, `max` and `ultra` to xhigh). High and xhigh change the model instruction and share the same token budget.

Reasoning and visible output share the context left after the rendered prompt and tools, subject to any lower limit from Codex or the deployment. If Codex reports `max_output_tokens`, request a smaller step. After a stream interruption, inspect completed actions and the worktree. Continue once in the open session or, for ephemeral `--batch`, start a fresh batch in that checkout with the remaining work and checks.

For local agents on a fleet offering the [shared agent gateway](https://github.com/1kuna/mycelium/blob/main/docs/services.md#shared-agent-chat), set the OpenAI base URL to its HTTPS origin plus `/v1`, the API key to the caller bearer, and trust its certificate. Send `POST /v1/chat/completions` with `model: "qwen4-35b-a3b"` and `reasoning_effort` set to `none`, `low`, `high` or `xhigh`. Each request gets 256K usable context from the interactive DFlash 2 pool, and clients share its capacity automatically.

An ordinary chat starts a released model on demand. On HTTP 503 `not_ready`, wait `Retry-After` seconds and retry the complete turn with the same model and conversation. Each engine stays loaded for two hours after its last turn by default. Higher-ranked work can reclaim it earlier once all active turns finish. The next ordinary chat can reload it.

Check `state` (`released`, `loading`, `resident`, `draining`), ready `replicas`, `slots` and `context` on the model’s row in `GET /v1/deployments?resident_only=1`. For a resident-only turn, send its fresh, nonempty `resident_allocation` as `X-Mycelium-Resident-Only`. On HTTP 409 `resident_unavailable`, repeat preflight. Reads and pinned turns never trigger loading.

[Gateway operators](https://github.com/1kuna/mycelium/blob/main/docs/services.md#chat-gateway) run `python -m mycelium.serving` with a private stable `--state-file` and one `--idle-seconds` setting for all models. Send `{"model":"chat","replicas":2,"queue":true}` to `PUT /v1/replicas` for a ceiling of two engines. Without `queue: true`, a positive count requests immediate allocation once. On HTTP 409 read `error.available` and `error.message`. Zero releases the pool. Serve the TLS leaf first in the certificate chain.

To release one engine, read its `id`, `in_flight` requests and `streams` in the model’s `engines` array on `GET /status` or `GET /v1/deployments`. Send `POST /v1/drain` with `{"model":"chat","engine":"CHILD_ID"}`. It fences new turns, waits for all slots to finish, requests release and reports `drained`. Use `only_if_idle: true` for an immediate 409 on a busy engine. Scheduler drains can supply `hold_id` and `hold_until` (Unix seconds) to suppress reload until expiry or `POST /v1/resume` with that model and hold ID.

On a gateway with [model deployment](https://github.com/1kuna/mycelium/blob/main/docs/services.md#deploy-from-a-hugging-face-link) enabled, send an authenticated `PUT /v1/deployments` with `model` (alias), `repo` (official Hugging Face GGUF URL), full commit `revision`, per-agent `context`, optional `quantization`, and either `replicas` or `slots`. Use the returned alias for chat. Check `GET /v1/deployments` for ready slots. Resize with `PUT /v1/replicas`. Zero releases the pool and removes an on-demand alias. On refusal read `error.code`, `error.available` and `error.message`.

On workers with a macOS plain-job account pool, each attempt gets a fresh UID. Use declared outputs or checkpoints to pass files between attempts.

For cleanup, read `.myce-job-monitor` in the attempt root as the worker account. Accept the [launch monitor inheritance guarantee](https://github.com/1kuna/mycelium/blob/main/docs/native-isolation.md#launch-monitor-guarantee) only when `PID` and `Birth` (decimal process unique ID) match the live monitor, `SupervisorVersion` and `SupervisorCodeHash` (macOS CDHash) match a trusted build, and `MonitorIsolated` is true. Refuse missing, unreadable, incomplete or mismatched receipts, including older records with only PID and birth.

Keep the job ID and submission key. After an unconfirmed submission, repeat the same command with the same key. Fix all submission findings together.

## 3. Widen coverage

A machine that cannot take your job points to a gap in the job. After submitting, read `portability.blocked[]` in `myce status JOB_ID --json`: each entry names a machine that turned the job away, its cause (`missing_variant` or `restrictive_pin`) and its execution `targets`. `variant_advice` in status and wait gives counts and suggested actions, and `myce health --project PROJECT` totals blocked jobs per machine. Add and test missing variants, relax unnecessary pins or correct the peak. Recheck with `--resolve` before submitting updated work. Lending, memory and disk actions in that output belong to the machine's operator.

## 4. Declare GPU and memory needs

Declare what the job truly needs; Mycelium matches it to machines. When only one machine fits, add variants or a shardable split if the job can use them, or shrink it only when the smaller job gives acceptable results.

For new inference work, start from your project's nearest measured **inference** job with comparable model, precision, context and batch size. Read `memory_attempts[].memory_peak` in `myce status OLD_JOB_ID --json` (`pools_gb` per pool, `combined_host_gb` on unified memory). Use the real peak without padding.

- **Discrete GPUs.** With no comparable measurement, leave `memory_gb` out: the first run takes one card's reachable capacity and its measured peak sizes later runs.
- `needs.memory_gb` is total device memory, or RAM for CPU work. `needs.host_memory_gb` adds host RAM beside a GPU. Both share one pool on unified memory. Set hard minimums only when required.
- Batch requests through one loaded model. If the model can split across cards, set `needs.gpu.shardable: true`, declare the whole footprint, and split across `MYCE_GPU_COUNT`; Mycelium gives it the fewest cards that hold it. [GPU recipes](references/gpu.md)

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

## 8. Results

Fetch within 72 hours with `myce result JOB_ID --out DIR`. Mycelium verifies size and SHA-256. Check the content for your task. [Results](references/results.md)

[Pause, resume or cancel](references/control.md) · [Ephemeral data, progress and checks](references/execution.md)

Keep the fleet credential private. Before reinstalling a worker, run `myce leave` and wait for its job trees to exit. Use release approval for upgrades while jobs run. [Join, leave and upgrade](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#install-and-upgrade)
