---
name: mycelium
description: "Use for fleet compute. Make jobs portable, submit work, size GPU and memory needs, checkpoint, diagnose waits and failures, control jobs and fetch results."
---

# Mycelium

You make each job able to run on every machine it truthfully can: a variant for every platform that gives acceptable results, a shardable split where the code allows one, its true peak memory, and checkpoints. Mycelium owns placement and timing: it chooses the machine, cards and start time for the fastest finish, so free memory and idle cards are its inputs, not your plan.

## 1. Make the job portable

From the project root, `myce run --entry NAME --notify TARGET` submits an existing entry. Use the project's [registered receiver](t3-binding.md). For a new project, [set up the CLI or Python client](setup-project.md) and [create an entry](#2-submit).

- Include every backend that gives acceptable results, even if slower. One command can use `needs: {platform: [cuda, xpu, metal, cpu]}` and read `MYCE_DEVICE` (`cuda:0`, `xpu:0`, `mps`, `cpu`). Use `variants` when commands, environments or checks differ.
- Lock dependencies for Linux x86_64 and aarch64 and macOS arm64, with SHA-256 hashes (`uv.lock`, or `uv pip compile --generate-hashes`). An [ephemeral](references/execution.md#ephemeral-worker-data) job with an unhashed lock installs its whole environment in every attempt, which can exhaust a production start window. Windows PCs take a `target: {os: windows, arch: amd64, platform: cpu}` variant and, through WSL2, Linux amd64 CPU or CUDA work.
- Run each variant on real hardware at least once. Narrow a test with `myce run --entry NAME --platform metal`. Record the reason for each excluded target.
- For production, list explicit targets only for machine kinds whose output parity you've accepted. Compare output on a new kind, then run `myce parity add --project PROJECT --work extension:NAME --kind OS/ARCH/PLATFORM --evidence JOB_ID`.
- Remove unnecessary machine lists and target restrictions. Use `advanced.pin` only for architecture or data residency, with the reason. [Locks, variants, pins and smoke tests](references/portability.md)

Declare every platform you know the job supports, then check those declarations before submitting. Platforms you missed show only after submission ([Widen coverage](#3-widen-coverage)).

```sh
myce portability --entry NAME            # declared targets and why each matching host admits or refuses
myce spec check --resolve --entry NAME   # eligible targets and tools still to verify
myce spec check --smoke --entry NAME .mycelium/adapter.yaml -- python -c 'import app'
```

On a terminal queue, health also reports the age and sequence of the latest
published queue backup and any current backup refusal. The record-retention
section reports the seven-day cutoff, the last pass, jobs still to scan in the
current pass, and how many families retired or were deferred.

Smoke runs a plain entry offline with its frozen lock. For cached dependencies, add `--package-cache DIR` before the adapter path. [Prepare the cache](references/portability.md#smoke-test-the-frozen-source)

## 2. Submit

In a fresh project, create the adapter with `myce init --entry report --output report.json -- python scripts/report.py`. By default it runs committed `HEAD`. Commit the source and lock, ignore `.mycelium/receipts/` and the results directory, and write declared outputs inside the job folder. Test locally with `myce dev -- sh`.

Porting an r6.77 job: move `advanced.diagnostics` reports into `advanced.keep_on_failure` ([kept files](references/results.md#keep-files-on-failure)), and read scratch from `MYCE_SCRATCH_DIR`, not `.scratch` in the work folder ([attempt folder](references/execution.md#attempt-folder)). Folder and glob outputs skip the staged inputs listed in `.myce-inputs.json`. Status reads `release_confirmed` where it read `execution_release` and has no `storage_attempts` ([reply fields](references/waiting.md#job-reply-fields)).

Rehearse storage with `myce dev --workers 3 --storage three -- sh`. Use `single` with one worker or `nas` or `part-time` with five. Domains are simulated on temporary local disk. **One copy · no failover** means losing that base loses access to the files.

Changes for `no-retained-data` workers

- Interactive workers and hosts with a shared profile use this role automatically. On Linux and macOS, operators can select it on a stopped worker with `myce install worker --storage-role no-retained-data`. Windows personal workers use the app's On/Off switch.
- These workers lend compute, skip prewarming and stay out of storage bases and fleet caches. Each grant stages its inputs and builds its own environments, including public packages.
- The worker waits for process exit and queue acceptance or abandonment before removing the attempt tree. Pending results survive disconnects. Interrupted deletion resumes on restart.
- Declare disk needs for inputs, scratch, checkpoints and outputs. Placement fits the cold build and staged copies into each worker's storage reservation and routes oversized jobs to other eligible hosts.

Set priority on your own job across all projects within its class group. Use `myce run --priority urgent --entry NAME --notify TARGET` when you need the result now. The default is `normal`. Use `--priority low` for spare capacity. Low ordinary work yields as soon as higher-priority work needs its room. Test restores and declare `resumable`, or pass `--preemptible` if starting over is safe.

Change a live job with `myce priority JOB_ID --project PROJECT --priority urgent` (or `normal` or `low`). Use the parent ID for pieces. The next plan uses the new level with the same ID and submission key. Check `myce status JOB_ID`. Leave other projects' jobs alone.

Submit independent `pieces` together and chain dependent stages with `after`. Reserve `--class interactive` for live services. [Examples](references/quickstart.md) · [Inputs, keys, environments, isolation and pieces](references/submit.md) · [Classes](references/waiting.md#classes-and-preemption)

For [local coding with Codex](https://github.com/1kuna/mycelium/blob/main/docs/services.md#run-codex-on-the-shared-model) on macOS or Linux, install Codex CLI and the Python client's `agent` extra. From the authorized project run `python -m mycelium.agent --origin "$HTTPS_ORIGIN" --cert "$GATEWAY_CERT_FILE" --key "$CALLER_KEY_FILE"`. Keep the caller file private outside the project. Codex resolves trust, sandboxing, networking and approvals as in a native session. Attach an authorized Codex server with `--mcp NAME`.

Set `model_reasoning_effort = "xhigh"` in Codex's `config.toml`, append `-c model_reasoning_effort=xhigh` for one launch, or change effort in Codex per turn. `none`, `low`, `high` and `xhigh` pass through. The template defaults to high. The adapter reports mappings on stderr (`minimal` to low, `medium` to the template default high, `max` and `ultra` to xhigh). High and xhigh change the model instruction. Reasoning has no token budget at any effort.

Reasoning and visible output share the context left after the rendered prompt and tools, subject only to a limit Codex itself sets. If Codex reports `max_output_tokens`, request a smaller step. After a stream interruption, inspect completed actions and the worktree. Continue once in the open session or, for ephemeral `--batch`, start a fresh batch in that checkout with the remaining work and checks.

For local agents on a fleet offering the [shared agent gateway](https://github.com/1kuna/mycelium/blob/main/docs/services.md#shared-agent-chat), set the OpenAI base URL to its HTTPS origin plus `/v1`, the API key to the caller bearer, and trust its certificate. Send `POST /v1/chat/completions` with `model: "qwen4-35b-a3b"` and `reasoning_effort` set to `none`, `low`, `high` or `xhigh`. Each request gets 256K usable context from the interactive DFlash 2 pool, and clients share its capacity automatically.

An ordinary chat starts a released model on demand. On HTTP 503 `not_ready`, wait `Retry-After` seconds and retry the complete turn with the same model and conversation. Each engine stays loaded for two hours after its last turn by default. Higher-ranked work can reclaim it earlier once all active turns finish. The gateway may also release idle engines when their memory would let waiting work fit and no peer can take it. Reload pauses for two minutes during that handoff. The next ordinary chat can reload it.

Check `state` (`not_loaded`, `loading`, `loaded`, `draining`), `requests_serving`, `requests_waiting` and `context` on the model’s row in `GET /v1/deployments?resident_only=1`. For a resident-only turn, send its fresh, nonempty `resident_allocation` as `X-Mycelium-Resident-Only`. On HTTP 409 `resident_unavailable`, repeat preflight. Reads and pinned turns never trigger loading.

[Gateway operators](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#upgrade-shared-chat) upgrade every registered agent first with `python -m mycelium.agent_clients agent-clients.json --upgrade "$RELEASE_SHA"`. Finish old sessions and relaunch upgraded agents before switching. Pass the same private interpreter inventory to `python -m mycelium.serving --agent-clients agent-clients.json`. Startup rejects outdated or unreachable agents. Use a stable private `--state-file` and one `--idle-seconds` setting for all models. Serve the TLS leaf first in the certificate chain.

To release one engine, read its `id`, `in_flight` requests and `streams` in the model’s `engines` array on `GET /status` or `GET /v1/deployments`. Send `POST /v1/drain` with `{"model":"chat","engine":"CHILD_ID"}`. It fences new turns, waits for all turns to finish, requests release and reports `drained`. Use `only_if_idle: true` for an immediate 409 on a busy engine. Scheduler drains can supply `hold_id` and `hold_until` (Unix seconds) to suppress reload until expiry or `POST /v1/resume` with that model and hold ID.

On a gateway with [model deployment](https://github.com/1kuna/mycelium/blob/main/docs/services.md#deploy-from-a-hugging-face-link) enabled, send an authenticated `PUT /v1/deployments` with `model` (alias), `repo` (official Hugging Face GGUF URL), full commit `revision`, per-request `context` and optional `quantization`. Use the returned alias for chat. Check `GET /v1/deployments` for readiness. On refusal read `error.code`, `error.available` and `error.message`.

On workers with a macOS plain-job account pool, each attempt gets a fresh UID. Use declared outputs or checkpoints to pass files between attempts.

For cleanup, read `.myce-job-monitor` in the attempt root as the worker account. Accept the [launch monitor inheritance guarantee](https://github.com/1kuna/mycelium/blob/main/docs/native-isolation.md#launch-monitor-guarantee) only when `PID` and `Birth` (decimal process unique ID) match the live monitor, `SupervisorVersion` and `SupervisorCodeHash` (macOS CDHash) match a trusted build, and `MonitorIsolated` is true. Refuse missing, unreadable, incomplete or mismatched receipts, including older records with only PID and birth.

Keep the job ID and submission key. After an unconfirmed submission, repeat the same command with the same key. Other keys from the same checkout can still submit while a transfer is stalled. Fix all submission findings together.

## 3. Widen coverage

A machine that cannot take your job points to a gap in the job. After submitting, read `portability.blocked[]` in `myce status JOB_ID --json`: each entry names a machine that turned the job away, its cause (`missing_variant` or `restrictive_pin`) and its execution `targets`. The submit receipt’s `portability.comparisons`, `variant_advice` in status and wait, and `myce health --project PROJECT` show what adding each missing kind could change. Read the before and after start counts for the same queue snapshot and the jobs added or displaced by tier. Each change is priced separately. Never add the estimates together. Check the lock, smoke test and outputs, plus production parity and checkpoint restore where listed. Host and accelerator peaks are reported separately when measured. Add and test missing variants, relax unnecessary pins or correct the peak. Recheck with `--resolve` before submitting updated work. Lending, memory and disk actions in that output belong to the machine's operator.

For a long wait, `myce health --project PROJECT` shows the oldest ready job and each protected opening. Check how many holders still count against it. A command can finish while cleanup still holds resources. A new check-in deadline alone shows no progress.

Fleet-wide `myce health` shows the remaining room on each idle device and CPU
pool after planned starts. Read the first feasible job or the ranked obstacles,
including untested backends, measured shortages, dependencies and protected
starts. A scheduling mistake names a feasible job the planner omitted. A
listed change is an isolated fit check for that job. For machine-readable
output, use `myce health --json` or `myce status --sections idle --json`.

## 4. Declare GPU and memory needs

Declare what the job truly needs; Mycelium matches it to machines. When only one machine fits, add variants or a shardable split if the job can use them, or shrink it only when the smaller job gives acceptable results.

For new inference work, start from your project's nearest measured **inference** job with comparable model, precision, context and batch size. Read `memory_attempts[].memory_peak` in `myce status OLD_JOB_ID --json` (`pools_gb` per pool, `combined_host_gb` on unified memory). Use the real peak without padding.

- **Discrete GPUs.** With no comparable measurement, leave `memory_gb` out: the first run takes one card's reachable capacity and its measured peak sizes later runs.
- `needs.memory_gb` is total device memory, or RAM for CPU work. `needs.host_memory_gb` adds host RAM beside a GPU. Both share one pool on unified memory. Set hard minimums only when required.
- Batch requests through one loaded model. If the model can split across cards, set `needs.gpu.shardable: true`, declare the whole footprint, and split across `MYCE_GPU_COUNT`; Mycelium gives it the fewest cards that hold it. [GPU recipes](references/gpu.md)

## 5. Save progress

For an existing adapter, follow the [checkpoint recipe](references/execution.md#checkpoints). In a fresh project without an adapter, use `myce init --resumable --entry train -- python train.py`.

A move or interruption restarts work from the last accepted save, or from scratch. Restore before working and check `checkpoint.due()` and `StopSignal` between bounded units. Save and exit on a stop. New checkpoint writes and hashing extend the save allowance. The worker can end an inactive save after its allowance expires and keeps custody through exact exit. Set `checkpoint_grace` only when the job needs a hard time cap after SIGTERM. XPU saves remain cooperative.

Test a restore before declaring `resumable`. A resume stays on the target that wrote the save unless you declare tested `resume_compatibility`, so test restores across targets to keep every machine open. The Python helper's single-file PyTorch save can resume on any eligible target. A realistic `advanced.wall_time` lets the job backfill room held for higher-ranked work.

## 6. Wait

With `--notify TARGET`, hand back the IDs and let completion wake the project once all pieces settle. Deduplicate by `delivery_id`. If `give_up_at` expires, the saved holds describe the previous wait. Follow the completion’s top-level `next` for recovery. Once all blockers clear, resubmit with a new key, a fresh time window and `--supersedes JOB_ID`. For interactive work use `myce wait JOB_ID`, which exits 1 on failure or cancellation. A failed or lost wait never cancels the job; only Ctrl-C during `myce extension check` cancels its check job. Repeat an unconfirmed extension check with the same digest, host, platform, device, timeout and reservation choice to recover its queued or retained job.

## 7. Read why a job waits or stopped

**Before relaying a delay, run `myce status JOB_ID` again.** Quote the ID, client time, state, start count and current reason. A granted attempt can fail to start. Read `--json` for `hold`, `execution_cause` and `portability`, or `--history` for past attempts. For the exact extension a job ran, running or finished, read `extension.digest` ([reply fields](references/waiting.md#job-reply-fields)).

Wait, attached runs, log followers, Python waits, extension checks and health show the same `hold` with `code`, `owner`, `detail`, `next` and `deadline`. Parents group identical child holds by count in `piece_holds`.

- **Paused** work stays paused until `myce resume JOB_ID` or the pause expires. For `needs_you`, fix what `hold.detail` names and read `myce logs JOB_ID` before resuming.
- **Queued** work is alive: keep its ID and key, resubmit nothing, and follow `hold.next` for `consumer` holds. For `mycelium`, wait for automatic action by `deadline`. Send `operator` holds to the operator with the job ID. Repeated macOS account repair failures need investigation and have no forecast.
- **Upstream failure or cancellation** before launch: follow the job’s top-level `next` to recover the producer’s outputs if the work is still needed.
- **Environment build failed** before the first attempt? Read the finding and installer exit in `myce status JOB_ID`, then the installer output in `myce logs JOB_ID` if logging is enabled.
  If status says `uv.lock` has invalid TOML, regenerate the lock and resubmit.
- **Waiting for the package registry** during a background uv build? Keep the job ID. The worker retries the same installer step to check for recovery, and a worker with the environment ready can still run the job.
- **Extension qualification failed** during launch? Read the failing attempt’s check output with `myce logs JOB_ID` if logging is enabled.
- **A plain macOS job grant overlaps protected worker storage.** The affected route waits for new worker evidence. Correct the worker’s storage layout and restart the worker to make the route eligible again.
- **Failed** work: do the `next:` line `myce status JOB_ID` prints. A launch refused for a cause in your job (save, input, lock, working folder) fails it. With logging enabled, the log ends `mycelium: launch refused (CODE): ERROR`.
- **Worker launch busy**: Mycelium keeps the job queued and prefers another eligible worker. A sole eligible route can retry on a normal placement pass. The operator can see worker launch refusals in `myce health`.

[Holds and failures](references/waiting.md)

## 8. Results

Fetch within 72 hours with `myce result JOB_ID --out DIR`. The queue can expire a finished family after 7 days, once release is confirmed and retention for its receipts has elapsed. After expiry, `myce status`, `myce logs` and keyed repeats no longer find it. Mycelium verifies size and SHA-256. Check the content for your task. [Results](references/results.md)

[Pause, resume or cancel](references/control.md) · [Ephemeral data, progress and checks](references/execution.md)

Keep the fleet credential private. Use `python3 scripts/v7-deploy.py DEPLOY_CONFIG` from the signing Mac for busy fleet upgrades. Add `--prepare-only` to qualify and publish while the queue is down. Retry from the same commit and ledger. Check fresh binary and service reports separately in `myce status --sections machines`. Apply pending service changes that need a stopped worker in a maintenance window after `myce leave` and job exit. [Rolling fleet upgrades](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#rolling-fleet-upgrades)

On Windows, install the x64 MSI with WSL2 available and leave **Launch Mycelium** ticked on the finish page. Enter the 12-character code from `myce invite --app` (single use, 15 minutes). The app finds the fleet on the local network; off that network, use `myce invite --app --queue HOST` for a code ending in `@HOST:PORT`. Keep the suggested **Storage drive** or select another, then click **Join fleet** and watch each step. Enrollment starts **Off**. Click **Turn On** to take work. [Personal worker setup](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#4-add-each-other-machine)
