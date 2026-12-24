---
name: mycelium
description: "Run a script, trials with different arguments, a test suite or any command from a project on your shared computers with `myce run -- COMMAND`, without a commit or setup. Also project jobs and GPU work, or agent prompts to a shared local model. Use before running anything heavy on your own machine, and when submitting, waiting for, fetching, prioritizing or troubleshooting a Mycelium job, creating or changing a `.mycelium/adapter.yaml` entry, or making work portable across machines."
---

# Mycelium

Give Mycelium a command and its real requirements. Mycelium chooses the machine, devices and start time.

```sh
myce run -- uv run python local-only/try.py --data /tmp/scene.json --out /tmp/result.json
myce run -- uv run python local-only/try.py --seed {} --out out/{}.json ::: 1 2 3
```

Run these from a project's root. The script and data can be uncommitted, ignored by Git or outside the project.

## Submit and get the result

| Work | Command |
| --- | --- |
| Anything you would run in a project: a scratch script, a trial, its full test suite | `myce run -- COMMAND ARGS` from the root of the Git checkout or worktree. No commit, entry or setup |
| The same command with different values | `myce run -- python try.py --seed {} --out out/{}.json ::: 1 2 3` |
| One-off that needs no project files, such as `uname -a` | `myce run --portable=false -- COMMAND ARGS`. It runs in an empty directory with the worker’s own tools. Without the flag, a command inside a checkout sends the whole project first |
| See where a command could run without submitting it | `myce run --resolve -- COMMAND ARGS` |
| Existing project, from its root | `myce run --wait` for its default or sole entry, or `myce run --wait --entry NAME` to select an entry |
| Job file | `myce spec check --resolve job.yaml` then `myce submit job.yaml`. Set `environment.lock_file` relative to the job file. For local inputs add `--files-from DIR` to both commands |
| Project or script without an entry | [Create one with `myce init`](setup-project.md#try-a-fresh-project-on-a-laptop) |

Use this before running anything heavy on your own machine. A project command runs the files as they are on disk with the project's locked tools, on whatever machine is free. It prints the command's output, returns its exit code, and puts the files the command wrote back where a local run would leave them, after a failure too. The result names the commit your uncommitted changes were on top of. Later edits don't reach a running job, and your index, branch and stash stay as they are. A file the command names is sent even if Git ignores it or it lies outside the project, such as `python local-only/try.py /tmp/scene.json`. Add `--input PATH` for another file or folder the script reads. It says how much it sends. Other ignored files are never sent. A new file that looks like a credential stops the submission, so add it to `.gitignore`. Write environment settings first, as in `myce run -- PYTHONPATH=src pytest`. Production jobs need committed source. [Files, trials, tools and systems](references/submit.md#run-a-project-command)

Commands are CPU-only by default. Use an entry for outputs, checks or arguments you reuse. Entries send the same on-disk files with the project's lock and output declarations. [Runnable examples](references/quickstart.md) · [Inputs, arguments and pieces](references/submit.md)

- **One job.** Use `myce run --summary --out DIR --entry NAME` for one outcome with verified outputs. Omit `--out` when you only need the exit code. Use `--wait` in place of `--summary` when you need live logs. For inline files, add `--output NAME` for each file. `--wait`, `--summary` and `--out` clear inherited `MYCE_NOTIFY`.
- **Same command on independent inputs.** Put the values after `:::` as above. In an entry use [pieces](references/submit.md#pieces-and-stages) with per-piece arguments and inputs. Wait once on the parent. Later pieces can use earlier pieces’ measured runtimes.
- **Several accepted jobs.** Submit with `myce run --id-only --entry NAME` or `myce run --id-only --key KEY -- COMMAND ARGS`. Check each exit and save each printed ID. Run one `myce wait --out DIR ID1 ID2 ...` in your local background command runner and request one report on exit. It waits through ordinary queue changes and reconnects, fetches verified outputs for succeeded jobs, and gives the next action for failures. It returns early for a hold you need to fix, or when only stalled jobs remain. If you lost the wait or the IDs, run `myce status --project PROJECT --since 24h` once for the counts and what failed or stalled. [Batch waits and optional webhooks](t3-binding.md)
- **Add a completion wake.** For an accepted job without a receiver, run `myce notify attach JOB_ID TARGET` using a registered name in its project. Repeating it returns the same delivery ID. [Completion wakes](t3-binding.md)
- **Fetch separately if needed.** Run `myce result JOB_ID --out DIR` within 72 hours by default. Mycelium checks each file's size and SHA-256. Check the content for the task. [Results and retention](references/results.md)
- **Recover an interrupted submission.** Keep the job ID and key. Repeat the same command with the same key and receiver if the reply was lost. Entries derive a key from the work and adopt the same job on repeat. For a deliberate rerun of identical work use a new `--key`. [Submission identity](references/submit.md#source-and-keys)
- **Many items with a shared model load.** On a single-writer v7 queue, upload immutable model and item files, then use `myce submit PIPELINE.yaml` with mailbox-aware stage commands. Use `myce wait --out DIR ID` once for the batch. Keep waiting on that ID if maintenance drains a resident between batches. On failure, read the grouped task/stage causes and inspect the indicated resident logs. Find individual IDs for results or cancellation in `pipeline_tasks` under `myce status ID --json`. [Pipeline YAML and resident protocol](https://github.com/1kuna/mycelium/blob/main/docs/v7/pipelines.md)

## Ask a shared local model

With [caller access](https://github.com/1kuna/mycelium/blob/main/docs/services.md#configure-a-caller-once) configured, run `python -m mycelium.agent` for the default model and 262144 tokens. Use `--model NAME` for another alias and its qualified streaming tool window. Add `--context TOKENS` for a specific size. In Python use `async with Workflow.from_installed(model) as scope`. Keep `~/.config/myce/caller.json` and `caller.token` outside the project and job inputs.

On fleets with the [agent gateway](https://github.com/1kuna/mycelium/blob/main/docs/services.md#shared-agent-chat), use the gateway HTTPS origin plus `/v1` as your OpenAI base URL and the caller bearer as your API key. Discover aliases with `GET /v1/models`. Send independent prompts as separate `POST /v1/chat/completions` requests. They can arrive together and share a model load. On a v7 gateway, retry HTTP 503 `not_ready` after `Retry-After` seconds.

On a v8 gateway, `--batch 'TASK'` keeps Codex and its local subagents in one workflow until exit. The `--idle-seconds` window starts after the last interactive chat turn. Workflow turns leave that deadline unchanged.

In Python, import `Workflow` from `mycelium.workflow`. Use `async with Workflow.from_installed(model) as scope` across dispatches and `async with scope.chat(messages) as reply` per conversation. For explicit access use `Workflow.open(base_url, api_key, model)` with the verified HTTPS origin plus `/v1`. The client waits for admission and renews the lease. Close the scope after the last turn. [Workflow example](https://github.com/1kuna/mycelium/blob/main/docs/services.md#shared-inference-for-a-workflow)

The gateway chooses the largest ready window qualified for the turn's features and considers cold matches when needed. For long prompts, set `context` to the total window including tools and replies. Check that one `coverage` entry in `GET /v1/models` covers the window and all features together. On 409 `context_capacity` (above native) or `no_qualified_recipe` (missing coverage), check `max_context`. A 422 `context_overflow` means the rendered turn needs more room.

For OCR, choose `image-png` or `image-jpeg` and send one base64 data URL as a user `image_url` within `max_image_pixels`. For `vision_unavailable`, check the gateway's Python `vision` extra. [Image example](https://github.com/1kuna/mycelium/blob/main/docs/services.md#qualified-image-input)

During a drain keep the scope and model name. An unpinned turn can move to another qualified device. On 409 `workflow_conflict`, retry after the competing workflow releases capacity. Direct clients can send `scope.headers` and `Prefer: wait=60` to hold their place. Allow the admission wait plus `max_turn_seconds` from `GET /v1/deployments` and network time. Retry a 503 only with `X-Mycelium-Admission: waiting`, which confirms the turn is still awaiting dispatch.

While a scope is open, use `await asyncio.to_thread(client.run_command, command, **options)` for blocking project work so lease renewal continues. Keep gateway and queue credentials on the coordinator.

If a job waits on a `qualified host sharing limit`, the model has reached the number of neighboring jobs tested on that host. Leave placement open to other eligible hosts. Independent requests to the same model can still share its slots.

## Report workflow friction

Use `myce feedback` when a Mycelium workflow is confusing, costly, blocked or
surprising, even if you completed it. You can send a report independently.
Use an authenticated HTTPS queue for remote reports. Loopback accepts HTTP.

```bash
myce feedback <<'JSON'
{"outcome":"Retrieve outputs for two finished jobs","observed":"I found the single-job result command before finding that wait accepts several IDs","impact":"I checked each job separately","topic":"batch results"}
JSON
```

Write short observations in `outcome`, `observed` and `impact`. Optional
fields are `expectation`, `workaround`, `job` (a Mycelium job ID),
`suggestion` (a hypothesis), and `topic` (a short workflow label for grouping).
Leave out credentials, customer content, private paths, prompts and raw logs.
Save the receipt. `received` means the queue stored it. `pending` means it is
saved on this client. A later report also attempts delivery, or run
`myce feedback flush` from the same account and queue profile when it is back.

## Make the job portable

Use `myce run --resolve -- ./program` to check a committed Linux or Mac binary. A universal Mac build can run on either matching Mac architecture. Incompatible workers show which build they need.

For a command such as `./measure`, commit an executable script with `#!/usr/bin/env python3` or `#!/usr/bin/env node` to use its project lock. For native builds, commit one matching source per supported backend. For example, `measure.c` supplies CPU, `measure.cu` supplies CUDA, `measure.sycl.cpp` supplies XPU and `measure.metal.mm` supplies Metal. Use `myce run --resolve -- ./measure` to see the build and missing tools for each route. Use `--gpu` or `--needs` for hard accelerator requirements. [Native builds and references](references/submit.md#ways-to-submit)

When repeating the command is safe, `myce run --qualify --reference result.txt=../expected.txt --summary --out ../accepted -- ./measure` tests unverified routes and runs once more on a verified route for the result. Omit `--out` for trials alone. In Python use `Client.from_installed().run_command(["./measure"], mode="qualify", references={"result.txt": "../expected.txt"}, out="../accepted")`. Use `mode="resolve"` to preview or omit the mode to run once.

Run `myce portability --all --summary` from the project root when creating or changing entries. Check each uncovered machine kind. Use `needs.platform` for a command that reads `MYCE_DEVICE`, or `variants` when commands, environments or checks differ. Lock dependencies for supported targets. Include CPU for accelerator work only if its output and performance are acceptable. Test each variant on native hardware and record justified exclusions.

Results computed with NumPy or SciPy can differ in the last digits between machines, because their maths library (OpenBLAS) picks its routines by processor. A Linux ARM job may run on a Mac too. When outputs must be the same bytes on every ARM Linux machine and Mac, set `OPENBLAS_CORETYPE=ARMV8` in the job's `run.env`. It made matrix-heavy jobs about 10% slower on one server and no slower on Macs. Nothing sets it for you. A job for Intel Linux starts only on a real Intel processor. If small differences in the last digits don't matter, add `advanced: {digits: any}`, and it may also start on a Mac that runs Intel Linux jobs.

For a registered extension, run `myce portability --extension NAME@VERSION --project PROJECT --summary`. Read each device's native check separately. Use `myce status --sections machines` to match HOST and DEVICE before running the suggested check with a fresh key. An unavailable device must wait. If automatic qualification fails after a pass, compare runtime paths in the job environment before rechecking. Ephemeral jobs have a private home directory. On no-retained-data workers a failed route stays blocked in memory until a successful recheck, fingerprint change or worker restart. `parity recorded` covers the project, extension name and machine kind. For missing parity, compare verified outputs before running the suggested `myce parity add` command.

For production, list explicit OS, architecture and platform targets whose output parity you've accepted. If a multi-variant extension waits on `parity_required`, compare the indicated kind, record approval, then repeat `myce wait` with the original IDs. Use `advanced.pin` only for a hard architecture or data residency requirement and record why. [Locks, variants, parity and smoke tests](references/portability.md)

Use `myce run --resolve --summary -- COMMAND ARGS` or `myce run --entry NAME --resolve --summary -- ARGS` with the intended inputs and class. Check `targets[].reason` for blockers and `resource_wait` for current constraints on an eligible route. Omit `--summary` for individual worker reports and command discovery. [Placement advice](references/portability.md)

For a resident pipeline in v8, run `myce spec check --resolve pipeline.yaml`. Every stage needs a route. Read `targets[].stage` and `findings`. Use uploaded file references on stages and tasks.

## Declare GPU and memory needs

Size inference from the nearest measured job with comparable model, precision, context and batch size. Read `memory_attempts[].memory_peak` in `myce status OLD_JOB_ID --json` and use the real peak without padding. On a discrete GPU without a comparable measurement, omit `memory_gb` for the first run so it can use one card's reachable capacity.

`needs.memory_gb` is device memory or CPU RAM. `needs.host_memory_gb` adds host RAM beside a GPU. They use the same pool on unified memory. If the workload can split across cards, declare the whole footprint with `needs.gpu.shardable: true` and split across `MYCE_GPU_COUNT`. [GPU recipes](references/gpu.md)

## Set priority when needed

Ordinary jobs use `normal`. Set `job_priority` on a job, project entry or whole pipeline in YAML. An explicit `myce run --priority` overrides the entry for a new submission. Use `--priority urgent` when the result is urgent and `--priority low` for spare capacity. Low work needs tested saves or `--preemptible` if starting over is safe. A long suite loses its progress each time, so leave it at `normal`. Change a live job with `myce priority JOB_ID --project PROJECT --priority urgent`. Reserve `--class interactive` for live services. [Classes and preemption](references/waiting.md#classes-and-preemption)

In v8 Python, pass the same scheduling options to `run_command` or `run_entry` for preview and submission. Use `priority="low", preemptible=True` for safe restarts on spare capacity. Use `class_="deadline", deadline=...` with an owner-set RFC3339 time. A wait timeout only detaches the caller.

## Save progress

For a command that already saves and restores local file checkpoints, use `myce run --resumable -- python train.py` or `client.run_command(["python", "train.py"], resumable=True)`. Use fresh runs for `--reference` comparisons. To keep this setting in the project, use `myce init --resumable --entry train -- python train.py` or follow the [checkpoint recipe](references/execution.md#checkpoints) for an existing adapter.

A move or interruption restarts work from the last accepted save, or from scratch. Restore before working and check `checkpoint.due()` and `StopSignal` between bounded units. Save and exit on a stop. New checkpoint writes and hashing extend the save allowance. The worker can end an inactive save after its allowance expires and keeps custody through exact exit. Set `checkpoint_grace` only when the job needs a hard time cap after SIGTERM. XPU saves remain cooperative.

Some machines can also move an ordinary ARM Linux CPU job that keeps no saves: its memory and files go along and it carries on where it was. Nothing in the job changes. Declare `targets: [{os: linux, arch: arm64, platform: cpu}]` to allow it, and set `network` only when the job needs it, since a job using the network stays. `myce status` says why a job stays. If it turns out to need something only the computer itself has (a file elsewhere on it, a local service, the network), it starts over there by itself, and that isn't counted as a failure. Where a machine's owner turned running copies on, such a job is also copied elsewhere while it runs, and carries on from its last copy if its computer dies. Its output then appears a little later, once the copy that holds it is safe. Such a save holds the job's memory and settings, so mark private work `advanced: {worker_data: ephemeral}`; that and production work are never saved this way.

Test a restore before declaring `resumable`. The Python helper's single-file PyTorch save can resume on any eligible target. Other saves stay on the writer's target by default. In v8, [declare both tested targets](references/execution.md#checkpoints) and their environment in a saved entry to allow a move. A realistic `advanced.wall_time` lets the job backfill room held for higher-ranked work.

## Handle a wait or failure

- **Failed.** Follow `next` in the completion event or `myce status JOB_ID`, then use `myce logs JOB_ID` for details. If a background build fails before attempt 1, check `execution_cause.code`, `detail_code` and `build_seconds` in `myce status JOB_ID --json`. An owner-fixable launch refusal fails the job, and the log ends with `mycelium: launch refused (CODE): ERROR` when logging is enabled. Fix all reported causes before resubmitting. Attached runs return the command's failure code when available. `myce wait` exits 1 for failure or cancellation and 5 when the wait stops for a fix or a stall. After fixing a hold, wait again with the same IDs.
- **Stalled.** The job has shown no CPU, disk, GPU, output or saved progress for far longer than finished runs of the same project and name took. It keeps running. Read `myce logs JOB_ID`. If it hangs, cancel it, fix the cause and resubmit. If it is working, continue with `myce wait --verbose IDS`. Give different commands different `--name` values so each is judged against its own history. Queueing, staging and waiting for room never count.
- **Timing.** In `myce status ID --json` a physical attempt’s `started_at` is queue receipt and `worker_started_at` uses the worker clock. Use `worker_setup` for elapsed staging and preparation. Clocks can differ.
- **Queued.** Keep the ID and key. Refresh `myce status JOB_ID` before reporting a delay. Read `hold.next` and `hold.owner` in `--json`. For an `after:` job, `dependency.ready_at` marks when the queue bound the upstream outputs. Compare it with `queued` and `assigned_at` to separate dependency wait from time awaiting a grant. Act on consumer holds, send operator holds to the operator and let Mycelium clear its own holds.
- **Idle hardware with waiting work.** Run `myce health --summary` for grouped queue waits, individual repairs and device obstacles. Use `myce status --sections idle` for each slot's owner and next action. Only a verified capacity change shows what could start now. Respect project and class restrictions.
- **Someone wants to see it.** Tell them to run `myce watch`, which opens a live, read-only picture of every computer and job. For your own checks use `myce status`.
- **Worker launch busy.** The job stays queued. Mycelium prefers another eligible worker and can retry a sole eligible route on a normal placement pass. Operators can see worker launch refusals in `myce health`.
- **Paused.** Follow the status reason before using `myce resume JOB_ID`. An interrupted wait leaves the job running.

[Holds and failure recovery](references/waiting.md) · [Pause, resume or cancel](references/control.md) · [Execution and ephemeral data](references/execution.md)

[CLI and skill setup](setup-project.md) · [Warm Go build cache](references/go-cache.md) · [Model services](https://github.com/1kuna/mycelium/blob/main/docs/services.md) · [Fleet operations](https://github.com/1kuna/mycelium/blob/main/docs/operations.md)
