---
name: mycelium
description: "Run commands and project jobs on your computers, get verified results, and handle completion or failure."
---

# Mycelium

Give Mycelium a command and its real requirements. Mycelium chooses the machine, devices and start time.

## Submit and get the result

| Work | Command |
| --- | --- |
| One-off using tools already on the workers | `myce run --wait -- COMMAND ARGS` |
| Existing project, from its root | `myce run` for its default or sole entry, or `myce run --entry NAME` to select an entry or pass it arguments |
| Project or script without an entry | [Create one with `myce init`](setup-project.md#try-a-fresh-project-on-a-laptop) |

A one-off runs in an empty job directory and is CPU-only by default. Use an entry for project files or dependencies. Entries normally send committed Git `HEAD` with the project's lock and output declarations. [Runnable examples](references/quickstart.md) · [Inputs, arguments and pieces](references/submit.md)

- **Get the answer now.** Without a receiver, an inline command streams logs by default. If `MYCE_NOTIFY` is set, pass `--wait` to stream logs and return the command's exit code. Use `myce run --out DIR` (add `--entry NAME` if needed) to wait and fetch a project's declared outputs. For inline files, add `--output NAME` for each file. Both `--wait` and `--out` override the inherited receiver.
- **Let completion wake the project.** Use `MYCE_NOTIFY`, or pass `--notify TARGET` if it isn't set. Entries use the adapter's project. For inline commands, use `myce run --project PROJECT -- COMMAND ARGS` so the queue looks up the receiver in that project. Inline commands otherwise use the `default` project. Add `--output NAME` to keep a file for retrieval on completion. Keep the job ID and hand it back. [Receiver setup and wake payload](t3-binding.md)
- **Fetch on completion.** Run `myce result JOB_ID --out DIR` on success, within 72 hours by default. Mycelium checks each file's size and SHA-256. Check the content for the task. Use `myce wait JOB_ID` for a submitted job when you need to wait in the shell. [Results and retention](references/results.md)
- **Recover an interrupted submission.** Keep the job ID and key. Repeat the same command with the same key and receiver if the reply was lost. Entries derive a key from the work and adopt the same job on repeat. For a deliberate rerun of identical work use a new `--key`. [Submission identity](references/submit.md#source-and-keys)

## Make the job portable

Declare every backend that gives acceptable results. Use `needs.platform` for a single command that reads `MYCE_DEVICE`, or `variants` when commands, environments or checks differ. Include CPU for accelerator work only if CPU output and performance are acceptable. Lock dependencies for the platforms you support, test each variant on native hardware and record why any platform is excluded.

For production, list explicit OS, architecture and platform targets whose output parity you've accepted. Use `advanced.pin` only for a hard architecture or data residency requirement and record why. [Locks, variants, parity and smoke tests](references/portability.md)

Use the submit receipt or `myce status JOB_ID` to see what would widen placement. When changing a recipe, `myce spec check --resolve --entry NAME` shows which declared targets fit. [Placement advice](references/portability.md)

## Declare GPU and memory needs

Size inference from the nearest measured job with comparable model, precision, context and batch size. Read `memory_attempts[].memory_peak` in `myce status OLD_JOB_ID --json` and use the real peak without padding. On a discrete GPU without a comparable measurement, omit `memory_gb` for the first run so it can use one card's reachable capacity.

`needs.memory_gb` is device memory or CPU RAM. `needs.host_memory_gb` adds host RAM beside a GPU. They use the same pool on unified memory. If the workload can split across cards, declare the whole footprint with `needs.gpu.shardable: true` and split across `MYCE_GPU_COUNT`. [GPU recipes](references/gpu.md)

## Set priority when needed

Ordinary jobs use `normal`. Use `--priority urgent` when the result is urgent and `--priority low` for spare capacity. Low work needs tested saves or `--preemptible` if starting over is safe. Change a live job with `myce priority JOB_ID --project PROJECT --priority urgent`. Reserve `--class interactive` for live services. [Classes and preemption](references/waiting.md#classes-and-preemption)

## Save progress

For an existing adapter, follow the [checkpoint recipe](references/execution.md#checkpoints). In a fresh project without an adapter, use `myce init --resumable --entry train -- python train.py`.

A move or interruption restarts work from the last accepted save, or from scratch. Restore before working and check `checkpoint.due()` and `StopSignal` between bounded units. Save and exit on a stop. New checkpoint writes and hashing extend the save allowance. The worker can end an inactive save after its allowance expires and keeps custody through exact exit. Set `checkpoint_grace` only when the job needs a hard time cap after SIGTERM. XPU saves remain cooperative.

Test a restore before declaring `resumable`. A resume stays on the target that wrote the save unless you declare tested `resume_compatibility`, so test restores across targets to keep every machine open. The Python helper's single-file PyTorch save can resume on any eligible target. A realistic `advanced.wall_time` lets the job backfill room held for higher-ranked work.

## Handle a wait or failure

- **Failed.** Follow `next` in the completion event or `myce status JOB_ID`, then use `myce logs JOB_ID` for details. An owner-fixable launch refusal fails the job, and the log ends with `mycelium: launch refused (CODE): ERROR` when logging is enabled. Fix all reported causes before resubmitting. Attached runs return the command's failure code when available. `myce wait` exits 1 for failure or cancellation.
- **Queued.** Keep the ID and key. Refresh `myce status JOB_ID` before reporting a delay. Read `hold.next` and `hold.owner` in `--json`. Act on consumer holds, send operator holds to the operator and let Mycelium clear its own holds.
- **Worker launch busy.** The job stays queued. Mycelium prefers another eligible worker and can retry a sole eligible route on a normal placement pass. Operators can see worker launch refusals in `myce health`.
- **Paused.** Follow the status reason before using `myce resume JOB_ID`. An interrupted wait leaves the job running.

[Holds and failure recovery](references/waiting.md) · [Pause, resume or cancel](references/control.md) · [Execution and ephemeral data](references/execution.md)

[CLI and skill setup](setup-project.md) · [Model services](https://github.com/1kuna/mycelium/blob/main/docs/services.md) · [Fleet operations](https://github.com/1kuna/mycelium/blob/main/docs/operations.md)
