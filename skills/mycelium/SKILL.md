---
name: mycelium
description: "Use for fleet compute and Mycelium jobs: make work portable across machines, submit, wait for completion, inspect holds, fetch results, or pause and resume work."
---

# Mycelium

Mycelium is one job queue over a mixed fleet: Linux and macOS, arm64 and
amd64, with CUDA, Intel XPU and Apple Metal accelerators, and CPU cores on
every machine. You describe what a job needs; Mycelium picks a machine that
fits, runs the command there, and hands back verified output files.

The fleet is only useful when all of it is busy. Each restriction a job
carries (a platform pin, a single-platform lock, a macOS-only shell command,
one GPU backend) removes machines it can use. Queued work that only one
machine kind can run waits while the other machines sit idle. Your part is
to keep that from happening:

1. Make every job portable.
2. Check where it can run before you submit.
3. Treat a job only one machine kind can run as a gap to fix.
4. Keep the queue full.

Agents may run any software on any machine except under a hard requirement,
and Mycelium takes on as much of the porting as it can (MY-26, MY-27).

## Add a machine

Run `myce invite` on a fleet machine and paste the printed line into a terminal
on the new machine. Laptops lend when idle, plugged in and cool. Workers can
join without a NAS and run jobs that use queue-managed files.
See the [joining guide](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#4-add-each-other-machine).

## Make every job portable

A job runs on every machine its `needs`, environment and `targets` allow.
Widen all three:

- **CPU work:** omit `targets`, and keep the platform `cpu` (the default).
  The job then runs on any OS and architecture its lock and `needs.tools` fit,
  accelerator hosts included.
  Set `cpu_cores` to the threads you want. Mycelium uses comparable measurements for admission and shows the charge in `myce status JOB_ID --json`.
- **Accelerator work:** accept every backend the code supports, with
  `needs: {platform: any}` or `{platform: {required: [cuda, metal]}}`, and
  read the device from `MYCE_DEVICE` (`cuda:0`, `xpu:0`, `mps`, or `cpu`).
  Add `advanced: {allow_cpu_fallback: true}` when CPU results are acceptable
  too.
- **Environment:** lock dependencies for every platform:
  `environment: {lock_file: uv.lock, python: "3.12"}` with `[tool.uv]
  environments` listing linux x86_64, linux aarch64 and darwin arm64, or a
  `pixi.lock` whose `platforms` include `linux-64`, `linux-aarch64` and
  `osx-arm64`. Regenerate with `uv lock` or `pixi lock` and commit the lock
  and its manifest. A bare `python3` or host-installed tool varies by machine.
- **Code:** use portable paths and tools. Relative paths inside the job
  directory, no `brew` or `/opt/homebrew`, no BSD-only flags.
- **Different implementations per backend** (CUDA kernels, MLX, an XPU
  build): register each as a variant of one extension and let Mycelium choose.

[Make a job portable](references/portability.md) has the recipes, lock
snippets and variant setup. The
[run-anywhere example](https://github.com/1kuna/mycelium/tree/main/docs/examples/run-anywhere)
is one PyTorch entry that runs unchanged on CUDA, XPU and Metal.

## Check where it can run

```sh
myce portability --adapter .mycelium/adapter.yaml --entry NAME
myce spec check --resolve --entry NAME .mycelium/adapter.yaml
```

The first prints one block per machine kind in the fleet (`os/arch/platform`).
In each, `authored=` says whether your targets admit that kind
(`unrestricted targets` is the goal), `environment coverage=` whether your
lock is proven there, and the bullets under it name the fix for each gap. The
second lists ready targets and blockers, with which side must act. For
extensions it also identifies targets that ordinary submission can activate
through native qualification. Both checks are read-only.
Resolve checks top-level `after` edges against accepted producer outputs, and submission revalidates the dependency.
Resolve and submission use the same memory capacity for target eligibility.
When the target fits but room is tight, submit and let the job queue.
Close every gap your software could reasonably cover before you submit.
[Read the portability report](references/portability.md#read-the-portability-report)
explains each field.
For native qualification blockers, follow the owner and action in
[the hold](references/waiting.md#coverage-versus-capacity).

## Fix one-kind jobs

A job only one machine kind can run is a portability gap, not a setting.
Close it with lock coverage, a portable code path or another variant.
Restrict placement only for a hard requirement (CUDA-only kernels, Darwin
developer tools, qualifying one physical device) and record why beside it,
in `advanced.requirement_reasons`. Capacity, urgency or a familiar machine
are not requirements.

Work with a documented hard requirement can keep memory sizing on `auto`.
If it can run on only one host, Mycelium can checkpoint and move portable
work to a qualified alternative to free that host.

When an untargeted entry fails on a machine type where it has never
succeeded, the queue records a coverage finding, skips that type and
requeues the job elsewhere. `entry_coverage.findings` in `myce status JOB_ID`
names the type and the fix. Fix it, or that type stays closed to the entry.

Production is the exception: production entries keep explicit targets, and
each machine kind needs accepted output parity first (MY-19, MY-51).

## Keep the queue full

Mycelium creates no work; agents keep it busy (MY-52).

- Submit all work you know about now. Use `pieces:` for many items of one
  command and `after:` for later stages, so the queue sees the whole
  pipeline and starts each stage as its inputs are accepted.
- Order work with `after:` and the right class. Pausing, local locks or
  holding back submissions hide work from the queue and leave machines idle.
- Just submit. Give a size only as a hard minimum, with a reason.
- Make long work resumable with the worker-local checkpoint helper. On TERM,
  finish your local save and exit. Mycelium transfers the final generation
  before a cooperative move resumes ([checkpoints](references/execution.md#checkpoints)).
  A lent Mac that reports impending sleep can hand work off immediately from
  its last accepted checkpoint. For non-resumable work, placement weighs
  measured host interruptions against the expected run length.

## Run a job

Use the installed `myce` or Python `Client.from_installed()`. If `myce` is
missing, start with [setup](setup-project.md#find-the-installed-cli).

One-off command, files back:

```sh
myce run --out accepted --output result.txt -- sh -c 'uname -sm > result.txt'
cat accepted/result.txt
```

Reusable entry, from the project root:

```sh
myce init --entry report --output report.json -- python scripts/report.py
myce run --entry report --wait --out accepted
```

- `myce init` writes `.mycelium/adapter.yaml` and picks up a `pixi.lock` or
  `uv.lock`. The entry sends committed `HEAD`, and untracked files that are
  not ignored refuse the run, so commit the source and ignore
  `.mycelium/receipts/`, your output folder and any local logs.
- `myce init --resumable -- COMMAND` selects `local_files` for commands
  using the [checkpoint helper](references/execution.md#checkpoints).
- `--out DIR` waits, then downloads every declared output and verifies its
  size and SHA-256. Exit 0 means verified delivery; still check the content
  against your task.
- Jobs write results as relative files in their job directory and declare
  them as `outputs`. Keep NAS writes out of payload code
  ([NAS copies](references/results.md#copy-outputs-to-the-nas)).
- An entry's key derives from its command, source and inputs, so rerunning
  the same command adopts the same job. Pass `--key NAME` to recover an
  inline command, or to repeat unchanged work on purpose. After a terminal
  failure, fix the cause, and pass a new key if the corrected submission
  would otherwise replay the failed job.
- `--detach` returns a job ID. Submit comparable runs as items of one entry or
  as `pieces:`, with each run's own key. For an inline command, repeat the same
  command and inputs under a new key. Mycelium can reuse the measurements when
  the work matches.
- For a job spec built in code, use `myce submit FILE` or Python
  `client.submit(spec)`.
- For large reusable shared inputs, declare an immutable NAS copy so workers
  stage it directly. See [shared inputs and import recovery](references/submit.md#inputs-checkpoints-and-pieces).

[Runnable examples](references/quickstart.md) walk the path from one command
to an entry and Python. [Submit](references/submit.md) covers needs and
sizing, environments, isolation, models, inputs and pieces.

For main-merge CI, commit an adapter entry with the suite command, `needs`,
and any platform targets. The [shared CI listener](https://github.com/1kuna/mycelium/blob/main/docs/development.md#reuse-the-ci-listener)
runs the exact event SHA and waits once per entry. Use `source-only` for an
archive without Git metadata, or `full-history` with checkout `fetch-depth: 0`
and the documented restore command for Git-aware tests.

## Classes

Choose a class before submission. Owner policy maps project/class pairs to
ordered tiers; the default order is production, deadline, then experiment.

| Class | Use |
| --- | --- |
| `production` | User-facing work your project defines as production. Explicit targets and approved machine kinds after output parity (MY-19/MY-51). |
| `deadline` | Work with a real owner-set deadline: `--class deadline --deadline RFC3339`. |
| `experiment` | Default for research, previews and sweeps. A higher tier can stop and requeue it; work that cannot resume starts over. |
| `ci`, `test` | Builds and test suites. Fitting native CPU jobs can use shared interactive hosts as a last resort. |
| `batch`, `rollout`, `eval` | Bulk work for dedicated machines. |

[Classes and preemption](references/waiting.md#classes-and-preemption) covers
start windows, retries and memory-safety stops. Use a
[production lease](references/waiting.md#production-leases) only for future
production stages you cannot submit yet.

## While it runs

- **Wait:** a foreground `myce wait JOB_A JOB_B` observes up to 256 jobs;
  Ctrl-C or a timeout leaves them running. For long work, submit without
  `--wait` and use the [T3 wake binding](t3-binding.md) or the receipt's
  `wake:` line, with one wait per batch
  ([waiting and observers](references/wait-and-status.md)).
- **Observer cleanup:** inspect the receipt's arm before retiring a finished
  worktree. Use [selective retirement](references/wait-and-status.md#retire-a-settled-observer-arm)
  for an unlocked, settled arm in the shared registry.
- **Queue health:** after restarting or reconfiguring the queue, check the
  [queue runtime row](references/wait-and-status.md#queue-runtime).
  On an installed Linux queue host, the `myce status` hypha row shows measured
  control-plane CPU use alongside the cores available for admission. In JSON,
  check `hyphas[].control_plane_cpu_cores`.
- For a shared-host pressure hold, read `myce host status HOST`.
  `workers[].machine.shared_host_pressure` shows the probe validity and the
  queue's measured cadence and delivery allowances. Host health and admission
  use the same freshness decision.
- **Holds:** read `myce status JOB_ID` once. Follow `hold.target_limit.next`
  when present, otherwise `hold.next` or `finding.action`. Keep the job and
  its key through capacity, maintenance,
  preparation and recovery waits; a new submission only duplicates the work.
  A pool reservation can leave room for smaller work while holders release.
  Read the hold for the waiting job and its RAM requirement.
  Missing fields are unknown. For a RAM hold, check live room, the margin
  and the owners' hold window in [machine status](references/wait-and-status.md).
  [Holds](references/waiting.md) explains each
  kind; route owner actions with the job ID, attempt and typed reason.
  For `model_snapshot_resume_missing`, keep the paused job and its checkpoint.
  Ask the worker owner to restore the exact verified model tree and any missing
  attempt receipt named by the hold before running `myce resume JOB_ID`. Use a
  new submission key only if you choose to start from scratch.
  Read the per-target refusals in `no_eligible_host`. When preparation holds a
  worker, follow the preparation attempt and its exact worker report.
  For a native isolation refusal, read `native_isolation_refusals` in
  `myce status JOB_ID --json`. Mycelium tries other eligible hosts. If all
  routes are blocked, give the host operators the job ID, attempts, and
  checks in the hold. A fresh sandboxed native check clears the host-wide
  failures it verifies. After repairing job-specific paths or grants, the
  operator runs `myce host clear-isolation HOST`. The original job resumes
  automatically when a route is available.
  A portability hint names an idle platform with room if you add and qualify a target or variant.
  For fleet idle time, use `myce status --sections idle --json` and read
  `idle.slots`. It shares the exact 168-hour slot totals with
  `myce efficiency`, including the cause when compatible work waited and
  the reason for unknown time. Add `--idle-intervals --idle-since RFC3339`
  to inspect the underlying target predicates for a narrow window.
  The compact `myce status` hypha line names missing or stalled mounts while compatible work can still run. Keep storage-held jobs queued for recovery and route permission alerts to the host operator.
- **Results:** `myce result JOB_ID --out DIR` fetches accepted output. Fetch
  before files expire (72 hours by default). For failed attempts, kept files
  and storage release, see [results](references/results.md).
  Use a [retry pin](references/results.md#hold-files-for-a-retry) to keep exact accepted files until the retry binds them.
- **Control:** `myce pause JOB_ID --reason TEXT`, `myce resume JOB_ID` and
  `myce cancel --wait JOB_ID` keep the job ID. Cancellation returns on
  confirmation, including release for jobs that started. See
  [job control](references/control.md) for yield, fenced automation and resize.
- **Stalled queue calls:** repeat safe reads, or the same keyed write,
  within your budget. Honor `Retry-After`. Keep TLS, authority and integrity
  refusals with their original reason
  ([slow queue](references/wait-and-status.md#slow-or-stalled-queue)).
- **Sizing evidence:** `myce efficiency --project NAME` shows waits caused by
  restrictions and sizing against measured peaks. For a stopped attempt, see its
  [stop timeline](references/wait-and-status.md#stop-timeline) in job status.

## Protections

- Keep the fleet credential private and use the installed authority. For an
  always-on project service, use a [scoped queue credential](references/control.md#scoped-queue-credentials)
  for job status, accepted results, job control and retry pins in one project.
  Use fleet-owner authority to submit jobs, batch-wait or read logs. Jobs never
  inherit queue credentials.
- Send authority refusals to the installation owner with the typed reason.
- A hold is the queue protecting capacity, data or a device. Fix your own
  needs, inputs or recipe; leave shared budgets, other owners' jobs and
  device state to their owners, and run heavy work through the queue rather
  than locally.
- Use `myce COMMAND --help` for that command’s options. Machines detect their
  participation mode and measure capacity. Operators manage owner reserves
  and shared-host allowances through `myce host`.
- For fleet startup, upgrade or host recovery, give the installation owner
  the typed evidence and keep existing job IDs
  ([owner operations](references/owner-operations.md)).
- On an authorized worker, `myce uninstall` waits for non-resumable work to
  finish, moves resumable work through the checkpoint contract, and removes the
  local service and its installed credential copy. The departed worker drops
  out of fleet status. Use `myce leave` for a temporary departure.

## More

- [Execution features](references/execution.md): checkpoints, warm pieces,
  card sharing, extension checks, ephemeral worker data, model serving.
- [Setup](setup-project.md), [harness binding](harness-binding.md) and
  [T3 binding](t3-binding.md).
- [Python client](https://github.com/1kuna/mycelium/blob/main/clients/python/README.md)
  for `run_entry`, keyed submission, batch waits and verified downloads.
- [Laptop quick start](https://github.com/1kuna/mycelium/blob/main/docs/START-HERE.md#five-minute-start):
  `myce dev -- COMMAND` runs the real API and worker with fake GPU inventory.
- File problems on GitHub with expected and observed behavior, version, job
  and attempt. Keep credentials and private paths out of the report.
