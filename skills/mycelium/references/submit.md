# Submit

Detail for "Submit" in [the guide](../SKILL.md#1-submit): ways to submit, needs,
source and keys, environments, isolation, models, inputs, checkpoints and
placement restrictions.

## Ways to submit

- Adapter entry: `myce run --entry NAME`, with `--wait --out DIR` for the whole
  trip. This is the default for project work.
- Compatibility profile: `myce run --profile NAME` (same receipt and recovery;
  `myce adapter convert` turns profiles into entries).
- One-off: `myce run -- CMD` runs an installed command; `--out DIR --output NAME`
  returns its files. `--gpu cuda|xpu|metal` requests an accelerator, and `--mem`
  then means device memory and `--host-mem` host memory. Inline commands
  use a fresh key unless you pass `--key NAME`. On an installed Linux queue
  host, CPU admission leaves room for the measured queue, worker and attempt
  custodian load, which machine status
  reports as `control_plane_cpu_cores` when sampled. Entries carry project source,
  staged input files and notifier configuration.
- Job file: `myce submit FILE`, or Python `client.submit(spec)`. Use it for
  `after:` stages and specs you build in code.

For main-merge CI, commit an adapter entry with the suite command, `needs`
and any platform targets. The [shared CI listener](https://github.com/1kuna/mycelium/blob/main/docs/development.md#reuse-the-ci-listener)
runs the exact event SHA and waits once per entry. Use `source-only` for an
archive without Git metadata, or `full-history` with checkout `fetch-depth: 0`
and the documented restore command for Git-aware tests.

Put requirements, class, commands and I/O up front in an entry or spec, and
opt-ins under [`advanced`](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#advanced-settings).

`myce spec check --resolve --entry NAME .mycelium/adapter.yaml` asks the queue,
read-only, where the entry can run and names anything missing. It submits,
uploads, prepares and qualifies nothing. A fitting target is not evidence of
native output parity.

## Needs, targets and variants

Describe needs and class. Omit resource sizes by default. A plain command
with no `needs` runs on CPU. An accelerator command names the platforms it can
use. A first run uses the host's measured room and available evidence. Status
shows the charge and its basis. Use `myce status JOB_ID --json` for comparable
CPU demand, memory estimates and the scratch charge.

Host, device, target and backend selectors can express a preference. For a
genuine pin use `advanced.requirement_reasons` with `host`, `device`, `target`
or `platform` and a value of `"architecture: EXPLANATION"` or
`"data_residency: EXPLANATION"`. Other workers still need a compatible payload,
tools and environment. If correcting a blocking setting requires a new job,
the existing observer and `myce status JOB_ID` show the fix and requeue command.

Set a hard minimum only when the job genuinely requires the capacity. Record
the reason beside the spec in `advanced.requirement_reasons`.

```yaml
needs:
  min_host_memory_gb: 80
advanced:
  requirement_reasons:
    min_host_memory_gb: "The in-memory index requires 80 GiB before serving its first request."
```

`needs.min_cpu_cores` and `needs.min_device_memory_gb` likewise keep a floor
after learning. Device memory counts in the RAM pool on unified-memory hosts.
For existing specs, `cpu_cores` sets the runtime threads and the initial CPU
charge (MY-61). `memory_gb`, `host_memory_gb` and `advanced.size_hint`
are first-run memory hints. Mycelium prefers ready hosts with room for the
hint and can start on another eligible host using measured room or a platform
estimate. Comparable memory peaks and pressure-stop evidence set later
charges. On CPU,
`memory_gb` is host RAM. On accelerators it is device memory, with
`host_memory_gb` for the additional RAM. `advanced.memory_limit_gb` and member
memory caps are upper limits. During `memory_wait`, keep the existing job and
key. [Memory admission](https://github.com/1kuna/mycelium/blob/main/docs/scheduling.md#unified-host-ram-admission-and-pressure)

A non-production entry without `targets` runs on any machine type its platform,
lock and `needs.tools` fit. A first failure on a type the recipe never succeeded
on is a coverage finding, not your job's failure: the queue skips that type for
the entry and requeues elsewhere, and `entry_coverage.findings` names the type
and its fix. Production keeps explicit targets so MY-19 output parity holds
([entries without targets](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md#entries-without-targets)).

Register supported implementations as variants of one extension, each with its
target, resources, environment and native check. Mycelium selects among
qualified variants and preserves scarce capacity. A single implementation for
one OS/architecture/backend is a real coverage limit, which a pin doesn't fix.
`myce portability --extension NAME@VERSION` shows gaps and preparation actions.
Native variants need their own qualification and output criteria before
production. See [adapters](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md),
[environments](https://github.com/1kuna/mycelium/blob/main/docs/environments.md) and
[scheduling](https://github.com/1kuna/mycelium/blob/main/docs/scheduling.md).

Extension registration freezes content. Native checks run against the author's
baseline, and a failed check holds that extension. See the
[extension qualification guide](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md#install-and-qualify).

### Disk needs

Omit `advanced.disk` for ordinary work. The first run charges known writes
such as staged inputs, verified copies and known environment builds. When
scratch is unknown, the charge starts at one measured allocation block on the
workspace volume. The worker checks physical free space while the command
runs. At the protected local floor (about 40 GiB on large disks, scaled on
smaller ones), it stops the command through normal process control. The queue
retries when a host reports room beyond the observed scratch lower bound.
A pressure stop does not teach the sizing model a successful peak.

An exact repeat uses accepted allocated-block peaks and measured margin.
Profiles that run once per item can learn from two or more accepted runs of
their work family on the same target and environment. Those peaks replace
the `scratch_bytes` hint, even if it was much larger. On a first run,
`scratch_bytes` and the other optional disk figures only help choose among
ready hosts. Kept input manifests,
output sizes, checkpoint manifests and verified cache observations account for
their own writes. A truly required scratch minimum goes in
`advanced.disk.min_scratch_bytes`, with its reason next to the spec.

If no eligible host currently fits, `disk_headroom` lists the needed and free
bytes and the basis of each charge. `storage_envelope.scratch_charge_bytes`
and `storage_envelope.basis` show the assigned scratch charge and its source.

### Resource sizing audit

This is the pre-change behavior relevant to declaration-free submission.

| Field | With no number on a first run | What was already measured |
| --- | --- | --- |
| `needs.memory_gb` on CPU, `needs.host_memory_gb` | Plain commands use auto sizing, from a local prior or available RAM when no related sample exists. An omitted plain-spec platform could fail validation when `cpu_cores` was also absent. | Memory v2 uses clean exact or family peaks. Warm estimates and retry floors depend on the target's memory evidence. |
| `needs.memory_gb` on an accelerator | An unmeasured single-card run generally occupies a whole card. Unified-memory targets charge the joint RAM pool. Variants required a positive number or `memory: auto`. | Per-device learning needs attributable telemetry. A missing device sample keeps conservative occupancy. |
| `needs.cpu_cores` | One core and a one-thread runtime hint. The CLI and generated profiles authored that default. | A complete comparable CPU average can replace the admission charge. Sampled process trees provide lower bounds. The thread hint stays authored. |
| `advanced.disk.scratch_bytes` | Zero additional scratch, plus known writes such as staged data. Active payloads had no stop based on physical free space. | Accepted managed peaks by exact work or family. A second placement check still applied the old declaration and could strand a measured job. |
| `advanced.disk.input_bytes` | Staged manifest sizes and known cache copies. Shared inputs and model snapshots have independent verified sizes. | Input and environment sizes come from verified files and built caches. Uncached environment size is unknown until a host reports a build. |
| `advanced.disk.output_bytes` | Zero without a manifest or a hint. File-store and publication paths enforce their own capacity. | Accepted logical output and spool peaks were recorded, separately from scratch. |
| `advanced.disk.checkpoint_bytes` | Zero until the worker has an accepted resume manifest or a hint. | Managed local checkpoint observations are measured. External checkpoint paths are outside that observation. |
| `advanced.size_hint` and extension/variant sizing | No submitter hint uses the variant or legacy recipe and target policy. Before this change, extension registration required a device-memory declaration in legacy manifests. | Qualified targets use their measured RAM/device evidence where available. |
| `advanced.memory_limit_gb`, `execution.main.memory_gb`, sidecar memory and `run.memory_gb` | No explicit upper limit. Host policy and existing containment still apply. | Peak measurements inform admission. They do not invent member caps. |
| GPU count/device selectors and whole-card exclusivity | No physical pin. Choose a compatible device or group; CPU work needs neither. | Hardware inventory and qualified placement determine what fits. A physical pin and model identity are requirements rather than footprint estimates. |

File manifest `size_bytes` describes verified content, not a requested
reservation. A separately registered resident model describes a service with
its own admission contract. A job calling that service can omit sizes.

## Source, keys and recovery

An entry's source defaults to committed Git `HEAD`. Untracked files that aren't
ignored count as dirty and refuse the run, so ignore output folders.
`source: {git: HEAD, paths: [scripts/]}` sends selected committed paths;
`source: {directory: DIR}` sends a folder (ignored files included, `.git` and
`.mycelium/receipts` excluded, links refused). The adapter is frozen separately,
so uncommitted edits to it are fine. Keep `.mycelium/receipts/` private and
ignored.

The default key derives from the entry, source and arguments, so the same run
twice is one job. Pass `--key NAME` for an intentional repeat, and keep it when
replaying the same operation. After `submission unconfirmed` or an interrupted
`input_import_failed`, rerun the original command with the same key and frozen
inputs. A failed observation or delivery doesn't create a new job.
A new key alone can't fix a deterministic environment failure: correct the
recipe. `deadline_guidance.details_deferred: true` on a production receipt means
read the accepted job for full blockers, not resubmit.

Go/CLI and Python uploads resume an interrupted session by checking the
content-addressed blob, and success needs server SHA-256 verification plus
matching size. Keep source files unchanged during upload. Typed integrity,
authority and storage-policy refusals need their owner. See
[file transfer recovery](https://github.com/1kuna/mycelium/blob/main/docs/files.md#transfer-behavior).

The Python client retries overload after the current Retry-After within your
deadline, and keyed submissions and waits recover transient TLS record/EOF
failures. Certificate, identity, authentication and configuration failures stay
fatal; unkeyed writes and model calls are not replayed.

## Environments

Without an environment the command uses the worker's installed tools; list them
in `needs.tools` (PATH executables, not packages) so placement skips machines
without them. For exact versions, use a lock file. `myce init` picks up
`pixi.lock` or `uv.lock` and writes the environment for you.

A relative `lock_file` is read from the project root (the folder holding
`.mycelium/`), the same base as `inputs`, and `myce run` uploads it with its
companion: `pixi.toml` for `pixi.lock`, `pyproject.toml` for `uv.lock`,
`package.json` for `package-lock.json`. The
queue freezes those bytes and their digest into the job, so later edits need a
new run. An absolute `lock_file` is read by the queue at that path instead. Each
file is limited to 1 MiB; a missing or oversized one reports a `path_diagnostic`
naming the side (`submitter` for a relative path, `queue` for an absolute one)
and any missing companion.

```sh
# env/pixi.toml and env/pixi.lock come from `pixi lock` in your project.
cat > .mycelium/adapter.yaml <<'YAML'
project: example
entries:
  pixi-task:
    source: {directory: source}
    run:
      command: [sh, -c, "printf 'pixi-ok\n' > result.txt"]
    environment: {backend: pixi, lock_file: env/pixi.lock}
    outputs: {result.txt: results}
YAML
myce run --entry pixi-task
```

Workers install with **Pixi 0.81.0** (`pixi install --locked`) and never solve.
The queue runs the same up-to-date check at submission and in `spec check
--resolve`, and refuses a stale lock with `job_environment_invalid` and Pixi's
exact mismatch. A lock written by an older Pixi can fail here (for example
`__unix=0` where 0.81 expects `__unix=0=0`): run `pixi lock` with Pixi 0.81.0
or later, commit it and run again.

Mycelium doesn't run container images: managed Docker was retired (MY-49), and
a `run.docker*` field is refused at submission with `job_docker_retired`. To
move a job off a container image (for example vLLM), pin the image's Python
stack in a lock file for the target platform. Declare the weights as
`model_snapshots`, and run the server as a native sidecar of a plain
(unsandboxed) job. See [a model server in a native job](https://github.com/1kuna/mycelium/blob/main/docs/services.md#a-model-server-in-a-native-job-instead-of-a-container-image).
uv environments carry their own interpreter, so Triton's run-time C builds find
`Python.h`. `TMPDIR` is short enough for servers that bind Unix sockets there.
A first run on a host can JIT-compile GPU kernels for a long time (about
1,000 s for vLLM's FlashInfer kernels); set `MAX_JOBS` to your declared
`cpu_cores` so that compile stays within the job's memory.

npm projects use `environment: {backend: npm, lock_file: package-lock.json}`.
`node_modules` and post-install tool downloads such as headless browsers are
prepared once per lock on each worker and reused read-only; see
[npm package locks](https://github.com/1kuna/mycelium/blob/main/docs/environments.md#npm-package-locks).

`myce status JOB --json` and Python `client.get(job_id)` show the frozen lock as
`environment_lock`, for example
`{"backend": "pixi", "sha256": {"pixi.lock": "…", "pixi.toml": "…"}}`. Compare it
with `shasum -a 256 env/pixi.lock env/pixi.toml`. See
[project lock files](https://github.com/1kuna/mycelium/blob/main/docs/environments.md#project-lock-files).

Declare the threads you want with `--cpu` or `needs.cpu_cores`. Mycelium charges measured use for comparable CPU runs and uses the declaration when history is unavailable.

Every native job gets its declared core count as `MYCE_CPUS` and thread defaults
(`OMP_NUM_THREADS`, `MKL_NUM_THREADS`, `OPENBLAS_NUM_THREADS`,
`VECLIB_MAXIMUM_THREADS`, `NUMEXPR_NUM_THREADS`, `RAYON_NUM_THREADS`,
`GOMAXPROCS`), and `TMPDIR` plus `MYCE_SCRATCH_DIR` in attempt scratch. A value
you set in `run.env` wins. See
[job environment](https://github.com/1kuna/mycelium/blob/main/docs/reference/native-execution.md#job-environment).

## Isolation

Plain native commands run unsandboxed by default (MY-25): they read what the
worker user can, including NAS shares and other jobs' files. They can't read the
worker's installed configuration, fleet credential, joining or environment
files, or the worker user's credential stores (`~/.ssh`, `~/.config/gh`,
`~/.git-credentials`, `~/.netrc`, `~/.docker/config.json`, `~/.aws`,
`~/.config/gcloud`, `~/.kube`, the macOS login keychain). A job therefore can't
submit through the worker's authority or act as the worker user on GitHub,
registries, clouds or SSH; pass such access as a declared input. A Linux worker
without Landlock ABI 2 logs that it can't withhold them. Declare
`advanced: {isolation: sandboxed}` for an enforced boundary.

For builds and tests of your repository, declare `advanced: {isolation: ci}`. It needs no
owner approval. The job then can't read the NAS, the worker user's home, the
shared model library or other jobs' files. HOME is a private folder in attempt
scratch, so git and Go/npm/pip/cargo caches work there. It sees its declared
inputs, model snapshots, prepared environments and system toolchains, and runs
offline unless you declare `needs.network: true`. Linux workers don't run
networked native jobs yet, so prepare or vendor dependencies there. Toolchains
installed in the worker user's home aren't visible; declare an environment.
Only workers advertising `native_isolation_ci` run these jobs. See
[native isolation](https://github.com/1kuna/mycelium/blob/main/docs/native-isolation.md).

## Models

Declare the snapshot (`repo` plus full 40-character `revision`) and submit.
Never pre-download it, and never submit a download job aimed at the host you want
the real job on. Wherever Mycelium places the job, the worker fetches the
snapshot it lacks into its own cache before the command starts, verifies every
file, and shares one download between jobs on that host. Hosts that already hold
it skip the download and are preferred. A host without disk room isn't chosen;
the job waits with `disk_headroom`. Gated or private repositories need the hub
token provisioned once per worker as local secret `hf_token`; never put a token
in a job. For installed workers, use
`myce install worker --config WORKER_CONFIG --secret-root DIR`, with `hf_token`
a regular mode-0600 file inside that mode-0700 directory. The installer saves
only the absolute directory path; provision the secret separately on the worker.
Refusals: `model_snapshot_revision` (no such revision),
`model_snapshot_access` (gated, private or nonexistent repository),
`model_snapshot_mismatch` (bytes failed verification).

Declared `model_snapshots` need no queue-owner approval (MY-44). Optional
`models.sources` patterns restrict repositories (`!OWNER/NAME` denies, deny
first); empty sources restrict nothing. Snapshots need an exact commit and
verified bytes; loading a snapshot is not qualification or parity. SMB `XSym`
emulated links resolve to verified blob bytes or refuse with
`model_snapshot_mismatch`/`model_snapshot_escape`; keep the original hub cache
intact rather than copying weights. See
[model snapshots](https://github.com/1kuna/mycelium/blob/main/docs/files.md#declared-model-snapshots-553).

Stage catalog model masters under the configured model root with the upstream
download client. `myce model fetch` returns `model_fetch_retired`. Loading
verifies the staged weights. `myce model approve-local` returns
`model_local_source_retired`, `myce model sync` returns `model_sync_retired`,
and pin commands return `model_pin_retired`.

Catalog models unload after the configured idle timeout, which defaults to 10
minutes. An explicit `ready_timeout` bounds engine startup.

For catalog image chat, use the Python client's openai extra:
`Client.from_installed().openai(project=PROJECT, priority="experiment")`, with
base64 `image_url` parts. See [image-chat example](https://github.com/1kuna/mycelium/blob/main/examples/image-chat.py).

## Inputs, checkpoints and pieces

`inputs: {DEST: local/path}` and `--input DEST=PATH` upload files from the
project root; they are frozen and verified with the job. Inside a job, read
paths relative to its working folder.

For large reusable data, put an immutable copy on the NAS and declare
`shared_inputs.NAME.nas`, `sha256` and `size_bytes` to bypass the queue upload.
Use the path relative to the worker's checkpoint root. Verify the copy's
SHA-256 and byte count before submitting. The worker verifies and stages it
on local disk at every size (MY-36) and gives the command `$MYCE_INPUT_<NAME>`.
Archives add `archive: tar.gz` and `unpacked_bytes`; a large tree uses
`manifest_file`.

A profile or entry whose queue-backed preflight or upload stops prints and
saves `input_import_failed` with the phase, cause and elapsed time. Upload
failures also include the input's total size, the furthest byte read for upload
by the client, and the last offset the queue acknowledged, when known. The
queue can have more bytes if its reply was lost. This invocation stopped before
job submission. If the receipt also has `submission_unconfirmed`, an earlier
attempt may have reached the queue. Reconcile it using the same command and
key before switching to a NAS declaration with a new key.

`myce spec check --resolve --inspect-nas` reports cached worker existence (not
byte) evidence. A missing NAS source fails before launch with
`input_staging: not_found`. Keep integrity and capacity refusals: re-uploading
identical oversized inputs can't make them fit. See
[shared inputs](https://github.com/1kuna/mycelium/blob/main/docs/files.md).

Claim `advanced.resumable: true` only after implementing atomic checkpoints and a real
restore. Each save writes a temporary file in `$MYCE_CHECKPOINT_DIR`, fsyncs and
renames it, carrying a rising `myce_checkpoint.generation`; Python's
`Checkpoint` does this, and `StopSignal` sets a flag on SIGTERM so you save
between work units. Checkpoints are not results and not an input cache: a
checkpoint is kept 72 hours after the job ends. Expiry removes the checkpoint
from its readable path. Declare retained outputs for anything you need longer.
A disposable non-resumable
experiment may declare `preemptible: true` so it can leave a scarce host by
restarting from scratch (MY-26); class alone never implies it. See
[checkpoints](https://github.com/1kuna/mycelium/blob/main/docs/files.md#resumable-jobs).

On a NAS, write payload files directly in their final directory (file renames
are fine), then publish a small commit manifest last. Do not rename freshly
written directories: SMB deferred close can refuse with EACCES/EBUSY. If a
directory rename is unavoidable, retry with short backoff through `closetimeo`.

Resumes stay on the checkpoint's target. The queue records the OS/arch/platform
of the attempt that wrote the newest accepted generation and places the resume
only on a host of that target while one remains in the fleet, even if it is
busy, disabled for maintenance or temporarily lost; status names the wait
`checkpoint_target`. A host leaving the fleet ends the wait. If your checkpoints
replay identically across targets, declare it with tested `resume_compatibility`
entries for each target (the same declaration scarce-host yield uses); a resume
then moves between any listed targets. `portable: true` says only that the
program runs on any arch.

Plain `pieces:` (1–256, unique lowercase keys) run one command per piece. Each
piece's `args` follow the base command and any CLI arguments; its `inputs` reach
only that piece. A failed piece doesn't stop the others; the parent fails once
all settle and names the failed keys, while accepted pieces keep their outputs.
Cancelling or pausing the parent covers every unfinished piece. Pieces can't be
combined with `after:`, `workdir`, kind/program, `workload` or
`fan_out:`. See [pieces](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#plain-command-pieces).

An `after:` stage binds retained accepted outputs of a succeeded parent, even if
the parent later received a cancellation. A parent cancelled before success
cancels its dependents with `upstream_cancelled`; expired outputs return
`result_expired`. See [stages](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#start-a-consumer-when-one-piece-is-accepted).

Opt-in XPU fan-out sharing needs fresh VRAM counters from the separately
administered telemetry broker; without them extra sharing is withheld while
ordinary admission continues. Ask the installation owner to qualify the
[broker](https://github.com/1kuna/mycelium/blob/main/deploy/gpu-telemetry/README.md) rather than starting samplers.

## Explicit placement restrictions

Use `allowed_machines`, an approved host exclusion or `needs.gpu.devices` only
when the task really restricts hardware: a specific physical device, an
owner-approved dedicated machine, an explicit prohibition on a personal host, or
qualifying or benchmarking exact hardware. Record the requirement and evidence
in `requirement_reasons`. Capacity waiting, urgency, a past incident, cached
software or a familiar machine name are not requirements; declare the
environment and inputs instead of pinning to where they live. Application
backend flags may consume the worker's assigned visibility; never set
`MYCE_DEVICE` to choose a card.

Apply placement changes to future work. Keep the frozen spec, key and receipts
of accepted or unconfirmed submissions. If a consumer put a host list in its key
or environment identity, removing it needs a deliberate migration of future
operations; rewriting an accepted operation can duplicate work.

A project's production approval names kinds of machine (OS, architecture,
accelerator platform), never hosts (MY-51). It restricts every production
placement, including pieces and recovery, to hosts of an approved kind, without
a matching job pin; every host of that kind qualifies. An empty list holds
production; the project approves another kind with `myce parity add` after an
output comparison on a machine of that kind. Checks and experiments can collect
that evidence.

For throughput comparisons, declare the implementations and a comparable
workload identity so Mycelium learns placement from accepted measurements. Use
the exact-hardware path only when measuring that hardware is the task; final
runs use the unpinned entry.
