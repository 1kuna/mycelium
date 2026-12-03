# Submit

Detail for "Submit" in [the guide](../SKILL.md#1-submit).

## Ways to submit

- **Adapter entry** (the default for project work): `myce run --entry NAME`,
  with `--wait --out DIR` for the whole trip.
- **One-off:** `myce run -- CMD` runs an installed command; `--out DIR
  --output NAME` returns its files. `--gpu cuda|xpu|metal` asks for an
  accelerator.
- **Job file:** `myce submit FILE`, or Python `client.submit(spec)`, for specs
  you build in code.

Put requirements, class, command and files at the top level of an entry or
spec, and opt-ins under [`advanced`](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#advanced-settings).
`myce spec check --resolve --entry NAME .mycelium/adapter.yaml` asks the queue,
read-only, where the entry can run and names anything missing.

For CI on merges to main, commit an entry with the suite command and use the
[shared CI listener](https://github.com/1kuna/mycelium/blob/main/docs/development.md#reuse-the-ci-listener).

## Sizes

Leave sizes out. A command with no `needs` runs on CPU. Mycelium measures
memory use and learns from comparable runs. Set a minimum only when the
job truly needs it, with the reason beside it:

```yaml
needs:
  min_host_memory_gb: 80
advanced:
  requirement_reasons:
    min_host_memory_gb: "The in-memory index needs 80 GiB before serving its first request."
```

`needs.min_cpu_cores`, `needs.min_device_memory_gb` and
`advanced.disk.min_scratch_bytes` work the same way. `cpu_cores` sets the
thread count the job gets (`MYCE_CPUS`, `OMP_NUM_THREADS` and similar).
`advanced.memory_limit_gb` is a hard cap. A job that runs out of disk is
stopped at the host's free-space floor and retried where there is room.

On routes with measured admission, a first run starts at its memory floor.
Later runs use the measured peak of comparable work. Jobs wait when the
worker's live memory cannot cover that peak above the reserve. A first run on
a measured discrete card keeps the card to itself until the work has a
measured device peak. On a worker that measures a multi-card attempt, each
selected card must have enough live memory to admit another job beside it.

## Source and keys

An entry sends committed Git `HEAD`. Untracked files that aren't ignored
refuse the run. `source: {git: HEAD, paths: [scripts/]}` sends selected
paths; `source: {directory: DIR}` sends a folder. The adapter itself is
frozen separately, so uncommitted edits to it are fine.

The default key comes from the entry, source and arguments, so the same run
twice is one job. Pass `--key NAME` for an intentional repeat. After
`submission unconfirmed` or `input_import_failed`, rerun the original command
with the same key and intent, including any `--supersedes` value saved as
`spec.supersedes` in the local receipt. Uploads resume where they stopped.

Once the job is `failed`, replaying the key returns that same failed job.
To execute again, rerun the entry with its arguments and inputs, applying
any needed fix, and pass `--key NEW --supersedes FAILED_JOB_ID`. Use the
failed job's ID even if it had already superseded an earlier job. This links
the replacement for completion notification. Save the new key so any
uncertain submission can be retried without starting a duplicate.

A successful submit returns the accepted job and its priority policy. Use
`myce status JOB_ID` to see the current blockers for a queued job.

## Environments

Without an environment the command uses the worker's installed tools; list
them in `needs.tools` so placement skips machines without them. For exact
versions, use a lock. `myce init` picks up `pixi.lock` or `uv.lock`.

A relative `lock_file` is read from the project root (the folder holding
`.mycelium/`) and uploaded with its companion (`pixi.toml`, `pyproject.toml`
or `package.json`). The queue freezes both into the job, so later edits need
a new run. Each file is limited to 1 MiB.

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

Workers install with Pixi 0.81.0 (`pixi install --locked`) and never solve.
A stale lock, or one from an older Pixi, is refused with
`job_environment_invalid`: run `pixi lock` with 0.81.0 or later and commit.
npm projects use `environment: {backend: npm, lock_file: package-lock.json}`.
`myce status JOB --json` shows the frozen lock's digests as `environment_lock`.

Mycelium doesn't run container images (`job_docker_retired`). Lock the image's
Python stack instead, declare weights as a `hub` input, and run a server
as a native sidecar; see [a model server in a native job](https://github.com/1kuna/mycelium/blob/main/docs/services.md#a-model-server-in-a-native-job-instead-of-a-container-image).

## Isolation

Plain commands run unsandboxed (MY-25): they can read what the worker user
can, except the worker's own configuration and credential stores (`~/.ssh`,
`~/.config/gh`, `~/.aws`, the login keychain and similar). Pass any access a
job needs as a declared input. For builds and tests, declare
`advanced: {isolation: ci}`: no NAS, no home directory, a private `HOME`,
offline unless `needs.network: true`. `isolation: sandboxed` gives a fully
enforced boundary. See [native isolation](https://github.com/1kuna/mycelium/blob/main/docs/native-isolation.md).

## Models

Declare the snapshot as an input, `NAME: {hub: OWNER/NAME, revision:
FULL_COMMIT}` (optionally `files: [...]`), and read it through
`$MYCE_MODEL_NAME`. Never pre-download it. The worker that gets the job
fetches and verifies it, and hosts that already hold it are preferred.
Gated or private repositories need the hub token as the worker's local secret
`hf_token` (a mode-0600 file in the worker's `~/.config/myce/secrets` folder,
found at install); never put a token in a job. Refusals: `model_snapshot_revision`, `model_snapshot_access`,
`model_snapshot_mismatch`.

The queue-hosted model catalog and `/v1` endpoint were removed: run the
model server as a sidecar of your job (`needs.model` is refused with
`model_endpoint_removed`).

## Inputs

Everything a job reads goes in one `inputs` map:

```yaml
inputs:
  config.json: config.json                     # a file, copied into the work folder
  corpus: {nas: datasets/corpus.tar.gz, sha256: SHA256, size_bytes: 123,
           archive: tar.gz, unpacked_bytes: 456}  # read in place: $MYCE_INPUT_CORPUS
  table: {local: data/table.parquet}           # adapter entries only: uploaded, read in place
  llm: {hub: OWNER/NAME, revision: FULL_COMMIT} # $MYCE_MODEL_LLM
```

A plain path (and `--input DEST=PATH`) uploads that file from the project
root and copies it to `DEST` in the work folder. An object is data the job
reads in place, so its name uses letters, digits and underscores. It names
one source:

- `local`: a project file uploaded with the job. Adapter entries only; in a
  job spec, `myce file put` it and declare its `sha256` and `size_bytes`.
- `nas`: an immutable copy relative to the checkpoint root, with `sha256` and
  `size_bytes`.
- only `sha256` and `size_bytes`: bytes already in the file store.
- `hub`: a model snapshot, read through `$MYCE_MODEL_NAME`. Every other
  source is read through `$MYCE_INPUT_NAME`.
 The
worker verifies every byte and stages it on local disk. It needs headroom for
a download and its expansion together; if staging reports insufficient space,
reduce the input or ask the host operator to free disk.

`shared_inputs` and `model_snapshots` are the old spellings. They still work
for one release with an `input_spelling_retired` note. Convert the file the
job is submitted from, where it is:

```sh
myce adapter convert --inputs .mycelium/adapter.yaml          # review the rewrite
myce adapter convert --inputs .mycelium/adapter.yaml --apply  # rewrite it in place
```

The rewrite keeps comments and anchors (it refuses, with the reason, what
it can't keep), and saves the previous version in the system temporary
folder. The job keeps the same variables, default key and job id. Don't
write the converted copy to a new path beside the old one: inside the source
directory the old file becomes payload, which changes the key and starts a
second job.

## Pieces and stages

`pieces:` (1–256, unique lowercase keys) runs one command per item; each
piece's `args` follow the base command and its `inputs` reach only that piece.
A failed piece doesn't stop the others. `after:` starts a stage when its
parent's outputs are accepted; cancelling a parent cancels its dependents.
Submit every stage you know about now. See
[pieces](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#plain-command-pieces).

## Placement restrictions

Mycelium chooses the machine. State what the work needs (`needs.platform`
lists the backends it accepts) and let any fitting machine take it. When the
work truly needs one machine, device or target, pin it, with the reason:

```yaml
advanced:
  pin: {host: NAME, reason: "data_residency: the raw recordings may not leave this machine"}
```

A pin names exactly one of `host`, `device` or `target` (`os/arch/platform`,
such as `linux/amd64/cuda`). The reason starts with `architecture:` or
`data_residency:`. Waiting, urgency, a past incident or a familiar machine are
not reasons. A pin replaces the old fields for its kind: a spec that also sets
them, or a `requirement_reasons` entry for that kind, is refused. `allowed_machines`, `excluded_machines` and the `host`,
`device` and `target` keys of `requirement_reasons` still work but are
deprecated; the submitter notes each one. A host list without a reason only
steers placement. If a setting blocks placement, status and wait
show `placement_blocked` with the fix and a requeue command. Never set
`MYCE_DEVICE` yourself.

Production approval names kinds of machine (OS, architecture, platform), never
hosts (MY-51). A project adds a kind with `myce parity add` after an output
comparison on a machine of that kind.
