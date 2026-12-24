# Execution features

Where a job runs, and opt-in features named in [the guide](../SKILL.md).

## Attempt folder

Each attempt gets four sibling folders on its worker:

- `work/`: the working directory, holding the source and staged inputs.
  Supply `inputs.json` if your program needs a manifest. Top-level `.myce-*`
  names are reserved. Outputs and `keep_on_failure` files are read here.
- `tmp/`: `TMPDIR`, `TMP` and `TEMP`.
- `checkpoint/`: `MYCE_CHECKPOINT_DIR`.
- `scratch/`: `MYCE_SCRATCH_DIR`, for caches and intermediates nobody collects.

On Linux an attempt also has its own `/dev/shm`, except on a few computers with
an old bubblewrap or none. Its command and sidecars share it, it counts towards
the job's memory, and it is gone when they end. Pass files to another job as outputs and inputs instead.

Read these paths from the environment. A path built from the working
directory, such as `./.scratch`, writes into `work/` instead.

## Checkpoints

`advanced: {resumable: true, checkpoint: local_files}` makes an individual
command resumable. Pieces, `after:` stages and extensions declare
`resumable: true` with no `checkpoint`. Any other combination is refused with
`checkpoint_policy_unsupported`. Without Python, write the
[same layout](https://github.com/1kuna/mycelium/blob/main/docs/files.md#writers-without-the-python-helper).
With the Python `Checkpoint` helper (ship `mycelium-client` in the job's
environment or its source):

- `load()` / `save(value)` for JSON state; `save(state, format="torch",
  expected_bytes=N)` / `load(format="torch")` for PyTorch state that can resume
  on another platform; `with checkpoint.save_files(expected_bytes=N) as path:`
  and `load_files()` for any files.
- `checkpoint.due()` says when to save, from measured save time and how often
  this machine is interrupted. `StopSignal` sets a flag on SIGTERM: save and
  exit promptly. The worker uploads the final save after the command exits.
- Close every child that writes into the save before leaving the block.

Claim `resumable: true` only with a real restore. A checkpoint is kept 72
hours after the job ends; it is not a result. A resume stays on the target
(OS, architecture, platform) that wrote the newest save unless you declare
tested `resume_compatibility` across targets. The helper's single-file PyTorch
save is portable. In v8, put `resume_compatibility` under `advanced` with
`checkpoint_format`, `result_contract` and a `targets` list. Include both
the writer and reader with exact `target` fields (`os`, `arch`, `platform`),
a named `result_check` and `environment` (`none` for installed tools, the
frozen recipe key for a lock, or `qualified` for an extension). Compare
the restored result with an uninterrupted run before listing the pair.
If an unlisted target writes the save, only that target can resume it.
A non-resumable experiment may
declare `preemptible: true` so higher tiers can move it to restart elsewhere.
A sudden stop resumes from the last accepted generation.

## Ephemeral worker data

Workers with `no-retained-data` apply private storage to every job, including
resumable work. Each attempt stages its inputs and builds its environments
locally. A worker holds the tree through exit and queue settlement, then
removes it. The reuse rules below apply to workers that retain data.

`advanced: {worker_data: ephemeral}` keeps a non-resumable job's staged
source, inputs, models, outputs, scratch and logs in a private attempt folder
that the worker deletes after the queue accepts the result. Workers with
isolated build support prepare frozen Python locks in the background. Git
commit pins and hashed source archives can reuse the resulting image. The
attempt activates a writable view using APFS cloning, Linux reflinks, or
Linux OverlayFS. Package installs into that view are private to the attempt.
A [`pylock.toml` wheel recipe](submit.md#prebuilt-python-wheels) requires a
verified image. If a Linux worker cannot create a launch view for a wheel
recipe or isolated image, the attempt uses a writable copy protected from
other attempts if the worker can reserve enough disk above its floor. Plain
`myce status` shows the failed worker and reason. The worker stops advertising
views until a fresh probe succeeds after restart.
If the protected copy cannot be attached, `environment_not_ready` leaves the
job waiting on that worker without spending a retry or recording a failed check.

Only a lock the worker can verify becomes a reusable image. That means exact
pins with SHA-256 hashes (`uv pip compile --generate-hashes`), a `uv.lock`,
full Git commits or hashed archives. With any other lock, each attempt
installs the whole environment into its own folder after the grant, and the
install counts against the start window. While it runs,
`environment_view.reason` starts with
`installing the environment for this attempt only:` and names what the lock
lacks. Plain `myce status` shows it on its `Environment:` line.

Confirm deletion in `worker_data_deletions["ATTEMPT"]` of
`myce status JOB_ID --json`. Check `verified: true` and the `removed` scopes.
`spec.worker_data` shows the setting. Every ended attempt gets a receipt,
including ones lost or moved before a result; until then
`worker_data_pending["ATTEMPT"]` names the host. Fail closed on pending.
`environment_view.method` identifies how a view was created. Job status
shows `environment_view.reason` when preparation used a different path. On repeat
attempts on the same worker, check for a view and the same
`environment:sha256:…` identity in `retained_artifacts`.
For a launch copy, the worker verifies its deletion with the attempt. The
receipt lists a newly built image if it remains cached. A pre-existing
image used to make the copy is omitted from the receipt.
`isolated_environments` lists the retained image digests built without
access to attempt files. The `retained` scopes include
`project_package_environment` for a project-scoped image,
`public_package_environment` for a shared public image and
`public_package_downloads` for any verified public wheel downloads still cached.
`shared_model_snapshots` means the job read a model from the worker's shared
cache; public hub models stay there, private and gated ones are deleted.
Uploaded wheel archives stay in the queue's project wheel store. The receipt arrives at the next
successful worker check-in. Accepted queue files and logs follow their usual
retention.

## Progress

Write stage progress to `MYCE_PROGRESS_FILE` (replace the file atomically, at
least every 30 seconds):

```json
{"stage_index": 1, "stage_count": 2, "completed": 10, "total": 100, "unit": "records"}
```

Status shows it as `application_progress`, with `stale: true` when the file
stops changing. Mycelium doesn't predict completion.

## Extension checks

Use `myce extension check --static FOLDER` to validate a recipe and
`myce extension add FOLDER` to register it. `myce extension list` reads
the queue registry. For a worker's cached qualification, add
`--gpu PLATFORM` and, when needed, `--environment-cache DIR`.

`myce extension check --gpu PLATFORM --device N --digest SHA256 NAME@VERSION`
runs an exact-digest check on the worker. Use `--timeout DURATION` to set an
execution deadline. By default the check runs until it exits or is cancelled.
Use `--reserve --key WINDOW_ID` for exclusive GPU qualification. The queue
binds the check to the physical device at that ordinal across attempts.
If the mapping changes, cancel the old check, verify the device and use a new key.
From elsewhere, submit the useful
job with `extension: NAME@VERSION` and `extension_digest`; the queue checks the
target first. A failed single-card check excludes that device. The job can move to
a healthy sibling or another machine, or wait as `cant_run_anywhere` naming the failed check. Fix
the extension or the machine, then run `myce extension check --key NEW_ID` to decide it
again (a new digest or a driver change also does). The check's data is the
baseline `input` bundled in the extension folder (`MYCE_CHECK_INPUT`). It sees
the job's models (`MYCE_MODEL_*`) but never the inputs of the job it runs
before. A check job's own declared inputs stay visible. Put generated files in
`MYCE_EXTENSION_CACHE`. Reuse the same key only to recover the same check.
Only Ctrl-C cancels a waiting check. If the wait fails for any other reason
(the queue is unreachable, the connection drops or the client is stopped), the
check job keeps its queue place and the command exits non-zero with the job ID;
re-attach with `myce wait JOB_ID`.
