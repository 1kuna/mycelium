# Execution features

Opt-in features named in [the guide](../SKILL.md).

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
tested `resume_compatibility` across targets. A non-resumable experiment may
declare `preemptible: true` so higher tiers can move it to restart elsewhere.
A sudden stop resumes from the last accepted generation.

## Ephemeral worker data

`advanced: {worker_data: ephemeral}` keeps a non-resumable job's staged
source, inputs, models, outputs, scratch and logs in a private attempt folder
that the worker deletes after the queue accepts the result. Eligible Python
jobs can activate a writable, attempt-owned view of a verified wheel
image using APFS cloning, Linux reflinks, or a Linux OverlayFS view. Package
installs into that view are private to the attempt. An attempt-local install
or a cache-only grant can use an image that's already ready. The worker can
build a new image when it admits a cold shared environment install. If no
usable view is available, an ordinary lock uses ordinary environment
preparation. A [`pylock.toml` wheel recipe](submit.md#prebuilt-python-wheels)
requires a verified image and a writable view.

Confirm deletion in `worker_data_deletions["ATTEMPT"]` of
`myce status JOB_ID --json`. Check `verified: true` and the `removed` scopes.
`environment_view.method` identifies how a view was created. Job status shows `environment_view.reason` when ordinary preparation was used. On repeat
attempts on the same worker, check for a view and the same
`environment:sha256:…` identity in `retained_artifacts`. The `retained`
scopes are `project_package_environment` for an image containing uploaded
wheels, `public_package_environment` for a public-only image and
`public_package_downloads` for any verified public wheel downloads still cached.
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

`myce extension check --gpu PLATFORM --device N --digest SHA256 NAME@VERSION`
runs an exact-digest check on the worker. From elsewhere, submit the useful
job with `extension: NAME@VERSION` and `extension_digest`; the queue checks the
target first. A failed check runs once per machine: the job then moves to
another machine or waits as `cant_run_anywhere` naming the failed check. Fix
the extension or the machine, then run `myce extension check` to decide it
again (a new digest or a driver change also does). Put generated files in
`MYCE_EXTENSION_CACHE`. For a check that needs a whole host, add `--reserve`.
