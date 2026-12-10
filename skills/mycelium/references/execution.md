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
source, inputs, models, environment, outputs, scratch and logs in a private
attempt folder that the worker deletes after the queue accepts the result.
Confirm deletion in `worker_data_deletions["ATTEMPT"]` of
`myce status JOB_ID --json`: `machine`, `at`, the `removed` scopes and
`verified: true`. The receipt arrives on the worker's next successful
check-in; until it does, deletion is unconfirmed. Accepted queue files and
logs follow their usual retention.

To reuse an ephemeral job's environment, use SHA-256-pinned public wheels in
`requirements.txt` or a frozen `uv.lock` with its `pyproject.toml`. Direct HTTPS
wheels from PyPI, PyTorch or GitHub release assets can use `#sha256=...` or a
separate `--hash=sha256:...` flag in requirements. A lock that needs a source
build, VCS, a local path or Pixi stays inside the attempt. Write job data in
the attempt's writable directories. The deletion receipt lists the observed
public environment and recipe-associated direct wheel downloads under `retained`.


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
