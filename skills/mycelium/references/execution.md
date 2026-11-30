# Execution features

Opt-in features named in [the guide](../SKILL.md).

## Checkpoints

`advanced: {resumable: true, checkpoint: local_files}` makes a command
resumable. With the Python `Checkpoint` helper:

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
declare `preemptible: true` so it can restart elsewhere. When writing to a NAS
yourself, write files in their final folder and publish a small manifest
last; don't rename fresh folders over SMB.

## Fixed warm pieces

`advanced: {warm_pieces: fixed}` with `pieces:` runs one main process that
loads a model once and handles items in turn. Main loops on the worker
helper's `next()`, writes that item's outputs and calls `success()` or
`failure()`; when `next()` returns `None`, it exits. Unsettled items run again
in the next attempt. Fetch results as `KEY/OUTPUT` with
`myce result PARENT --out DIR`. See the
[Python loop](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#fixed-warm-pieces).

## Card sharing

Measured single-card jobs can share a card. The queue learns a card charge
from clean runs of the same entry, so submit comparable runs as items of one
entry with their own `--key`. Set `memory_class: per_item` when items differ
in size, or `advanced: {exclusive_device: true}` when a job needs the card to
itself.

## Extension checks

`myce extension check --gpu PLATFORM --device N --digest SHA256 NAME@VERSION`
runs an exact-digest check on the worker. From elsewhere, submit the useful
job with `extension: NAME@VERSION` and `extension_digest`; the queue checks the
target first. Put generated files in `MYCE_EXTENSION_CACHE`.

## Ephemeral worker data

`advanced: {worker_data: ephemeral}` keeps an offline, non-resumable job's
data in a private attempt folder removed after it ends (Linux workers only).
Confirm `worker_data_cleanup.state: complete` in
`myce status JOB_ID --history --json` before claiming removal.

## Progress

Write stage progress to `MYCE_PROGRESS_FILE` (replace the file atomically, at
least every 30 seconds):

```json
{"stage_index": 1, "stage_count": 2, "completed": 10, "total": 100, "unit": "records"}
```

Status shows it as `application_progress`, beside `runtime.elapsed_seconds`
and `runtime.last_accepted_seconds` (how long this work took last time).
Mycelium doesn't predict completion.
