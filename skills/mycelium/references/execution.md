# Execution features

Opt-in features named in [the guide](../SKILL.md).

## Checkpoints

`advanced: {resumable: true, checkpoint: local_files}` makes a command
resumable; it is the only checkpoint format new submissions accept. A spec
with `resumable: true` alone, or `checkpoint: local_first`, is refused with
`checkpoint_policy_unsupported`: add `checkpoint: local_files` and save with
the helper (a JSON `local_first` writer becomes `save(value)`). Pieces,
`after:` stages and extensions keep `resumable: true` with no policy for now.
Without Python, write the [same layout](https://github.com/1kuna/mycelium/blob/main/docs/files.md#writers-without-the-python-helper).
With the Python `Checkpoint` helper:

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

A past-due stop or sudden loss resumes at the last accepted generation. Work
queued in an older format converts on its next start. During that
conversion, the previous verified generation stays authoritative
until the queue verifies and accepts the replacement. Check
`last_verified_checkpoint` and `checkpoint_conversion_failure` in job status.

## Card sharing

Measured single-card jobs can share a card. The queue learns a card charge
from clean runs of the same entry, so submit comparable runs as items of one
entry with their own `--key`. Set `memory_class: per_item` when items differ
in size, or `advanced: {exclusive: device}` when a job needs the card to
itself.

## Extension checks

`myce extension check --gpu PLATFORM --device N --digest SHA256 NAME@VERSION`
runs an exact-digest check on the worker. From elsewhere, submit the useful
job with `extension: NAME@VERSION` and `extension_digest`; the queue checks the
target first. A failed check runs once per machine: the job then moves to
another machine or waits as `cant_run_anywhere` naming the failed check. Fix
the extension or the machine, then run `myce extension check` to decide it
again (a new digest or a driver change also does). Put generated files in
`MYCE_EXTENSION_CACHE`.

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
