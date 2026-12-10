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
On macOS and Linux, pinned uv locks and hashed requirements can reuse a
shared image when uv resolves the packages to verified public HTTPS wheels.
The job activates an attempt-private Linux overlay, filesystem clone, or
full copy. Local dependencies, requirements with custom index directives,
and source-only packages are prepared inside the attempt.
GPU work can wait for a running background build of its environment. If
that build fails, the job can receive a grant and prepare inside the attempt.

Confirm deletion in `worker_data_deletions[ATTEMPT]` from
`myce status JOB_ID --json`. The receipt includes `verified: true` and
`removed` scopes. `retained_artifacts` identifies the retained environment
and wheels, including verified downloads from a build that fell back to
attempt-local preparation. `environment_view` reports the private view
method and duration in nanoseconds. The receipt arrives on the worker's next
successful check-in. Accepted queue files and logs follow their usual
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
