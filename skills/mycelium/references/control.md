# Pause, resume and cancel

Every command keeps the job's ID and key.

- `myce pause JOB_ID --reason TEXT` pauses a queued job (`--until RFC3339`
  resumes it automatically); `myce resume JOB_ID` resumes it. A start window
  is suspended while paused.
- `myce pause JOB_ID --yield --project NAME --reason TEXT` stops a running
  job through a save; wait for `paused` before resuming. A job that can't save
  needs `--confirm-restart`.
- `myce cancel --wait JOB_ID` returns once the queue confirms the attempt
  released its machine; exit 75 means release was still pending at the
  deadline. Cancel a pieces job through its parent.
- Operators correct a queued job's RAM charge with `myce job resize`.

Pausing is for real stops; to order work, use `after:`.

For automated control, use the
[fenced routes](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#fenced-job-control)
(capability `fenced_job_control`) with exact job IDs, a rising
`control_generation` and the job's current `pause_revision`. After a lost
reply, read the job before sending a new intent.

## Scoped queue credentials

An always-on service gets only what it needs in one project. The fleet owner
runs:

```sh
myce credential issue --project PROJECT --capabilities read,control --out PRIVATE_FILE
```

The service sets `MYCE_QUEUE` and `MYCE_PROJECT_TOKEN_FILE` in its private
environment. Capabilities:

- `read`: job status and detail, accepted result downloads, retry pins.
- `control`: hold, pause, resume, cancel (add `read` to check revisions).
- `file-custody`: create and release retry pins.

Everything else (submitting, uploads, logs, waits) needs fleet-owner
authority. Revoke with `myce credential revoke ID`; to rotate, issue a new
file, switch, then revoke the old one. Keep credentials out of specs, logs and
arguments.
