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

For automated control, add
[fencing](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#fenced-job-control)
to the same pause and resume routes (capability `fenced_job_control`): exact
job IDs, a rising `control_generation` and the job's current `pause_revision`.
After a lost reply, read the job before sending a new intent.

