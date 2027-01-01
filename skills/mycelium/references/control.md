# Pause, resume and cancel

Every command keeps the job's ID and key.

- `myce pause JOB_ID --reason TEXT` pauses a queued job (`--until RFC3339`
  resumes it automatically). Pause again to change the deadline or reason.
  `myce resume JOB_ID` releases the job's pause. `--project PROJECT` checks
  ownership before resuming. A piece still waits if its parent is paused.
  A start window is suspended while paused.
- `myce pause JOB_ID --yield --project NAME --reason TEXT` stops a running
  job through a save; wait for `paused` before resuming. A job that can't save
  needs `--confirm-restart`.
- `myce cancel --wait JOB_ID` returns once the queue confirms the attempt
  released its machine; exit 75 means release was still pending at the
  deadline. Cancel a pieces job through its parent.

Outside the job's checkout, use `--project NAME` with `myce cancel` or `myce pause`.

Order work with `after:`.

`myce host off HOST --reason TEXT` holds a host for your agent session.
`myce host on HOST` releases your hold and lists any that remain.
If your hold is still listed after changing sessions, run `myce host on HOST --hold ID`.

For automated control, use the same
[pause and resume routes](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#pause-queued-work)
with exact job IDs and the job's current `pause_revision` as `if_revision`.
After a lost reply, read the job before sending a new intent.

An owner pause survives worker loss and replacement. After an infrastructure
failure before the command started, `myce status JOB_ID` can offer a resume;
`myce resume` or `client.resume()` with the same ID reuses the retained
checkpoint, which the queue keeps until you resume or cancel.
