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

Pausing is for real stops; to order work, use `after:`.

For automated control, use the same
[pause and resume routes](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#pause-queued-work)
with exact job IDs and the job's current `pause_revision` as `if_revision`.
After a lost reply, read the job before sending a new intent. The fenced
`/control` routes and `control_generation` were removed.

An owner pause survives worker loss and replacement. Explicitly resume a saved
memory-pressure pause from an older release. For an infrastructure failure
before main or sidecars started, `myce status JOB_ID` can offer resume once
custody is released. Use the same ID with `myce resume` or `client.resume()`
to reuse the retained checkpoint. The queue holds eligible recovery data until
you resume or cancel.
