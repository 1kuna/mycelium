# Pause, resume, resize and cancel

Detail for job control in [the guide](../SKILL.md#while-it-runs). Each
command keeps the job's ID and submission key.

## Pause and resume

Pause your own queued job with `myce pause JOB_ID --reason TEXT` and resume it
with `myce resume JOB_ID`. Add `--until RFC3339` for automatic resume. A
generated start window is suspended during the pause, including for children
paused by their parent. The full window starts again on resume or when any
outstanding dependency becomes ready. A caller's absolute `start_by` still
applies during the pause.

For a running job, use `myce pause JOB_ID --yield --project NAME --reason TEXT`.
Wait for the attempt's exact release and `paused` state before resuming.
Non-resumable yield requires `--confirm-restart`. See
[reservations and pausing](waiting.md#reservations-and-pausing) for the yield
behaviour.

Pausing is for real stops. To order your own work, submit later stages with
`after:`; a paused job is hidden from the queue and leaves machines idle.

## Fenced automated control

For automated pause/resume, require `fenced_job_control` in the serving queue's
`queue_capabilities`. `paused_start_window_frozen` is a separate capability.
Use the [fenced routes](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#fenced-job-control)
with exact job IDs and increasing per-job `control_generation` values. Pause
also takes `project`, `reason` and `if_attempt`. To protect a hold that can
change between GET and Pause, require `fenced_job_control_if_revision` and send
`if_revision` from the same GET as the attempt. Resume requires `if_revision`
and can seal an already runnable job against a delayed pause. For both routes,
use the current `pause_revision` (zero when absent). A revision conflict means
read again before deciding whether to issue another control. After a lost
reply, read exact job GET for `control`, `pause_revision` and job state. Retry
the same body or reconcile against the current receipt before issuing a new
intent. Use the fenced keyed cancel route to exclude further controls and
launches, then observe exact-attempt release.

To gate on release without cancelling, read `execution_release` from exact job
GET. Wait on `pending`. Both `confirmed` and `not_applicable` mean no host
custody remains at that snapshot. A missing field or an expired record gives
no release evidence.

Before relying on a frozen start window for a batch pause, check that the live
queue's `queue_capabilities` list contains `paused_start_window_frozen`. Read it
from `myce status --json` or `GET /api/status`. Treat an absent field or entry as
unsupported.

## Resize a queued job

An operator can set a queued job's RAM charge and hard limit in place with
`myce job resize --project NAME --host-memory-gb GIB --by REQUESTER --reason TEXT JOB_ID...`.
Keep the same job IDs and submission keys. A batch containing an assigned,
active or unreleased attempt is refused. See
[queue maintenance](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#set-a-queued-jobs-host-ram-charge-and-limit).

## Cancel

`myce cancel --wait JOB_ID` waits for exclusion and release. A timeout before
acknowledgement leaves the outcome uncertain. A pending release at the deadline
exits 75 with the last acknowledgement. Retry by the same ID or project/key.
For fan-out, cancel the parent and read its aggregate release. See
[abort and wait for release](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#abort-and-wait-for-release).
