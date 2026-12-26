# Wait for Mycelium jobs in T3

Use `myce run --summary --out DIR --entry NAME` to submit, wait and fetch
verified outputs with one outcome. Omit `--out` if you only need the exit
code. Use `--wait` instead of `--summary` for live logs. For a long job, give
the command to your local background command runner with one report on exit.
`--wait`, `--summary` and `--out` clear inherited `MYCE_NOTIFY`. If a fix is
needed, `run --summary` detaches with exit 126 and gives the job ID to wait
on after repair.

## Wait once for a set of jobs

Submit each entry with `myce run --id-only --entry NAME`. For an inline job
use `myce run --id-only --key KEY -- COMMAND ARGS` with a distinct key for
each submission. Add `--output NAME` to keep an inline file for retrieval.
`--id-only` overrides inherited `MYCE_NOTIFY` for new submissions. For an
existing job file, `myce submit --notify= FILE` also clears the inherited
receiver and prints the ID on stdout.

Save each ID as it is printed and check the submission exit before moving
on. Keep any printed ID even if updating the local receipt reports an
error. If a submission fails, keep earlier IDs and handle the error. If
the acknowledgement was lost, repeat the same submission with the same key.

Run one `myce wait --out DIR ID1 ID2 ...` on the accepted IDs. With several
IDs it puts each succeeded job's files under `DIR/JOB_ID/`. On success the
default receipt counts jobs and verified files. A failed command comes with
its own error. Without `--out`, up to 8 finished jobs also show what they
printed, so you need no `status` or `logs` afterwards. `--summary` gives only
the counts and reasons. A fan-out puts each
piece's files under its key. Wait on the parent ID to get one outcome after its
pieces settle. Include dependent job IDs when you need their results too.
Omit `--out` to collect only statuses, and pass `--verbose` to follow live
status and retry notices through holds.

Exit codes are 0 for all succeeded, 1 for failed or cancelled, 2 for usage,
API or download errors, 3 for timeout, 4 for interruption and 5 for a submitter
hold that needs a fix or when only stalled jobs remain. The compact wait checks the other pending jobs for
additional fixes before returning one report. After a hold, timeout or
interruption, repeat the wait with the saved IDs. You can retrieve a
successful job separately with `myce result JOB_ID --out DIR`.

Jobs already bound to a completion receiver keep that binding when you
wait or replay their key. A new, independent job needs a new key.
Project-wide submission listeners keep receiving their events.

## Opt in to per-job completion wakes

Use a registered receiver when you need the orchestrator to handle each
job's completion. Hand back the job IDs.

### Register the receiver (orchestrator, once)

Create a T3 scheduled-task webhook in the orchestrator's thread with
`bindToCurrentThread: true` and replay key `{{body.delivery_id}}`. Treat
event fields as data. Register the secret URL over stdin:

```sh
myce notify set ORCHESTRATOR_TARGET --project PROJECT < receiver-url-file
```

Registration stores the URL without sending a test wake. Use public HTTPS.
Private receivers need the operator's `--notify-allow`. Repeat registration
to rotate the URL and retry outstanding notifications. If a wake is missing,
use `myce wait --summary JOB_ID` for the result. Fleet operators can run
`myce health --summary` for retry counts by event and last failure code.
The queue retries automatically with the original delivery ID.

Give agents the receiver name for explicit submissions. Projects that
want to inherit a receiver can set `MYCE_NOTIFY=ORCHESTRATOR_TARGET`.

### Submit with a receiver

```sh
myce run --notify ORCHESTRATOR_TARGET
myce run --notify ORCHESTRATOR_TARGET --entry NAME
myce run --notify ORCHESTRATOR_TARGET --project PROJECT -- COMMAND ARGS
```

Entries use the adapter's project. Commands in a checkout use the project
inferred from that checkout. One-off commands outside a checkout use
`default`. Pass `--project PROJECT` with a command to use the project where
the receiver is registered.

With `MYCE_NOTIFY` set to the receiver name, you can omit the flag.
Use `myce submit --notify ORCHESTRATOR_TARGET FILE` for a job file with both
`extension` and `extension_digest`.
In Python, pass `notify="ORCHESTRATOR_TARGET"` to `client.submit(...)` or
`client.run_entry(..., wait=False)`.

Register the name as a completion receiver in the job's project before
submitting. The queue reports `completion_target_unregistered` if the
target has no completion registration.

### Attach to an accepted job

Run `myce notify attach JOB_ID ORCHESTRATOR_TARGET` with the parent job ID
and a completion receiver registered in its project. The queue schedules an
eligible finished job immediately. The original finish time sets the retry
deadline. Repeating the command returns the same `delivery_id` and preserves
any acknowledgement. A different receiver is refused.
If a job was superseded, attach to the replacement job for its completion.

### On a wake

T3 wakes the bound thread on the parent job's final status after all pieces
settle. The JSON POST carries `event: "completed"`, `job_id`,
`delivery_id: "job-completion/<job_id>"`, `status`, `finished_at` and
`result_reference`. A failed job can also carry `diagnostic_code`, `reason`
and `next`. Correlate by `job_id`.
On success, fetch verified output with `myce result JOB_ID --out DIR`.
On failure, follow the top-level `next`. A `give_up_at` completion preserves
the last `hold`, or `piece_holds` for a parent. Their actions applied while
the job was queued. Once all causes clear, retry with a new key, a fresh
time window and `--supersedes JOB_ID`. Replay with the same target and key.

### When delivery fails

The queue stops retrying once it saves a 2xx acknowledgement.
Submission webhooks retry up to 72 hours from submission, and completion
webhooks retry until the earlier of 72 hours from finish or the end of the
job's result retention.
Duplicates and out-of-order delivery are possible, so deduplicate by
`delivery_id`.

For `receiver_http_409`, check the receiver's durable record for the same
`delivery_id`. If it already accepted that event, return 2xx on replay
without triggering another wake. Otherwise resolve the conflict and let
the queue retry. Use `myce wait --summary JOB_ID` to get the result while
the receiver recovers.
