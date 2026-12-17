# Wait for Mycelium jobs in T3

Run a short job in the shell with `myce run --wait -- COMMAND ARGS` or
`myce run --wait --entry NAME`. Use `myce run --out DIR` to fetch declared
outputs on success. For a long job, give the same command to your local
background command runner and have it report once on exit. Both flags
override inherited `MYCE_NOTIFY`.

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

Run `myce wait --summary ID1 ID2 ...` once on the accepted IDs. For long waits,
give that one command to the local runner. It reports the success count and
any failed or cancelled IDs with the next action after the whole set settles.
Exit codes are 0 for all succeeded, 1 for failed or cancelled, 2 for usage or
API errors, 3 for timeout and 4 for interruption. After an interruption or
timeout, run the same wait on the saved IDs. Fetch outputs with
`myce result JOB_ID --out DIR`.

Jobs already bound to a completion receiver keep that binding when you
wait or replay their key. A new, independent job needs a new key.
Project-wide submission listeners, where configured, also keep receiving
their events.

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
to rotate the URL and retry outstanding notifications.

Give agents the receiver name for explicit submissions. Projects that
want to inherit a receiver can set `MYCE_NOTIFY=ORCHESTRATOR_TARGET`.

### Submit with a receiver

```sh
myce run --notify ORCHESTRATOR_TARGET
myce run --notify ORCHESTRATOR_TARGET --entry NAME
myce run --notify ORCHESTRATOR_TARGET --project PROJECT -- COMMAND ARGS
```

Entries use the adapter's project. Inline commands use `default` unless
you pass `--project PROJECT`, even when run from a project checkout. Use the
project where the receiver is registered.

With `MYCE_NOTIFY` set to the receiver name, you can omit the flag.
Use `myce submit --notify ORCHESTRATOR_TARGET FILE` for a job file with both
`extension` and `extension_digest`.
In Python, pass `notify="ORCHESTRATOR_TARGET"` to `client.submit(...)` or
`client.run_entry(..., wait=False)`.

Register the name as a completion receiver in the job's project before
submitting. The queue reports `completion_target_unregistered` if the
target has no completion registration.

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
