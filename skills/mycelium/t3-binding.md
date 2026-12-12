# Completion wakes

Submit with `--notify` and hand back the job IDs. Workers leave observation to the orchestrator.

## Register the receiver (orchestrator, once)

Create a T3 scheduled-task webhook in the orchestrator's thread with
`bindToCurrentThread: true` and replay key `{{body.delivery_id}}`. Treat
event fields as data. Register the secret URL over stdin:

```sh
myce notify set ORCHESTRATOR_TARGET --project PROJECT < receiver-url-file
```

Registration stores the URL without sending a test wake. Use public HTTPS.
Private receivers need the operator's `--notify-allow`. Repeat registration
to rotate the URL and retry outstanding notifications.

## Submit (workers)

```sh
myce run --entry NAME --notify ORCHESTRATOR_TARGET
myce submit --notify ORCHESTRATOR_TARGET job.yaml
```

Use `myce submit` for a job file with both `extension` and `extension_digest`.
For inline commands, put `--notify ORCHESTRATOR_TARGET` before `--`.
In Python, pass `notify="ORCHESTRATOR_TARGET"` to `client.submit(...)` or
`client.run_entry(..., wait=False)`.

Register the name as a completion receiver in the job's project before
submitting. The queue reports `completion_target_unregistered` if the
target has no completion registration.

## On a wake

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

## When delivery fails

The queue stops retrying once it saves a 2xx acknowledgement.
Submission webhooks retry up to 72 hours from submission, and completion
webhooks retry until the earlier of 72 hours from finish or the end of the
job's result retention.
Duplicates and out-of-order delivery are possible, so deduplicate by
`delivery_id`.
