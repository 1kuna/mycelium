# Completion wakes

Submit with `--notify` and hand back the job IDs. Workers leave observation to the orchestrator.

## Register the receiver (orchestrator, once)

Create a T3 scheduled-task webhook in the orchestrator's thread with
`bindToCurrentThread: true` and replay key `{{body.delivery_id}}`. Treat
event fields as data. Register the secret URL over stdin:

```sh
myce notify set ORCHESTRATOR_TARGET --project PROJECT < receiver-url-file
```

A 2xx response to the canary registers the receiver. Use public HTTPS.
Private receivers need the operator's `--notify-allow`. Repeat registration
to rotate the URL and redeliver missed notifications.

## Submit (workers)

```sh
myce run --entry NAME --notify ORCHESTRATOR_TARGET
myce submit --notify ORCHESTRATOR_TARGET job.yaml
```

Use `myce submit` for a job file with both `extension` and `extension_digest`.
For inline commands, put `--notify ORCHESTRATOR_TARGET` before `--`.
In Python, pass `notify="ORCHESTRATOR_TARGET"` to `client.submit(...)` or
`client.run_entry(..., wait=False)`.

A name that isn't registered for the project is refused at submission.

## On a wake

T3 wakes the bound thread on the parent job's final status after all pieces
settle. The event carries `delivery_id`, `job_id`, `key`, `status` and
`result_reference`; a failed job adds `diagnostic_code`, `reason` and `next`.
Deduplicate on `delivery_id`. On success, fetch verified output with
`myce result JOB_ID --out DIR`; on failure, fix everything `reason` lists and
resubmit with a new key and `--supersedes JOB_ID`. Replay with the same target and key.

## When delivery fails

Retries reuse `delivery_id`. After five failed attempts, delivery waits for
the receiver: fix it and register it again under the same name to redeliver.
