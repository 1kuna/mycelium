# Completion wakes

Submit with `--notify` to your orchestrator's notifier and hand back with the job IDs. Workers never wait on, tail or re-check a running job.

## Register the receiver (orchestrator, once)

Create a T3 scheduled-task webhook in the orchestrator's thread
(`bindToCurrentThread: true`, replay key `{{body.delivery_id}}`). Its prompt
reads the event fields as data. Register its URL under a name for your
project. The URL is a secret, so pass it on stdin, never as an argument:

```sh
myce notify set ORCHESTRATOR_TARGET --project PROJECT < receiver-url-file
```

The queue POSTs a canary (`"status": "canary"`) and registers the receiver
only when it answers 2xx, so expect one canary wake. The receiver must be a
public HTTPS address, as T3's webhooks are; a private one needs the queue
operator's `--notify-allow`. The reply names the
receiver and never echoes the URL. Run the same command to rotate the URL;
the queue then redelivers any notification that receiver missed.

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

T3 wakes the bound thread once per submitted job. For a job with pieces, the
queue sends only the parent job's final status after its pieces settle.
Individual pieces and intermediate attempts never wake the thread.
The event carries `delivery_id`, `job_id`, `key`, `status` and
`result_reference`. Deduplicate on `delivery_id` and fetch verified output
with `myce result JOB_ID --out DIR`. Keep the same target and key on a
replay.

## When delivery fails

The queue retries a failing receiver with the same `delivery_id`. The job's
`notify.state` shows `retrying`, then `failed` after five attempts, and the
job and `myce status` carry a `notify_retrying` or `notify_failed` finding
that names the receiver and what the queue saw. Fix the receiver, then run
`myce notify set` again with the same name to redeliver.
