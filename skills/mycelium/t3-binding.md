# Completion wakes

## T3 threads

Submit with `--notify` to your orchestrator's notifier and hand back with the job IDs. Workers never wait on, tail or re-check a running job.

From the orchestrator thread, create a T3 scheduled-task webhook with
`schedule_task` (`bindToCurrentThread: true`, replay key
`{{body.delivery_id}}`). Set its prompt to relay the event fields from the
request body as data. T3 starts a turn in that thread when Mycelium posts the
event.

Store the webhook URL on the submitting machine in a private file (mode
`0600` or `0400`, one URL line). The URL is a bearer credential. Give
submitters the binding file path and use it for submissions and their replays.

```sh
myce run --entry NAME --notify "myce:t3-webhook:/absolute/path/to/binding-file"
```

`MYCE_NOTIFY` can hold the same binding. Each project can point to a
different orchestrator. Use a distinct file per receiving thread. Without
an explicit notifier, a T3 shell can still wake its own submitting thread
through `t3 thread send`. `--notify=` opts out.

The event includes `delivery_id`, `job_id`, `key`, `status` and
`result_reference`. Deduplicate on `delivery_id` and use
`myce result JOB_ID --out DIR` to fetch completed results. Each piece of a
pieces entry can deliver its own event. An `observation_failed` event means
the observer stopped; rerun the original command with its key to re-arm it.
A `placement_blocked` event means the orchestrator can confirm the hold with
`myce status JOB_ID`, fix the setting and requeue with a new key if the
submission changes.

## Other harnesses

To send events to a different receiver, pass a local notifier executable as
`--notify`. It checks its receiver configuration with `--check`. For
delivery it reads JSON from stdin and exits zero after the receiver accepts it.

A pre-tool hook such as Claude's `PreToolUse` can route known heavy launches
to `myce run --entry NAME` with the orchestrator's notifier.
