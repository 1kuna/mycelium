# Completion wakes

Submit with `--notify` to your orchestrator's notifier and hand back with the job IDs. Workers never wait on, tail or re-check a running job.

The orchestrator creates a T3 scheduled-task webhook in its thread
(`bindToCurrentThread: true`, replay key `{{body.delivery_id}}`).
Its prompt reads the event fields as data. Give the URL privately to the
queue operator, who registers a target name for that project.

```sh
myce run --entry NAME --notify ORCHESTRATOR_TARGET
```

The queue posts terminal job events, and T3 wakes the bound thread. The
event carries `delivery_id`, `job_id`, `key`, `status` and
`result_reference`. Deduplicate on `delivery_id` and fetch verified output
with `myce result JOB_ID --out DIR`. Preserve the same target and key on
a replay. Use an updated CLI and queue that support named targets.

Register or rotate the target through `POST /api/notifications`. The queue
delivers a canary before storing the receiver URL, and a failed rotation keeps
the previous receiver. The reserved `queue/health` target receives fleet
health alerts through this same queue-owned path.
