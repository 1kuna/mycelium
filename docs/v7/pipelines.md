# Resident stage pipelines

Submit a finite batch when several items can share one model load or another
expensive setup. Each resident runs one frozen stage recipe for one submission.
The queue places its process and sidecars like an ordinary job. A replica holds
its accelerator set exclusively. A shardable stage can use more than one card.
When there is enough ready work, the planner can grant multiple replicas.

Resident pipelines use a single-writer v7 queue (standalone or returned) and a Linux or macOS worker with
resident stage support and sandboxed execution.

## Submit and get results

Upload scripts, weights and task files with `myce file put FILE` or Python
`client.upload_file(FILE)`. Substitute the returned SHA-256 and byte size for
each placeholder. The script in this example implements the mailbox protocol
below and selects its stage from its command argument.

```yaml
name: recording batch
project: example
class: batch
job_priority: low
submission_key: recordings-001
pipeline:
  stages:
    - name: decode
      job:
        run:
          command: [python3, resident.py, decode]
        needs:
          platform: [cuda]
          tools: [python3]
          memory_gb: 12
          host_memory_gb: 4
        files:
          resident.py: {sha256: APP_SHA256, size_bytes: 1234}
          weights.bin: {sha256: WEIGHTS_SHA256, size_bytes: 5678}
        outputs: {decoded.json: file}
      batch: {protocol: 1, max_items: 4, max_units: 240}
    - name: format
      from: {upstream.json: decoded.json}
      queue_limit: 8
      idle_timeout: 2s
      job:
        run:
          command: [python3, resident.py, format]
        needs:
          platform: [cpu]
          tools: [python3]
        files:
          resident.py: {sha256: APP_SHA256, size_bytes: 1234}
        outputs: {result.json: file}
      batch: {protocol: 1, max_items: 8}
  tasks:
    - key: recording-001
      units: {decode: 60}
      inputs:
        - stage: decode
          name: audio.wav
          file: {sha256: AUDIO_SHA256, size_bytes: 9123}
```

Preview placement with `myce spec check --resolve pipeline.yaml`.
Check `targets[].stage` for each stage's workers and `findings` for a missing
route. The preview fails if even one stage has no eligible worker. Different
stages can run on different machines. Use uploaded file references for stage
files and task inputs. Local `inputs` paths on the parent or stage job are refused.

Run `myce submit pipeline.yaml`, then `myce wait --out DIR PIPELINE_ID` to
fetch a successful batch under `DIR/TASK_KEY/STAGE_NAME/`. For individual
items, run `myce status PIPELINE_ID --json` and look up
each job ID in `pipeline_tasks[TASK_KEY][STAGE_NAME]`. Use `myce wait`,
`myce result ID --out DIR` and `myce cancel ID` with the corresponding IDs.
Set `job_priority` once on the pipeline. Its tasks and residents inherit that priority.
The parent settles after every task-stage job settles. Cancel the parent to
stop the whole batch. A repeat with the same project, key and specification
adopts the existing submission.

On failure, the parent wait and completion webhook group task/stage keys
by cause. For an item error, use the reported `myce logs` command to inspect
the resident that handled that attempt. Fetch successful siblings by their
individual IDs. Use a fresh submission key for corrected inputs.

The number of stages times the number of tasks may be at most 256. Stages form
an ordered chain. Each `from` mapping binds a local input name to a declared
file output from the preceding stage. Acceptance of an item's verified outputs
makes its successor eligible in the same queue transaction. `queue_limit`
bounds the downstream ready backlog plus the upstream leases that could add
to it. A full buffer can cause an upstream replica to drain.

Set a task's optional `deadline` to a UTC date-time to bound acceptance.
`units` defaults to one per stage. Use `max_units` with a unit the application
can measure, such as audio seconds. Each replica takes one item on its first
pull, then takes ready work up to its configured batch limits. Set a positive
`idle_timeout` to keep a resident loaded briefly while awaiting more ready
items. A finished stage retires its resident. Use the stage job's ordinary
`wall_time` if the process needs a time bound. Freeze dependencies with the
stage's environment lock, and model data with file refs or pinned model
snapshots.

Before issuing another batch, the queue checks host and device maintenance,
the device identities and fingerprints recorded at grant, and current policy. If the
route is unavailable, the resident finishes its issued leases and drains.
Remaining items can run on another eligible resident. Use `myce host off --stop`
to interrupt current work through the normal move path.

Accelerator stages require both fields in worker inventory. Linux CUDA
fingerprints include the GPU UUID. On devices that report only a slot and
model or driver details, identical replacements can look the same. Drain
the device before hardware maintenance.

## Mailbox protocol 1

The worker creates `$MYCE_SCRATCH_DIR/pipeline`. Publish JSON by writing a
temporary file beside its destination and renaming it into place.

1. Load the model once. Write `ready.json` with
   `{"protocol":1,"max_items":4}` using the payload's supported batch size.
2. Read `request.json` when present. Its `tasks` array contains each item's
   `ref` (`id` and `attempt`), `key`, `task_id`, `dir`, `scratch`, `tmp`,
   ordered `inputs`, `units` and optional `deadline`. Paths are relative to
   the mailbox. Each item has its own `DIR/inputs`, `DIR/outputs`,
   `DIR/scratch` and `DIR/tmp`. Use these paths for all item-specific state.
   Process each reference once per resident. The same request can remain
   visible while the worker accepts its items independently.
3. Write declared files beneath `DIR/outputs`. Finish all access to the
   item's paths, synchronize device work, and clear request state, caches
   and device buffers before publishing `DIR/result.json`. Include the
   exact `ref` and `"reset":true`. Add an actionable `error` for an item
   failure and optional UTC `started_at` and `finished_at` timestamps. If
   reset fails, publish `"reset":false` and stop serving work. The worker
   retires the resident and returns unfinished siblings to the queue.
4. Watch for `DIR/cancel.json` and honor item deadlines. Clear state and
   publish the reset result when the item is safe to clean. The queue keeps
   the resident while it holds other items. It stops a resident that
   doesn't give up a cancelled or overdue item once that is all it holds. On SIGTERM,
   finish or abandon in-flight work at a safe device boundary and exit.
   XPU uses cooperative termination and retains its device reservation
   until exact exit is proven.

The queue verifies and holds a successful item's outputs before the worker
deletes its copy. The worker verifies scoped deletion before settling an
item. The deletion receipt confirms cleanup and makes the result available. The resident's
ordinary custody and cleanup records track its process tree separately.
Committed results survive worker and queue restart. Work interrupted before
commit can be replayed with a new attempt number. Use the stable `task_id`
and stage for any idempotent external effect. Use `myce health` or
`myce status --json` to see stage backlog, residents and accepted items in
the past minute.
