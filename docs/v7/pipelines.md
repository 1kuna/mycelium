# Resident pipelines

- A keyed submission freezes an ordered list of stage recipes and bounded task inputs.
- Each task-stage execution is an addressable job, with the existing result, wait, cancel, history and retention APIs.
- The planner grants each replica an ordinary host/device reservation and charges its entire process tree, including sidecars.
- The planner can run a replica on each eligible card. A stage uses one card when it fits and can request sharding for larger models.
- The application loads once, advertises readiness and takes one task on its first pull. Subsequent pulls take available work up to the batch limits.
- Verified task outputs make the next stage ready in the same queue transaction. A downstream queue limit reserves room for upstream leases.
- A downstream stage can ask a redundant upstream replica to drain a card while another upstream replica keeps processing.
- Committed task results are the movable checkpoint. Unfinished leases requeue after a planned move or at the [custody deadline](custody-model.md#pipeline-task-leases). A returning replica can prove custody of each expired lease until that task's replacement commits or the recovery window ends. A lost replica keeps its physical grant until the worker accounts for its tree.
- Each task has separate file verification and scoped deletion evidence. The submission issues one completion with all known terminal findings.
- A replica serves exactly one stage of one submitted pipeline. Its recipe, model weights and dependencies use the job's immutable inputs and environment. [MY-69](../DECISIONS.md#my-69)

## Submit

Use `myce file put` or `Client.upload_file` for application files, weights and
task data. Use the returned SHA-256 and size in the job specification.
This example uses symbolic digests and sizes.

```yaml
name: recording pipeline
project: example
class: batch
submission_key: recording-batch-001
pipeline:
  stages:
    - name: decode
      job:
        run:
          command: [python3, resident.py, decode]
        needs:
          platform: cuda
          tools: [python3]
          memory: auto
        advanced:
          worker_data: ephemeral
          exclusive: device
        files:
          resident.py: {sha256: APP_SHA256, size_bytes: 1234}
          weights.bin: {sha256: MODEL_SHA256, size_bytes: 5678}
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
          platform: cpu
          tools: [python3]
        advanced:
          worker_data: ephemeral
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
          file: {sha256: INPUT_SHA256, size_bytes: 9123}
```

Submit with `myce submit FILE` or `POST /api/jobs`. The batch can contain up
to 256 task-stage executions, the same bound as a v7 wait group. The submission
key adopts the exact batch on replay. Task keys are unique within that batch and
map to opaque job IDs in `pipeline_tasks[task_key][stage_name]`. The first
stage's job ID also identifies that task across the pipeline as `task_id`. Set
`deadline` on a task for an absolute cutoff on acceptance. The task's inputs
list names the stages that receive each file. `from` maps the immediately
preceding stage's output paths to local input names, appended in lexical order.

Use ordinary stage jobs to set the environment lock, snapshots with pinned
revisions, sidecars and their readiness probes, device needs, and placement
exclusions. Put host allowlists and exclusions on the stage jobs. Pipeline
tasks use their own `deadline`. Resident replicas have no start or give-up
windows, including in production. A stage may include content-addressed code and model assets under
`job.files`. Use separate recipes for different batch shapes. For a first run
with no observations, a measured initial host/device size helps the planner pack
independent replicas. Observations use the whole replica and scope learning by
recipe, backend and configured batch limit.

A downstream `queue_limit` bounds the number of its ready inputs plus upstream
leases that can produce more. Once the buffer is full, upstream replicas drain
at their next boundary. A draining replica stops serving its stage. Another
replica can start on a free card as soon as downstream room opens, while the
draining replica holds its own card until the worker confirms exit. The
planner expects that card to free during the resident's save window. After
that window, a waiter can ask one alternate holder to yield and waits for
its release or stop window before asking another. Set a positive `idle_timeout` to keep a loaded worker while it awaits more input to
its own stage. A finished stage drains immediately. Batches use ready tasks without a
fill delay. With `max_units`, choose a unit the application measures and supply
the corresponding positive `units[stage]` for each task. The default is one.

## Native stage protocol

The replica starts its regular native command once, after any sidecars are ready.
The mailbox is `$MYCE_SCRATCH_DIR/pipeline`. Publish JSON with a temporary file
and atomic rename on the same filesystem.

1. After loading the model, write `ready.json` with
   `{"protocol":1,"max_items":4}`. The worker uses the smaller of that limit and
   the declared limit.
2. Read `request.json` when it appears. Its `tasks` array gives each task's
   `ref` (`id` and `attempt`), `key`, `task_id`, `dir`, ordered `inputs`, `units`
   and optional `deadline`. The `scratch` and `tmp` paths name the task's
   writable scratch and temporary directories relative to the mailbox.
   Process each reference once for the lifetime of the replica. Task paths are
   relative to the mailbox. The worker prepares `DIR/inputs`, `DIR/outputs`
   `DIR/scratch` and `DIR/tmp` before it offers the request.
3. Write declared outputs beneath `DIR/outputs`. Synchronize GPU work and clear
   request-specific state and caches before publishing `DIR/result.json` with
   the task's `ref`. Include an actionable `error` for a deterministic task
   failure. Optional UTC `started_at` and `finished_at` dates record application
   milestones. Mycelium reads each result independently while the batch runs.
   Malformed result records fail their own task.
4. Handle `drain.json` and SIGTERM as requests to exit. A drain writes the
   marker and sends SIGTERM using the planned move's save window. A planned
   move can send SIGTERM before a task publishes its result. Finish or
   abandon in-flight work at a safe GPU boundary and exit within that window.
   XPU residents receive cooperative termination and keep the device until
   they exit. Drains settle as planned stops and leave queued tasks available
   for the next replica. Confirmed exit faults stay in the resident's
   attempt history. Consecutive stops with confirmed faults at the same
   reservation spend the normal retry budget. A crash or emergency stop can
   replay an uncommitted task-stage execution, so external effects must use
   its stable task identity for idempotency.

The replica can reuse read-only recipe dependencies and model state. Every
task in a batch shares the same process and can access its peers' directories.
Use the task's `scratch` and `tmp` paths for request-local data and pass them
explicitly to libraries or subprocesses. The process's `$TMPDIR` is shared,
and changing it for the process would affect every task in the batch. Discard
request state before publishing a result.

For an ephemeral stage, the first verified receipt covers removal of the
`task_tree` and `task_staging` paths. Its `retained` list names the
`replica_tree`, including any copies the application left in shared temp,
scratch, or sibling directories. The replica's receipt verifies deletion of
its private tree and data-bearing custody record after exit. That receipt
also updates each covered task attempt's evidence to `replica_tree` and
`replica_custody_payload`. A machine that never returns cannot prove
deletion.

A cancelled task confirms release as soon as its scoped deletion receipt
is recorded. The resident can still hold the device and process other tasks.

## Read results

Use `myce status PIPELINE --json` for the task ID map and `myce status TASK
--json` for a task-stage's dependency, accepted output references, resident
attempt, worker build, backend, card, timing and ephemeral deletion receipts.
Task IDs work with `myce wait`, `myce status --history`, `myce cancel --wait`
and `myce result`. Use `POST /api/wait` with each task's last seen
revision, or page `GET /api/jobs/TASK/ledger?after=CURSOR` for task events.
A downstream failure keeps its own upstream result
available. Cancelling an active task prevents acceptance and waits for its
batch boundary. The other tasks and the worker continue.

`myce status` and `myce health` show blocked, ready, active, accepted and failed
tasks, ready/starting/draining replicas and accepted tasks in the last minute.
Submission settlement and resident drain are separately observable.
