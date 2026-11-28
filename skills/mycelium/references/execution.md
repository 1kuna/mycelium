# Execution features

Detail for opt-in execution features named in [the guide](../SKILL.md):
checkpoints, warm pieces, accelerator card sharing, extension checks,
ephemeral worker data and catalog model serving. For inputs, environments and
isolation, see [submit](submit.md).

## Checkpoints

Make work checkpointable or otherwise resumable. When higher-priority work
needs its memory, Mycelium can stop and requeue the attempt. Work that cannot
resume starts from scratch.

For a resumable plain command with one self-contained JSON save of at most
1 MiB, use `advanced: {resumable: true, checkpoint: local_first}`. With the
current Python `mycelium.Checkpoint`, call `save(value)` with the default name.
It saves atomically under the worker's local `MYCE_CHECKPOINT_DIR` and returns
after the queue accepts the generation. A compatible worker can resume that
generation while the NAS mirror is pending. Check `checkpoint_mirrors` for
verified delivery if NAS durability is required. Keep the job and key through
storage holds. A prolonged outage can consume queue storage and backpressure
later saves. See the [local-first checkpoint contract](https://github.com/1kuna/mycelium/blob/main/docs/files.md#local-first-checkpoints-1600).

Save periodically, reopen the last verified generation at startup and handle
TERM within the stop grace. Python `StopSignal` implements the signal pattern.
Keep saving children alive until they finish and keep checkpoint files outside
the output tree. Binary, named and multi-file checkpoints still use the
configured [checkpoint policy](https://github.com/1kuna/mycelium/blob/main/docs/files.md#resumable-jobs),
whose writes can depend on NAS availability. Status comes from the running
worker. The atomic-save rules, retention and cross-target resume are in
[submit: inputs, checkpoints and pieces](submit.md#inputs-checkpoints-and-pieces).

During a worker NAS outage, compatible production, deadline, experiment and
test jobs can still run. Queue-backed inputs and explicit `local_first`
checkpoints can use the queue file store. A `storage_root` hold names the
unavailable role. During the outage, work that needs an unverified model
source also waits with `storage_root` for the model role. Ephemeral staging
uses the declared NAS source even when an ordinary shared-input cache holds a
copy.

## Fixed warm pieces

Use `advanced: {warm_pieces: fixed}` with plain-command `pieces:`, or with
an extension job's `fan_out.pieces` and a one-item `workload`, when one
main process can load a model once and handle the items serially. Extension
stages keep their variants, sidecars and qualification; put each item's
stored inputs under `.myce-pieces/KEY/` and omit `max_concurrency`. A
downstream stage gives each piece its own `after` (`{key, after: {job,
piece, outputs: {LOCAL: OUTPUT}}}`, producers already submitted in the
same project). `next()` then returns items as their inputs are accepted,
each item receives only its mapped files, and an upstream failure fails
only that item. With nothing ready, `next()` blocks for at most one
measured model load, then the attempt requeues without penalty. Submit one
parent per stage per group. Submit normally and keep the parent ID. Main
opens the worker helper, loads the model, calls `next()` for the key, args
and paths, writes the declared outputs for that item, and waits for
`success()` or reports `failure()`. The worker supplies the attempt's helper
descriptor to main. Main can delegate it to a descendant for serial use.
Sidecars receive no descriptor, and job processes never receive the fleet
token.

Inspect the parent's `fan_out.results` for accepted keys. Fetch them as
`KEY/OUTPUT_NAME` with `myce result PARENT --out DIR`, including partial
results. When `next()` returns `None`, main exits. This also happens at a
planned stop, when the next attempt resumes at the first unsettled key.
`success()` or `failure()` returns `False` when a stop or an unreachable
queue left that item unsettled; it runs again later. `success()` also
returns `False` when the queue rejected the outputs and recorded the item
as failed; `next()` continues. `checkpoint()` returns `False` when a save
was not published; keep working. Use repeatable item work and, for resumable
submissions, publish complete file-store generations from the active item's
checkpoint directory. A reported item failure settles the key and the loop
continues. Plan the full attempt reservation for CPU or one device. See the
[warm pieces contract and Python loop](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md#fixed-warm-pieces).

## Accelerator card sharing

Measured single-card attempts may share an accelerator card. On discrete
XPU, the queue learns a card charge from complete device peaks on clean runs
of the same work family. An entry's family is its project, name, command,
environment and shared inputs. Per-item arguments and inputs are left out
unless the entry sets `memory_class: per_item`. Separately named jobs never merge,
even with the same command, because they can read different data. Submit a
batch of comparable runs as items of one entry, each with its own
`submission_key` (`--key`), so the first clean run lets the rest share
cards.
One-shot extension jobs can share after a clean run of the same immutable
staged inputs. For a variant with a matching `audio-seconds` work reference,
declare decoded seconds in `workload.units` so new inputs can share inside
the measured duration range. Other new inputs and mutable input paths
reserve the whole card. A card wait can name the attempt that holds
exclusive custody while measuring its card memory. Same-tier attempts can
share when their charges fit the card and the host has room. Card admission
checks live device free memory and reservations for current and unreleased
attempts. If your workload requires a card to itself, set
`advanced: {exclusive_device: true}`. Queues that predate this field reject
it with `request_invalid`.

A unified-memory GPU can run one attempt per work family when measured
overlap lowers that family's throughput. Other families can use remaining
room under the ordinary memory and tier rules. Keep queued peers on their
existing job IDs. They can start when the device releases or another
compatible device is available.

## Extension checks

For an explicit exact-digest runtime check, run
`myce extension check --gpu PLATFORM --device DEVICE --digest SHA256 NAME@VERSION`
on the target worker as its installation owner. Omit `--device` for CPU.
From another host, submit the useful job with `extension: NAME@VERSION`,
`extension_digest: SHA256` and the required placement. The queue qualifies
the selected target before starting the job.

Put generated files in `MYCE_EXTENSION_CACHE`. Supporting workers ignore
runtime-added `*.pyc` and `__pycache__/` files in the installed library when
checking qualification. Bundled files still determine the registered digest.

If maintenance or a validation reservation interrupts an automatic check
before the queue authorizes its main command, Mycelium retries the check after
confirmed release and restored eligibility. Keep the waiting job and its
submission key. Independent sidecar failures and failures after main
authorization require investigation. An explicitly cancelled check requires a
new explicit check. If `myce host status HOST` reports some unreadable local
extension registrations, qualification can still proceed for other digests.
Use the job's own status for its exact digest and hold. Use
[native checks](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md#probe-a-software-capability-instead-of-pinning-a-host)
for capabilities that executable names alone cannot establish.

## Ephemeral worker data

[Ephemeral worker data](https://github.com/1kuna/mycelium/blob/main/docs/files.md#ephemeral-worker-data)
supports offline, non-resumable commands and extensions with declared outputs.
Set `advanced: {worker_data: ephemeral}` and supply payload through managed
inputs. Extension sidecars and dependency inputs use the same private attempt
tree. A permitted worker must advertise `worker_data_ephemeral_v2`. macOS
workers withhold it because the native boundary cannot prove custody of
orphaned descendants. `job_worker_data_unsupported` reports missing host
qualification or an unsupported job setting. Before claiming local removal,
verify the exact attempt's `worker_data_cleanup.state: complete` and confirmed
release in `myce status JOB_ID --history --json`.

## Catalog model serving

[Catalog model serving](https://github.com/1kuna/mycelium/blob/main/docs/services.md#calling-openai-models)
loads on demand for `/v1` calls and unloads idle engines. `advanced.resident`
returns `job_resident_retired`. Call `/v1` or declare a native sidecar.
Stage verified catalog weights under the configured model root with the
upstream client. The queue copies weights when a model loads. Set
`idle_timeout` to control retention. Declared `model_snapshots` for your own
jobs are in [submit: models](submit.md#models).
