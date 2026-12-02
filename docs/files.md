# Files, results and checkpoints

The queue machine keeps a file store of immutable, SHA-256-addressed files
beside its database. Job inputs, accepted outputs and, without a NAS,
checkpoints travel through it. Each worker has its own cache and private
attempt folders; no shared mount is required. The store is **not a backup**.

## Inputs

- `inputs: {DEST: local/path}` (or `--input DEST=PATH`) uploads files from the
  project root. They are frozen with the job and copied into its private
  folder. Only mapped files are uploaded, never a whole folder.
- From the API or Python, upload first and declare `files`:

  ```yaml
  files:
    train.py: {sha256: FILE_SHA256, size_bytes: 1234}
  ```

  `myce file put FILE` prints that identity; `myce file get --size-bytes N
  SHA256 DEST` downloads one. `myce submit --files-from DIR job.yaml` uploads
  a spec's mapped inputs for you.
- **Shared inputs:** for large reusable data, keep an immutable copy on the
  NAS and declare it, so it isn't uploaded:

  ```yaml
  shared_inputs:
    corpus: {nas: datasets/corpus-v3.tar.gz, sha256: SHA256, size_bytes: 123456789,
             archive: tar.gz, unpacked_bytes: 456789012}
  ```

  The path is relative to the worker's checkpoint root. Each worker verifies
  the bytes, stages them on local disk and gives the command
  `$MYCE_INPUT_CORPUS`. A large tree can use `manifest_file`. A missing source
  fails before launch with `input_staging: not_found`.
- **Model snapshots:** `model_snapshots` names a hub `repo` and full
  40-character `revision`. The assigned worker downloads, verifies and caches
  it, shared between jobs on that host; hosts that hold it are preferred.
  Gated repositories need the worker-local secret `hf_token`. Errors:
  `model_snapshot_revision`, `model_snapshot_access`, `model_snapshot_mismatch`.

Uploads resume after an interruption and finish only when the queue has
verified size and SHA-256. If a submission's upload stops, the receipt records
`input_import_failed`; rerun the same command with the same key.

## Outputs

Declare outputs as files, folders (`plots/`) or globs (`"logs/*.txt"`). The
worker collects them when the command exits, uploads them, and the queue
verifies them before the job succeeds. `myce result JOB_ID --out DIR`
downloads and verifies them, recreating subfolders. An empty folder, an
unmatched glob or a symlink inside a folder fails the output contract, as does
a folder too large for the store (`limit_exceeded`).

### Folder and glob outputs

`after` stages, `output_destination` and entries with variants still name individual
files. Results always list individual files.

### Keep files from a failed attempt

```yaml
advanced:
  keep_on_failure: [logs/, {path: junit.xml, format: pytest-junit}]
```

A failed attempt publishes these as `kept/NAME` in its diagnostics; fetch them
with `myce result JOB_ID --attempt N --out DIR`. The job stays failed.
`format` is optional: `pytest-junit` or `vitest-junit`.

### Recover outputs a failed attempt left behind

`myce result recover JOB_ID --files-from DIR --key KEY --by WHO --source TEXT
--reason TEXT` attaches retained files as a separate recovered result without
rerunning anything. The job's failure stays recorded, and recovered results
never satisfy `after:` or `wait`.

## Complete from queue storage, deliver to NAS later

For outputs that must land on the NAS, the queue operator sets
`--output-delivery-root PATH` (on `myce queue` or `myce dev`; an installed
queue keeps the one it saved). Check `queue_capabilities` in `myce status --json` for
`async_nas_output_delivery_configured`, then:

```yaml
output_delivery: async_nas
outputs: {answer.json: results}
disk: {output_bytes: 10485760}
```

The job succeeds once the queue has the outputs; the NAS copy follows in the
background, so a NAS stall delays delivery instead of failing the job. Use the
NAS copy only after `delivery.state: verified`. Don't write to the NAS from job
code.

## See and release project file holdings

Finished jobs' files are kept for 72 hours by default (queue
`--file-retention`; `0` keeps them until released; a project's
`file_retention` policy can shorten it), then return `result_expired`.

```sh
myce file holdings --project PROJECT
myce file release plan --project PROJECT JOB_ID... > plan.json   # read-only
myce file release apply --accept-expiry plan.json                  # irreversible
myce file release claim --project PROJECT --accept-expiry CLAIM_ID # abandoned upload
```

Holdings list each file once with its holders. The plan reports anything that
blocks release (`custody_blockers`): live jobs, pending delivery, or downstream
stages still using the file. `--include-checkpoints` adds finished jobs' saved
checkpoints. A stale plan returns `file_release_stale`; make a new one. A
`file_store_capacity` refusal names the limit and the bytes held by finished
jobs.

Each machine runs one disk sweep. It collects worker scratch for a released,
superseded or succeeded attempt promptly once it has no local custody or
recovery obligations. A failed job's final attempt keeps its scratch for the
file-retention window, unless the disk drops below its floor (about 40 GiB
free) and removing caches can't restore it: then the sweep reclaims the
oldest failures, by when they failed, asking the queue again just before
each removal, and stops once the floor holds. Space for a waiting job or the
queue's own store comes from caches only. Live and resumable attempts, local checkpoint jobs' scratch,
`--file-retention 0` holds and unreleased files are never candidates. An old folder
with no verifiable attempt identity stays protected. The queue's copies keep
their full retention.

## Ephemeral worker data

`advanced: {worker_data: ephemeral}` removes an attempt's private payload, logs
and scratch on the worker right after its results are accepted, before the
machine is released. It supports offline, non-resumable commands and
entries with variants (with sidecars, environments, `after` and pieces) on Linux workers
advertising `worker_data_ephemeral_v2`; unsupported combinations return
`job_worker_data_unsupported`. Confirm `worker_data_cleanup.state: complete` in
`myce status JOB_ID --history --json`. Removal is an unlink, not secure
erasure; queue and NAS copies follow their normal retention.

## Resumable jobs

Every attempt gets a writable `MYCE_CHECKPOINT_DIR`. Only a job declaring
`resumable: true` restores and publishes it as portable progress; otherwise
it is scratch.

A resumable command must:

1. Restore the newest save at startup.
2. Save complete generations atomically: write to a temporary name (anything
   ending in `.tmp` never counts), fsync, rename, then publish a small marker
   last.
3. On SIGTERM, save at the next safe point and exit.

### Local file checkpoint generations

The supported path is `advanced: {resumable: true, checkpoint: local_files}`
(`myce init --resumable` writes it) with the Python helper:

```python
from mycelium import Checkpoint

checkpoint = Checkpoint()
restored = checkpoint.load_files()
if restored is not None:
    restore_training_state(restored)

if checkpoint.due():
    with checkpoint.save_files(expected_bytes=estimated_checkpoint_bytes) as folder:
        save_training_state(folder)
```

Saves land on local disk. The worker normally uploads each generation to the
queue store and mirrors it to the NAS when configured. If the generation
exceeds the file store's available capacity, a worker with the shared
checkpoint mount can publish it there directly. The worker acknowledges a
save only after the queue verifies its durable copy. A later attempt can
restore from the verified NAS copy, including when the generation bypassed
the queue store. `due()` uses the measured save time and the host's
measured interruption rate (`MYCE_CHECKPOINT_INTERRUPTION_SECONDS`) to pick
the interval. A planned stop uploads the final save after the command exits;
a sudden loss resumes from the newest accepted save. `save(value)` and
`load()` handle JSON; `format="torch"` handles PyTorch state that resumes on
another platform.

### Custom writers (`local_first`)

`advanced: {resumable: true, checkpoint: local_first}` takes one JSON payload
of at most 1 MiB per generation. A writer other than the Python helper must:

1. Write `generation-N.json` containing
   `{"myce_checkpoint":{"generation":N},"value":...}` atomically (temp file,
   fsync, rename, sync the folder). N rises strictly.
2. Write `generation.json` last, the same way:
   `{"protocol":"checkpoint-local-first-v1","myce_checkpoint":{"generation":N,"files":{"generation-N.json":{"sha256":"...","size_bytes":123}}}}`.
3. Leave both unchanged until the worker writes `.myce-accepted.json` for that
   generation; only then publish the next one.

During a rolling upgrade, a running legacy command keeps its checkpoint
writer. On its next resume on an upgraded worker, Mycelium verifies the
legacy save and launches the command with the checkpoint directory layout it
expects. A conversion that fits in the queue store publishes before launch.
If it exceeds the store's available capacity, the command starts from verified
local staging and the conversion publishes to the NAS after startup. The
previous NAS save remains the resume point until publication is accepted.

### Where a resume runs

A resume stays on the target (OS, architecture, platform) that wrote the
newest save while such a host remains in the fleet; status shows hold
`checkpoint_target`. Declare tested `resume_compatibility` to allow moving
between targets; PyTorch-format helper saves may move anyway. If no usable
save at or above the last accepted generation is found, the job pauses with
`checkpoint_floor_missing`: restore a complete save in its checkpoint folder
and `myce resume JOB_ID`, or start over with a new key.

`preemptible: true` lets a non-resumable experiment restart from scratch to
free a scarce host.

### Checkpoint ownership

Use checkpoint paths for job progress. The file store keeps finished checkpoint
files for 72 hours by default. When a failed job qualifies for same-ID resume
after an infrastructure failure during preparation, the queue protects its
checkpoint and job record until resume or cancellation. Workers leave shared
checkpoint mirror folders in place. Keep project data in its own storage. For project data under the
shared checkpoint root, have the storage owner provision `projects/PROJECT/`
with a retention period.

## Transfer behavior

File transfers resume from the queue's accepted offset after a dropped
connection and detect stalled sockets; there is no fixed time limit, so large
files on a busy queue just take longer. Keep source files unchanged during an
upload. An idle upload session can expire; upload the original again.
Integrity, authority and storage-policy refusals are final and name their
owner.
