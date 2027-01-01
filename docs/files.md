# Files, results and checkpoints

The queue machine keeps a file store of immutable, SHA-256-addressed files
beside its database. Job inputs, accepted outputs and, without a NAS,
checkpoints travel through it. Each worker has its own cache and private
attempt folders; no shared mount is required. The store is **not a backup**.

## Inputs

- `inputs: {DEST: local/path}` maps individual files. A portable command
  submitted with `myce run -- COMMAND` can also use `--input DEST=FOLDER`
  to send the folder's files under DEST. Adapter entries accept individual
  file inputs. Uploaded inputs are frozen with the job and copied into its
  private folder.
- From the API or Python, upload first and declare `files`:

  ```yaml
  files:
    train.py: {sha256: FILE_SHA256, size_bytes: 1234}
  ```

  `myce file put FILE` prints that identity; `myce file get --size-bytes N
  SHA256 DEST` downloads and verifies it before publishing the destination.
  If the queue cannot reach a cold copy, putting the original file again
  can restore a hot copy. For local `inputs`,
  run `myce spec check --resolve --files-from DIR job.yaml` before
  `myce submit --files-from DIR job.yaml`. Both commands resolve the mapped
  paths inside DIR. Omit `--files-from` for uploaded `files` references.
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
  A short interruption is retried within staging. The worker resumes at its
  locally saved offset when the hub supports ranges. A worker with a cold
  cache checks the pinned revision anonymously and can fetch the selected
  public files from another worker. If the hub delivers bytes faster in a
  small comparison or the peer disconnects, the worker continues from its
  saved offset at the hub.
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

### Files written by project commands

From a project folder, `myce run -- COMMAND` also returns edits and new files,
including after failure. Without `--output`, it returns the usual files and
reports their total size before packing if they exceed 100 MiB.
Sizes are measured once when the command ends. Files still growing during
packing can take the result over that amount.

With `--output`, declared results, paths inferred from the command and
edits to submitted files still come back, even above 100 MiB. For example,
`myce run --output log.txt -- python train.py --out model.pt` returns both
the log and the model. A file deleted and recreated at a submitted path
counts as an edit.
If other new files exceed 100 MiB combined, the largest stay behind until the
rest fit. For example, `myce run --output summary.txt -- sh analyze.sh`
can return a small log alongside the summary and leave out a large temporary
file. Name every large result you need before starting an expensive run.

The job log and `myce result JOB_ID --out DIR` list the five largest omissions
with sizes and rerun instructions. For a failed job, add `--attempt N`.
`myce wait JOB_ID` lists omissions only when this computer has the submission
receipt. The rest of the omissions are grouped by
top-level folder with a count, size and `--output DIR/`. After five folders,
remaining files and files at the project root share a total. Omitted files aren't
stored in the queue. A successful attempt can disappear immediately.
For a failed command, the worker may still have
`attempts/JOB_ID-N/work/` under its state directory. See
[retention](#how-long-files-stay). An omission never fails a job or excuses
a missing declared output.

If replacing a local file would break hard links, Mycelium keeps the
returned copy separately and prints its path. For large outputs written to
your own storage, return a small receipt with the path, size and SHA-256.

### Folder and glob outputs

The worker tracks inputs in the launch record. If your program needs a list
in the [work folder](jobs.md#what-a-job-sees), supply an ordinary input such
as `inputs.json`. Top-level names starting `.myce-` are reserved.
Folder and glob outputs skip staged inputs and reserved names. A
folder holding only staged inputs therefore fails as `empty_folder`. To
return an input, name it as a single-file output.

`after` stages, `output_destination` and extension jobs still name individual
files. Results always list individual files.

### Keep files from a failed attempt

```yaml
advanced:
  keep_on_failure: [run.log, {path: junit.xml, format: pytest-junit}]
```

Each path is one regular file in the work folder. Missing files are optional.
If a declared path cannot be read, reaches a symlink or folder, or cannot
be uploaded, the failure names that path and explains why. Fetch published
reports under `DIR/kept/` with `myce result JOB_ID --attempt N --out DIR`. The job stays failed
with its original exit code. `format` is optional and recorded with the file.

### Moving extensions and stages off NAS paths

Two older paths remain until their consumers switch: an API spec's
`inputs` mapping names to NAS paths without a digest, and extension jobs or
`after:` stages whose results Mycelium writes to NAS folders because they have
no uploaded input. Status shows finding `nas_path_files` on such a job. To
switch, upload each input once (`myce file put PATH` prints its `sha256` and
`size_bytes`) and declare it under `files`, or map it with
`inputs: {DEST: local/path}` in a CLI spec. A job with an uploaded input
returns its results through the queue: fetch them with `myce result`, and its
`after:` stages receive them by digest.

## Files come from the nearest machine that holds them

Every worker that keeps data serves the verified whole files in its input
cache to other machines, and reports what it holds to the queue each check-in
period: the digest of its file set, and the full list only when the queue
does not have that set yet. The queue keeps this location index in memory;
it never decides custody, and a restarted queue relearns it within one
period.

To download a file, a worker or `myce result` asks the queue who holds it,
asks every holder at once, and reads from the first that confirms the exact
size and digest, so the closest and least busy machine serves. The queue's
store is the last source. A source that drops mid-file is replaced by the
next one, resuming at the same byte offset. Bytes are verified by SHA-256
before the file appears; a holder whose bytes fail is not used again for
that file.

Only the bytes a machine lacks cross the network. The source lists the
file's content-defined chunks, one stretch at a time and just ahead of what
it sends. The worker copies the chunks its cached files already hold,
checking each one, and asks for everything a stretch lacks in one request, so
many small changes cost one round trip. A file whose first stretch resembles nothing cached comes whole, without further lists. The
worker cuts its own list from the bytes as they arrive, so a job never waits
for it, and keeps one chunk in 16 in memory to notice a file that resembles
a cached one. A new version of a source or dependency archive therefore
moves little more than what changed. Bodies cross as zstd in both
directions, which passes data that doesn't shrink through unchanged. Chunk
lists are derived data: cache and queue still hold only whole files, and the
whole file's SHA-256 decides. If it fails, the download starts again and
reads every byte.

Staging an individual cached file or retaining it for
the queue checks its full SHA-256 again, including after restart. Jobs
on one worker share a download on a miss. If a file is damaged, the
worker tries a verified local copy before downloading it again. A read
error or interrupted check leaves the file in place.

Peers authenticate as the queue's file routes do: the caller sends the fleet
token, and trusts only the certificate pin the queue handed it. Each worker
makes that certificate when it starts. A machine that reports to the queue over
loopback is the queue's own machine; each fetcher reaches it at the address
that fetcher used to reach the queue. Personal machines, interactive
machines and workers installed with `--storage-role no-retained-data` serve
no peers but still report what they move.

`myce file holdings` prints the index and, since the queue started, the
bytes each path moved (queue, peer, NAS, model hub), bytes served to peers,
the queue store's bytes in and out, and cache hits and misses.

## Two kept copies, with or without a NAS

With a mounted queue file store, the NAS keeps the second copy. The queue
can release a legacy worker copy when its local copy still exists and the
background copy process verified the NAS copy. If the mount changes after
verification, the next comparison can restore the NAS copy from the
queue's disk. A designated storage worker can also hold a copy, including
when a storage policy requires a copy to move during a NAS outage.

When the queue disk needs room, the cold tier rechecks the NAS copy
immediately before removing the queue's local copy. This can leave the
NAS as the only copy, including after a worker released its copy earlier.

Without a NAS, the queue's own store and another machine can keep two
independent copies. Set both `--storage-role storage` and `--storage-gb`
on a worker to offer space there, or lend a separate storage disk.
A fleet of one machine works at one copy.

Each worker's cache has two kinds of file. Cache files can be evicted. Kept
files never are: a kept file is a name in `kept/` beside the cache, usually
sharing its bytes with the cache entry. Only the queue adds or removes one,
in its answer to the worker's holdings report:

- **keep** makes a file kept. If the worker's cache already has it, nothing
  is copied. Otherwise the worker fetches it from the nearest holder,
  verifies it and syncs it before reporting it kept.
- **drop** removes the kept name. The bytes stay as an ordinary cache entry.

Among eligible keepers, the queue prefers the machine that would resume
the job, then a designated storage machine, then one that already has the
bytes, then the most room left in the reservation. A worker that offers to
keep files can cache a result before uploading it, so keeping it there
requires no transfer. A job can succeed with one verified copy in the
queue's store.

When a holder stops reporting, its copies stop counting and the queue asks
another machine to keep the file, fetched from the survivor. A holder that
comes back reports its kept files again, and the queue drops the extra copy.
A copy is added before one is removed. A worker can release a redundant
copy when two independent copies remain, or after retention removes the
file. A worker whose kept files leave no room for a job's write has them
moved to another machine when needed.

A copy counts only at the file's own size, which the queue's index or its
store gives. Reports are numbered within a worker's session, and one that
arrives after a later one is ignored, so an old list never brings back a
copy the worker has since dropped.

A machine can also lend a folder on another disk or a mounted share only
for kept files: `--storage-disk PATH --storage-disk-gb N`. A NAS joins this
way, through a machine that mounts it. The disk reports as a storage
machine of its own, named after its machine, and is preferred like any
storage machine. Because it is reached through that machine, a copy on the
disk and a copy on the machine's own disk count as one. Install writes an
ID into the folder's mark, and every machine that mounts the share reports
that ID, so one share lent by several machines is still one copy. A detached
share reports nothing, so its copies stop counting and are repaired
elsewhere until it returns.

A download whose bytes fail the digest names the machines it read from. The
queue stops counting and offering their copies of that file and asks each to
hash it again: a whole file counts again, a damaged one is removed and
replaced from a whole copy. Only a hash that ran to the end and differs
removes a file. A file that could not be read stays, does not count, and is
hashed again at the next report. A kept file of the wrong size is treated
the same way.

The queue's store keeps its copy while its disk has room, so clients read
it without a hop. When the disk is short of its headroom, the store hands
files to the machines that keep them under the same rule: a copy is added
elsewhere first, and the store unlinks its own only while two other machines
on different hosts keep the file, which it decides again just before each
unlink. The queue still answers for a file it
handed off. It relays the request to a holder with the caller's token, and
reports the file as stored to a submission that names it. With every holder
away the read is `file_store_unavailable`, not unknown.

One machine at a time fetches a file that only the queue's store holds, and
each machine fetches one file at a time, so repair adds one read stream to
the queue's disk at most.

`myce file holdings` shows the result under `copies`, for every file the
queue's index references: files and bytes at two copies
(`safe_files`), at one (`single_copy_files`), and with no copy that counts
(`no_copy_files`, the first twenty named in `no_copy_sample`), then copies
in progress and the reason any are waiting. A file has no copy that counts
when the queue's store does not hold it and no machine that is reporting
keeps it, for example a file only on the cold tier or one whose holders are
all away. The queue reads its index again every minute. Each machine's
entry shows what it keeps, its room and whether it is marked as storage.

## How long files stay

Finished jobs' files are kept for 72 hours, then return `result_expired`. An upload nothing references,
such as an input whose submission never happened, goes once the same window
has passed since it was uploaded. A live job keeps its inputs however long it
waits. A discarded save can free its files early once no live or retained job
needs those bytes. The queue store has no size of its own; it refuses a new upload with HTTP 507
`file_store_capacity` when the write and existing reservations cannot fit
above the disk floor. The floor depends on the size and operating system of
the queue's disk. The queue can ask its worker on that volume to reclaim
space. Try again once enough space is available. If active uploads have
reserved the space, wait for them to finish. If the file cannot fit above
the floor even on an empty volume, reduce its size.

Each machine runs one disk sweep. It collects worker scratch for a released,
superseded or succeeded attempt promptly once it has no local custody or
recovery obligations. A failed job's final attempt keeps its scratch for the
file-retention window, unless the disk needs the room: the floor, a waiting
job whose need doesn't fit above the floor placement uses, or a refused write
to the queue's own store on that volume. Each is one demand on the disk, met
by one pass: caches nobody needs, then the oldest failures by when they
failed (asking the queue again just before each removal), then caches queued
work needs, production's last. The pass stops once the demand fits. Live and resumable attempts, local checkpoint jobs' scratch
and unreleased files are never candidates. An old folder
with no verifiable attempt identity stays protected. The queue's copies keep
their full retention.

## Ephemeral worker data

Interactive workers, workers with a shared profile and workers installed with
`--storage-role no-retained-data` apply private storage to every grant.
They stage inputs and build environments inside the attempt, including public
packages. They skip prewarming and shared image reuse. Only an ordinary job's
environment outlives it on a shared machine, as described in
[environments on shared machines](#environments-on-shared-machines). After process exit,
the worker keeps pending results until the queue accepts or abandons them.
Cleanup resumes from the custody record after a restart.

A failed native check blocks the matching route for the worker process's
lifetime. The worker keeps only the digest, variant and host and device
fingerprints in memory. A successful explicit recheck clears the block.
A new worker process or a changed fingerprint gets a fresh check. Every
attempt still runs its own check before using the device.

On workers that retain data, the job can request the following policy.

`advanced: {worker_data: ephemeral}` deletes the worker's private attempt
tree and custody payload after the queue accepts the result. This includes
staged source, inputs, private models, outputs, checkpoints, scratch, logs and
attempt-private environments, including writable copy-on-write views of
verified public wheel images. The worker tries APFS clonefile on macOS or
reflinks on Linux. Linux workers can also mount an OverlayFS view with an
attempt-owned writable layer when reflinks are unavailable. When the worker
cannot create a view, ordinary environment preparation applies, including
read-only reuse on workers that support it. A worker can also prepare a
verified image for [exact registry pins](environments.md#reuse-prebuilt-python-wheels)
on the first attempt. Pins without hashes require a fresh registry check
on each attempt and cannot use a cache-only grant to activate an image.
Shared caches follow the worker's normal disk retention.

A model snapshot the hub offers to anyone is shared software too: it stays in
the worker's model cache, read-only, so the next job starts without
downloading it. A private or gated model stays in the attempt and is deleted
with it, unless an ordinary job had already cached it. Workers that keep no
data share none. The receipt lists `shared_model_snapshots` in `retained` and
each `model:REPO@REVISION` in `retained_artifacts`.

For authored wheel locks and isolated images, Linux can use a writable
launch copy when a view fails. The worker reserves disk headroom for each
in-flight copy. If a view fails to attach before setup, qualification or the
main command starts, the worker prepares the copy and retries the launch.
It removes the copy on release, including when it preserves
other attempt files. The cache sweep can finish removing copies that were
marked released before a worker restart. The receipt records the view
failure and lists any newly built image that remains cached. An image
already cached before the fallback does not appear as a retained launch artifact.

In `myce status JOB_ID --json`, `spec.worker_data` shows the setting and
`worker_data_deletions[ATTEMPT]` the receipt: check `verified: true` and the
`removed` scopes. An attempt that ended without a result (lost contact, moved,
refused) is deleted with a receipt too. Until a receipt arrives,
`worker_data_pending[ATTEMPT]` names the host that still holds or owes it. `environment_view` records the clone
method and preparation time. `retained` lists shared cache scopes and
`retained_artifacts` lists verified image and wheel identities when present.
The worker unlinks the files. Queue and NAS copies follow their normal retention.

### Environments on shared machines

An interactive worker, or one with a shared profile, keeps the environments it
builds from a project's `npm`, `pixi` or Python lock, so the next job with the
same lock starts at once. It still deletes inputs, outputs, models and job
folders. The rules for private work are those of any other machine, or stricter:

- A job with `worker_data: ephemeral` leaves nothing there. Its environment is
  built in the attempt and deleted with it, even one made only of public packages.
- Without that setting, an environment from a private project or with private
  packages is kept, as it is on other machines. Mark a job whose packages must
  not stay.
- A worker installed with `--storage-role no-retained-data` keeps none.
- Extensions, wheel images and isolated images are still built in the attempt.

Reuse takes the same checks as on other machines. An environment that is
unfinished, whose record is damaged, or that an older version built is built again.
The files inside are not read again, so damage to one of them goes unnoticed
there as on any other machine.

The kept environments, with the Python that `uv` installed for them, take at
most a fifth of what would be free without them. That is measured from a quarter
above the disk floor: from 62.5 GB on a Mac, whose floor is 50 GB. When there is less,
those that save the least build time for their size go first, and at that line none
is left. The worker checks this after each job and with its disk readings, and
removes them only while it is in contact with the queue. A local cache trim removes
them all. The deletion receipt lists `project_package_environment` in `retained`.

## Resumable jobs

Every attempt gets a writable `MYCE_CHECKPOINT_DIR`. Only a job declaring
`resumable: true` restores and publishes it as portable progress; otherwise
it is scratch.

A resumable command must:

1. Restore the newest save at startup.
2. Save complete generations atomically: write to a temporary name (anything
   ending in `.tmp` never counts), fsync, rename, then publish a small marker
   last.
3. On SIGTERM, save at the next safe point and exit. The worker allows the
   measured save time plus one control window, or 15 minutes before the first
   measured save, then kills the command; the last accepted save is kept and
   the job is requeued without a retry charge. XPU attempts are not killed.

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

Saves land on local disk. The worker uploads the newest generation it sees and
acknowledges it only after the queue has verified its files. Mycelium keeps only
the newest accepted save for a job. Put finished results in declared `outputs`.
If a save upload was still pending at exit and did not finish, job status,
the completion message and the job log say how much reached storage and which
save the worker could confirm was kept.

A queue with a NAS copies every file it stores to the NAS, unfinished jobs'
newest checkpoints first ([setup](operations.md#keep-a-second-copy-on-a-nas)).
A later attempt gets its checkpoint from the queue, which reads whichever copy
it has. If the queue's disk is lost, the hourly database backup and the NAS
restore the job and its checkpoint. The backup can be up to an hour old, so
the job may resume from an earlier save than its newest. `due()` uses the last
save's local duration and file sizes, along with the host's measured
interruption rate (`MYCE_CHECKPOINT_INTERRUPTION_SECONDS`), to pick the interval.
It prices size at a reference rate of 64 MiB/s. Save explicitly on a stop or at
completion regardless of `due()`. A save never waits for the previous one's
upload. The worker publishes the newest save, and the folder keeps only the
newest save, the newest accepted one and the one being uploaded, so a slow or
unreachable queue doesn't fill the disk. A planned stop releases host capacity
after the command exits and the queue confirms release. The attempt can still publish its
final save until a newer attempt takes over or the job ends. A sudden loss
resumes from the newest accepted save. `save(value)` and
`load()` handle JSON; `format="torch"` handles PyTorch state that resumes on
another platform.

### Writers without the Python helper

A command in another language writes the same layout itself:

1. Write the save's files under `generation-N/` in `MYCE_CHECKPOINT_DIR`
   (N rises strictly), fsync them and the folder.
2. Write `generation.json` last, atomically (temp name, fsync, rename):
   `{"protocol":"checkpoint-local-files-v1","myce_checkpoint":{"generation":N,"save_seconds":S,"files":{"generation-N/state.bin":{"sha256":"...","size_bytes":123}}}}`.
   Every listed path sits under `generation-N/`.
3. Keep each older `generation-*` folder until `.myce-accepted.json` names a
   newer generation.

### Older checkpoint formats

Submissions use only `checkpoint: local_files`. A resumable plain command
without it, or with `checkpoint: local_first`, is refused with
`checkpoint_policy_unsupported`. `local_files` doesn't cover pieces, `after:`
stages, extensions or `worker_data` jobs yet; those still declare
`resumable: true` with no checkpoint policy.

### Where a resume runs

A resume normally stays on the target (OS, architecture, platform) that
wrote the newest save. The Python helper's single-file PyTorch save can
move to any eligible target. For other formats, test restores on both ends
before declaring `advanced.resume_compatibility` in the job or saved entry.
For example, a command using installed tools and a portable JSON state could use

```yaml
advanced:
  resumable: true
  checkpoint: local_files
  resume_compatibility:
    checkpoint_format: orders-json
    result_contract: complete-batch
    targets:
      - target: {os: linux, arch: arm64, platform: cpu}
        environment: none
        result_check: restore-orders
      - target: {os: darwin, arch: arm64, platform: cpu}
        environment: none
        result_check: restore-orders
```

List each tested target once. Include both the writer and reader.
Use `none` for installed tools, the frozen recipe key for a project lock,
or `qualified` for an extension. A changed key requires a new restore test.
Use short lowercase identifiers for the format, result contract and checks.
These are the project's assertions. Mycelium still checks eligibility and
qualification on the destination. You can leave a job's initial placement
open. If an unlisted target writes the save, only that target can resume it.

If no usable save at or above the last accepted generation is found, the job pauses with
`checkpoint_floor_missing`: restore a complete save in its checkpoint folder
and `myce resume JOB_ID`, or start over with a new key.

`preemptible: true` lets a non-resumable experiment restart from scratch to
free a scarce host.

### Checkpoint ownership

Use checkpoint paths for job progress. The file store keeps finished checkpoint
files for 72 hours by default. When a failed job qualifies for same-ID resume
after an infrastructure failure during preparation, the queue protects its
checkpoint and job record until resume or cancellation. Keep project data in
its own storage. For project data under the
shared checkpoint root, have the storage owner provision `projects/PROJECT/`
with a retention period.

## Transfer behavior

File transfers resume from the queue's accepted offset after a dropped
connection and detect stalled sockets; there is no fixed time limit, so large
files on a busy queue just take longer. Keep source files unchanged during an
upload. An idle upload session can expire; upload the original again.
Integrity, authority and storage-policy refusals are final and name their
owner.

For a known shard, pass its SHA-256 as `expected_sha256` to the Python
client's `upload_file`. Each caller checks its own file and obtains its
own project claim. On a queue that supports joining, overlapping uploads
of the same digest wait for one sender. If it stops, the next sender
resumes from the saved offset. A caller that finds the blob already
published checks its length and digest without sending a body.
