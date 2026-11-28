# Results

Detail for "Run a job" and "While it runs" in [the guide](../SKILL.md).

## Accepted output

`myce result JOB_ID --out DIR` retrieves accepted output and verifies manifest
sizes and hashes; apply the project's own output acceptance too. See
[exit codes](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md#run-wait-and-fetch-in-one-command)
for `myce run --out`. Failed jobs have
no accepted outputs. `myce result JOB_ID --attempt N --out DIR` requests
diagnostic artifacts, which may be unavailable. A recovered result is a separately
identified artifact and does not change the original execution verdict.

Write results and job ledgers to relative files in the worker's local job
directory, declare them as outputs and fetch the verified copies with `--out`.
Outputs are collected at attempt exit. Put progress needed to resume an
interrupted job in a checkpoint, not an output.

## Copy outputs to the NAS

When a NAS copy is required, first check `queue_capabilities` in
`myce status --json` for `async_nas_output_delivery_configured`. If the entry or
list is absent, omit `output_delivery` and fetch ordinary `output_refs` with
`--out`. When the entry is present, set `output_delivery: async_nas` in the job
spec, declare `outputs` and estimate their total size with `disk.output_bytes`.
The worker publishes to the queue file store and the queue delivers to the NAS
in the background. Fetch from the queue as soon as the job succeeds. Before
consuming the NAS copy, check `delivery.state: verified` for the accepted
attempt. Keep NAS writes out of payload code, including final copies, so a
brief NAS stall delays delivery instead of failing the command. See the
[async delivery contract](https://github.com/1kuna/mycelium/blob/main/docs/files.md#complete-from-queue-storage-deliver-to-nas-later-349).

## Output-contract failures

An exit-zero command can still fail its declared output contract. Status/GET
`execution_cause.finalization` gives the `step`, declared `output` or
`destination`, a fixed safe `error`, optional HTTP status and
`command_exit_code: 0` when observed. Finalization failures keep a metadata-only
`attempt_history[].diagnostics.summary`; `result --attempt N` writes it as
`summary.json` even without diagnostic capture. Optional logs and reports still
need capture and storage.

Declare outputs as files, folders (`plots/`) or globs (`"logs/*.txt"`), in an
entry or a job spec; do not tar them. `after` stages, `output_destination`,
`storage_protocol` and extension jobs still name individual files. Results list individual files and `--out DIR` recreates subfolders. An
empty folder, an unmatched glob, or a symlink or special file inside one fails
the output contract. A folder or glob the file store cannot admit fails once with
finalization `limit_exceeded` before any upload: narrow it or release finished
results. A pending upload or reservation keeps local results and retries; a
publication-pending job is not accepted success. Keep its identity and resolve
the reported storage or permission problem. Details:
[folder and glob outputs](https://github.com/1kuna/mycelium/blob/main/docs/files.md#folder-and-glob-outputs-1341).

Output publication has no fixed elapsed-time budget: a busy queue or a large
output can take longer while the attempt remains owned. Transfers detect socket
stalls and resume from the queue's accepted offset; cancelling the attempt owner
ends publication and retains local bytes. Keep the job and key while it finishes.

Go clients and workers negotiate HTTP 102 progress during the final PATCH's
full-blob verification. Reports follow actual verification reads; a stalled
read still trips socket-idle detection. Retries use the accepted tus offset,
including an empty PATCH at the accepted end to finish failed publication.
An HTTP 500 is not evidence of a capacity refusal: the queue's `file_upload`
events identify method, digest, attempt, requested/accepted offsets, length,
publication operation and error class, without private paths or credentials.
Ask the queue owner for that evidence; preserve the receipt, key and local bytes.

Use [attempt publication timings](https://github.com/1kuna/mycelium/blob/main/docs/status.md#attempt-publication-timings)
to split release-to-accept latency into worker upload and queue processing.
Current Go and Python job-input clients stream the remaining bytes in one
resumable request and reconcile the queue's accepted offset after interruption.
Supporting clients can hear from the queue during final upload sync and
verification. Wait for the final verified acknowledgement before using the
file. For a retryable publication failure, keep the same bytes and receipt and
inspect the queue's `file_upload` data sync, verification and commit times. If
an idle job-input upload session expired, upload the original input again: the
queue can reclaim the session after its idle window even when it received the
entire body and publication did not finish.

Startup replay of released results does not withhold otherwise available host
capacity. The worker keeps the original session until pending publication and
any new work finish; it never reruns a saved completed command. Status machine
`result_publications[]` (also in default hypha summaries) and the worker log
report the job/attempt, `published_bytes`, `blocking` operation/request,
`waiting_seconds`, and fixed `last_error` class. Published bytes count unique
blobs confirmed by the queue since this worker process started, including
already-present blobs; they are not socket-write counters or accepted job
success. Queue API stalls use the queue's progress evidence and request p99;
failures retry with measured service cost or Retry-After. Acknowledged log chunks
reset retry pacing; a later failure does not charge the preceding successful
replay time as a new idle pause. `last_error` retains the last failure until a
later API request is fully acknowledged, then clears. On older workers it can remain historical during
successful forward progress; it never counts new failures. Filesystem publication
retains one outstanding operation, so a stalled share cannot create duplicate
writers; local admission and root-health checks still apply. Predecessor queues
can omit the new status field; the worker log still reports it.

## Keep files on failure

Do not exit 0 just to return logs. Declare `advanced: {keep_on_failure: [logs/, {path:
junit.xml, format: pytest-junit}]}` (files, folders or globs; `format` is optional
`pytest-junit` or `vitest-junit`). A failed attempt publishes them as `kept/NAME`
in its diagnostics, retrieved with `myce result JOB_ID --attempt N --out DIR`;
the job stays failed. See
[keep files from a failed attempt](https://github.com/1kuna/mycelium/blob/main/docs/files.md#keep-files-from-a-failed-attempt-1341).

## Hold files for a retry

Check `myce status --json` for the `retry_file_pins` queue capability. Before
ordinary result expiry, create a pin for the exact SHA-256 and byte count of
each stored file the retry needs. Use full source job IDs in the same project.
Pin accepted outputs, managed inputs and any frozen request staged as a
managed input file. Keep the request JSON and use the same project, key,
selection and absolute expiry if the reply is lost.

```json
{
  "project": "example",
  "key": "retry-batch-17",
  "expires_at": "2026-11-30T00:00:00Z",
  "sources": {
    "FULL_SOURCE_JOB_ID": [
      {"sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", "size_bytes": 123}
    ]
  }
}
```

Set `expires_at` to a future time within 72 hours. Run
`myce file pin create REQUEST.json` and put the returned `id` in the retry job
spec's `retry_pin` field. Bind the outputs through `after:` or stage the exact
refs in `files:` or stored `shared_inputs:`. For an expired producer, include
every output mapped by its `after:` edge in the pin. Submit with a stable
`submission_key` and keep it on replay.

A committed binding hands each used digest to the retry job's ordinary
custody. Unused files stay pinned for later stages until release or the
deadline. The job's own files follow ordinary retention, and the source's
result API can return `result_expired` after its original deadline. Pin bytes
count once per project and digest under the existing quota.

Use `myce file pin status --project PROJECT PIN_ID` for the receipt,
`myce file holdings --project PROJECT` to see per-file `retry_pin` holders,
and `myce file pin release --project PROJECT PIN_ID` to give up unused files.
Creation and release replay safely through the original deadline. After it,
the pin returns `retry_pin_unavailable`.

The equivalent API uses `POST /api/files/pins` with the request JSON and
`GET` or `DELETE /api/files/pins/PIN_ID?project=PROJECT` for status or release.
It uses the queue's installed bearer authority.
`myce status --sections storage --json` or `GET /api/status?sections=storage`
shows active pins in `file_store.retry_pins`.

## Large outputs and release

Start with `myce file holdings --project NAME` to identify each payload's
owners and exact custody blockers. The [file holdings reference](https://github.com/1kuna/mycelium/blob/main/docs/files.md#see-and-release-project-file-holdings)
covers retained versus stored bytes, abandoned claims and shared digests.

For large outputs, publish to the project's own storage inside the job and
return a small path/size/SHA-256 receipt. Verify downstream copies and finish
every use before releasing only your own terminal results:

```sh
myce file release plan --project P JOB_ID... > release-plan.json
# Review files, protections and all downstream custody before this irreversible apply.
myce file release apply --accept-expiry release-plan.json
```

`file_release_stale` calls for a new reviewed plan; protected, live or unresolved
custody cannot be forced. Collection is asynchronous and released references
return `result_expired`. Project attribution is not an authorization check. Inspect
the plan's `custody_blockers` with its `physical_custody` code: each entry names
the blocking `job_id`, its `state`, and a `path` of `relationship`/`job_id` steps
from the selected job to that blocker. Relationships are `after` or `fan_out`;
an empty path means the selected job's own custody. A chain can still block
when the selected job's own copies have `release_confirmed`; its aggregate
`release` remains `pending`. `other_project: true`
anonymizes another project's blocker or path step, omitting its ID and state.
Keep plan/apply receipts and verified copies. By default a finished job's files are
kept for 3 days (`72h`), then return `result_expired`: download what you need
within that window. An operator can set the queue's `--file-retention`, and `0`
keeps files until explicit release. A project policy `file_retention` (for example `72h`) expires its own finished jobs'
files sooner, and a `file_store_capacity` refusal names the limiting bound, bytes
held by finished jobs and the release or retention step to take. See
[result retention and release](https://github.com/1kuna/mycelium/blob/main/docs/files.md),
[per-project retention](https://github.com/1kuna/mycelium/blob/main/docs/reference/file-store.md#per-project-file-retention-1214)
and [operations](https://github.com/1kuna/mycelium/blob/main/docs/operations.md).

## Worker scratch

Accepted exact-attempt scratch is reclaimed automatically, and so is a released
attempt the job has moved past (interrupted, yielded, preempted or requeued):
recover partial files from the job's current attempt. Terminal failed or
cancelled scratch follows the queue's file-retention policy (`72h` by default) or an
explicit owner file release; there is no fixed 24-hour promise (MY-34). Unknown
data and pending upload, replay or custody stay protected. Recover needed partial
files before the configured deadline or release, then use the file-release
plan/apply flow above. See
[worker scratch retention](https://github.com/1kuna/mycelium/blob/main/docs/reference/worker-caches.md#worker-scratch-retention).
