# Mycelium Python client

Python 3.10+, no runtime dependencies for dict submission, queue access, or
checkpoint helpers. Install locally:

```sh
python -m pip install ./clients/python
python -m pip install './clients/python[yaml,openai]'
```

For a repository URL, substitute its owner and immutable commit/ref:

```sh
python -m pip install 'mycelium-client[yaml,openai] @ git+https://github.com/OWNER/mycelium.git@REF#subdirectory=clients/python'
```

```python
from pathlib import Path
from mycelium import Client

client = Client()  # MYCE_QUEUE (default localhost:7331), MYCE_TOKEN required
job = client.submit(Path("job.yaml"))  # yaml extra; str means YAML text
# Or client.submit({"name": ..., "project": ..., "priority": ..., ...})
for chunk in client.logs(job["id"], follow=True):
    print(chunk["text"], end="", flush=True)
result = client.wait(job["id"], timeout=600)
assert result["state"] == "succeeded", result.get("reason")
print(client.status())  # compact: counts, hyphas, jobs with reasons, paused groups
print(client.list())
print(client.get(job["id"]))
client.cancel(job["id"])
```

For several members of one shared queue, pass their comma-separated origins as
`MYCE_QUEUE` or as the first argument to `Client(...)`. `Client.from_installed()`
reads the same list from the installation's fleet environment file. See
[endpoint failover](../../docs/development.md#external-client-failover) for
credential, TLS and retry behavior.

For a project service, set `MYCE_QUEUE` and `MYCE_PROJECT_TOKEN_FILE` and use
`Client()`. It reads the private file at construction and uses the granted
project and capabilities for job status, accepted results and job control.
For a shared queue, use the current coordinator's URL. Observe job state with
`get(job_id)` under a caller timeout. Use fleet-owner authority for resolution,
submission, batch waits and logs. See
[scoped credentials](../../skills/mycelium/references/control.md#scoped-queue-credentials)
for issuance, permission selection, and revocation.

Hold queued work with `client.pause(job_id, reason="review inputs")`.
To checkpoint-stop your own running job and then hold it, call
`client.pause(job_id, project="example", reason="free capacity", yield_=True)`.
It checks the current attempt, uses planned-stop grace, and keeps the job ID and
saved generations without an infrastructure loss. A `stopping` reply records
intent; `client.get(job_id)["state"] == "paused"` proves release and the hold.
Then `client.resume(job_id)` restores placement with the current pause revision.
Non-resumable work additionally requires `confirm_restart=True`, acknowledging
lost progress. `until="2027-01-01T00:00:00Z"` sets an absolute auto-resume time.
Project attribution must match the job and any scoped credential.

`Client.get(id)` includes optional `memory_attempts`: each recorded ended
attempt's `attempt`/`machine`/`session`, `memory_envelope`, and observed
`memory_peak`. Peaks include measured `host_gb`, `cgroup_gb`, `device_gb`,
`swap_gb`, `events` (`high`, `max`, `oom`, `oom_kill`, `oom_group_kill`), and
`constrained` (omitted false). At most 32 rows remain (first plus latest 31);
`memory_attempts_dropped` counts evicted rows (omitted zero). Peakless prelaunch
attempts create no row and do not count as dropped.
Missing readings mean unknown; measured zeros
remain explicit. Constrained first-run observations persist even when rejected
by learning. See [memory facts](../../docs/status.md) for scope and
platform limits.

Submitted production stages, including ones waiting on `after:`, already keep a
host able to start them through maintenance. For production stages you can't
submit ahead, declare them: `client.open_production_lease(project, run_key, "4h",
[{"needs": {...}}])`, renew by reopening the same key, and
`client.close_production_lease(project, run_key)` when done. It expires on its own
([production leases](../../docs/operations.md#production-leases)).

For a fan-out abort, cancel the parent by ID or `cancel_submission(project, key)`.
Read `client.get(parent_id)["cancellation"]["release"]` until it is `confirmed`
or `not_applicable`; `wait()` returning a terminal state does not prove release.
`cancellation_scope["pieces"]` enumerates every declared key with materialization,
acceptance, optional `wave_id` (the piece job), registered `dependents`, exclusion and release.
`cancellation_scope["members"]` lists retained piece/consumer jobs and release.
Children need no separate cancel calls. Future valid consumers of a retained
cancelled parent cannot execute and appear on subsequent scope reads. Scope
requires the retained source; artifact expiry does not settle release. See the
[complete abort contract](../../docs/jobs.md#abort-and-wait-for-release).

Dicts and YAML accept the design's platform list / `any` shorthand and named
environment strings; the client normalizes them to API objects without mutating
inputs. YAML timestamps must include a timezone. Unknown fields and invalid
job specifications fail through the server's validation. `APIError` retains
HTTP status and body. Network errors propagate; submission is not retried
implicitly. A successful Job reply whose body arrives short of its
`Content-Length` or chunked framing raises `IncompleteReplyError` from `get`,
and `wait` retries it. A complete body that is empty, not UTF-8 JSON, or lacks
a nonempty `id` and `state` raises `APIError` with
`code == "job_reply_invalid"`, which is not retried. Error statuses, including
401/403, are never retried. `wait` returns all terminal states, including failed/cancelled, and
raises `TimeoutError` on timeout. Timing out does not cancel the job.

Logs yield records with `seq`, `attempt`, and `text`, fetched incrementally from
the real logs API. `follow=True` polls until terminal state, then drains remaining
logs. Save the last `seq` and pass `after=seq` to reconnect without duplicates.
Without follow, all currently available pages are drained. Close the generator
to stop following; an HTTP call can block for the configured request timeout.

For retryable submissions, store a stable `submission_key` in the job mapping or
YAML before the first POST. Keys are unique within a project. Repeating the same
spec/key returns the original job, including terminal jobs. A changed spec raises
`APIError` with `status == 409` and `code == "submission_key_conflict"`. Expired
keys raise status 410 with code `submission_key_expired` and cannot create jobs.
A cancelled key reservation returns its terminal cancelled job for any spec.
Keep the exact original submitted spec for retries; generated defaults in the
returned job are not part of that original request.

## Run an adapter entry

A project with `.mycelium/adapter.yaml` runs an entry the way `myce run --entry`
does, with the whole trip in one call:

```python
from mycelium import Client

client = Client.from_installed()
outcome = client.run_entry("train", out="accepted", key="train-2026-11-11", args=["--epochs", "3"])
print(outcome.files)  # {"model.bin": PosixPath(".../accepted/model.bin")}
```

Submission runs the installed `myce run --entry` (on PATH, or `myce=`), so the
source snapshot, generated or explicit key, environment lock upload and local
receipt are the CLI's own: the same entry and key from Python or the CLI is one
job, and rerunning after a lost reply resumes it. The CLI gets this client's
authority (`from_installed()`, or `MYCE_TOKEN` in the environment); the client
never passes a credential to it, and a client built with an explicit token is
refused. Options: `inputs={DEST: PATH}` per-submission files, `class_`, `root`
(project directory, default the current one) and `adapter` (another adapter file).

The client then waits, downloads every accepted output into `out`, checks each
file's size and SHA-256, and returns `EntryOutcome(job, receipt, exit_code,
files)`. `exit_code` matches the CLI: 0 on success, the command's own status when
it failed with one, otherwise 1. A failed or cancelled job raises
`EntryFailedError` (with `outcome` and `exit_code`) unless `check=False`.
`EntryPreparationError` keeps the CLI's exit code, reason and any receipt (64
invalid entry or input, 65 changed intent, 69 queue unavailable, 75 busy).
`timeout` raises `TimeoutError` and leaves the job running. Ctrl-C or SIGTERM during waiting or output download
detaches and raises `EntryInterrupted` (`exit_code=126`, `job_id`, `project`,
`key`, and `cancelled=False`). Killing a waiter never cancels its job. Repeat
`run_entry` with the same key to re-attach and fetch outputs. Cancel only
explicitly with `client.cancel(job_id)` or `client.cancel_submission(project, key)`. `wait=False` returns the receipt after submission.

`client.download_results(job, DIR)` fetches every accepted output of a succeeded
job (an ID or a Job reply) the same way and returns `{name: path}`.

Mappings submitted through `submit` and `submit_and_wait` are recorded with
`authoring_origin: python`; on a queue that predates that label they are resent
unlabelled and recorded as `api`.

## Installed queue authority

`Client.from_installed()` reads the installed worker/queue authority and retains
its certificate pin without exporting credentials. It requires **OpenSSL
(3 recommended)** to use the queue's Ed25519 joining certificate. On macOS,
Xcode Command Line Tools `/usr/bin/python3` uses LibreSSL and cannot complete
that handshake. Use Homebrew or python.org Python; check your interpreter with
`python3 -c 'import ssl; print(ssl.OPENSSL_VERSION)'`.
The client raises the exported `mycelium.UnsupportedTLSRuntimeError` on LibreSSL
before reading installed authority or connecting. The error explains that macOS
system LibreSSL is unsupported and gives interpreter guidance.
Explicit `Client(url=..., token=...)` is unchanged.

## Standard OpenAI SDK

```python
with client.openai(project="atlas", priority="production") as sdk:
    vector = sdk.embeddings.create(model="my-model", input="query")
    response = sdk.chat.completions.create(
        model="my-model", messages=[{"role": "user", "content": "Hello"}],
        stream=True,
    )
    for chunk in response:
        print(chunk)
```

This returns the standard SDK and sets `X-Myce-Project`, `X-Myce-Priority`, and
optional `X-Myce-Deadline` headers. Deadline priority requires an RFC3339 deadline.
The helper defaults to a 600-second SDK timeout and disables automatic retries
to avoid silently replaying calls. Both can be overridden with SDK kwargs.
Model serving must be configured on the queue/workers; the client installs no
engines. The dev server exposes `dev-model` through its fake engine.

## Resumable commands

Use `myce init --resumable -- COMMAND` or set
`advanced: {resumable: true, checkpoint: local_files}` on the job. For
binary and multi-file saves, open the restored generation with `load_files()`
and write the next generation inside a save block.

```python
from mycelium import Checkpoint

checkpoint = Checkpoint()
restored = checkpoint.load_files()
if restored is not None:
    restore_training_state(restored)

if checkpoint.due():
    with checkpoint.save_files(expected_bytes=estimated_checkpoint_bytes) as path:
        save_training_state(path)
```

Close the files before leaving the block. It syncs and publishes the
generation on worker disk. Mycelium transfers it to durable storage in the
background. The next save waits for that transfer to finish.

Use `save(value)` and `load(default)` for JSON state.

```python
from mycelium import Checkpoint, StopSignal

checkpoint = Checkpoint()  # requires MYCE_CHECKPOINT_DIR
step = checkpoint.load(0)
with StopSignal() as stop:
    while step < 100 and not stop.requested:
        # Do one bounded unit of work; make its outputs safe to retry.
        step += 1
        if checkpoint.due() and not stop.requested:
            checkpoint.save(step)
    if stop.requested:
        checkpoint.save(step)  # final save before exit
```

`StopSignal` sets `requested` on SIGTERM/SIGINT and restores previous handlers
on exit. Use it on the main thread and save outside the signal handler. See
the [checkpoint contract](../../docs/files.md#local-file-checkpoint-generations)
for durability, disk capacity and compatible targets.

`due()` combines the last measured save time and the host's measured
interruption rate. Check it after every bounded work unit. Save when it
returns true or when you're asked to stop. For PyTorch, use
`save(state_dict, format="torch", expected_bytes=N)` and
`load(format="torch")`. The helper loads tensors onto `MYCE_DEVICE` by
default. Pass `map_location="cpu"` if the framework should place tensors
from a mixed model and optimizer state. See the
[runnable PyTorch example and framework recipes](../../docs/examples/run-anywhere/README.md#checkpoint-recipes).

## Tests (no GPU)

```sh
# From the repository root, using an installed Python 3.10+ (here, Python 3.14).
PYTHONPATH=clients/python/src:clients/python/tests python3.14 -m unittest test_client.DevTests.test_production_start_deadline -v
PYTHONPATH=clients/python/src python3.14 -m unittest discover -s clients/python/tests -v
```

Tests build the local Go CLI into a temporary directory and launch `myce dev`
on an ephemeral loopback port with one fake GPU worker and real command runner.
They cover submission, wait/failure/timeout, authentication, paged log cursors,
cancellation, YAML, SDK embeddings/chat/streaming, atomic checkpoint failure,
signals, and production preemption/resumption. No client installation or optional
dependency download is needed for this run. Without the optional extras, only
`DevTests.test_yaml` (`install yaml extra`) and `DevTests.test_openai_sdk`
(`install openai extra`) may skip. With both extras installed, those tests run
against the local dev server too. No fleet access or paid service call is required.

Saves contain `{"myce_checkpoint": {"generation": N}, "value": ...}`; `load()`
returns the original value. Each save increments the highest generation retained
in the attempt directory, including after worker resume or helper restart. Use one
writer per attempt; file mtimes and machine clocks do not affect resume ordering.
Existing unwrapped JSON checkpoints still load. See `docs/files.md`
for worker selection and non-JSON atomic-manifest rules.

## Wrap an existing finite app stage

Give your agent the [extension creation guide](../../docs/adapter.md)
for a complete submit/wait/result example. `upload_file` stages hash-addressed
inputs; `submit_and_wait` requires a stable submission key and retries identical
intent after transient transport failures or 429/503 until the owner timeout; `download_result` resolves accepted output and verifies its
hash before replacing an explicit destination. File transfers have no
default whole-request deadline. They learn socket no-progress windows from observed
byte service time and gaps, and fail with `TransferStalledError` (code
`result_download_failed` for results) if progress then stops. Slow transfers can
continue indefinitely while progressing. Before two wire observations establish a service period, and while
waiting for queue verification before headers, there is no throughput estimate:
set `Client(transfer_timeout=SECONDS)` to bound each transfer operation explicitly.
API calls also have no default deadline. A call still waiting after one second
reads `GET /api/ping` and keeps waiting while the queue's lock makes progress;
it raises `QueueStalledError` (code `queue_stalled`, a `TimeoutError`) once the
queue holds its lock with callers waiting, or does not answer, for four of its
own p99 request periods (at least 4 s). The request may still complete; reads
and keyed submissions are safe to repeat. Older queues without progress
evidence leave the call to your bound. `Client(timeout=SECONDS)` preserves an
explicit socket/request budget. `wait(timeout=SECONDS)` bounds the complete wait
without cancelling the job, and the job's own deadline also bounds observation.
Waits negotiate batch revisions when available, fall back on old queues, back off
while unchanged and approach expected events using measured response costs.
GET/HEAD overloads honour seconds or HTTP-date `Retry-After` with positive jitter;
mutations are replayed only by the keyed-submission protocol. An explicit
`poll_interval` remains a caller-selected minimum spacing.
`cancel_submission(project, key)`
also works when the submit response was lost. HTTP conflicts propagate.

### Consume one accepted piece

Predeclare consumers with `submit`; the queue releases them without a caller-side
scheduler. A consumer uses the same project and an existing fan-out parent's full
ID. Output mapping keys are downstream input names:

```python
consumer = client.submit({
    "name": "consume-first", "project": "research",
    "extension": "summarizer@1", "submission_key": "operation-42.consume.first",
    "after": {"job": producer["id"], "piece": "first",
              "outputs": {"input.json": "metrics.json"}},
})
result = client.wait(consumer["id"])
```

`Client.run(..., inputs={}, after={...})` accepts the same edge and downloads
accepted results. `run` waits synchronously; use `submit` to register the full
finite list before waiting. Go `Spec.After` and `RunOptions.After` expose the same
contract. Read `dependency.state` (`blocked`/`ready`), `ready_at` and `execution`
for the exact producing attempt. Retries and keyed replay preserve that binding.
See the [fan-out guide](../../docs/jobs.md) for sibling failure, parent
abort and artifact expiry. Parent gather does not gather downstream results.

### Depend on a whole fan-out stage

Omit `piece` and use gathered keyed names. Submit each stage immediately after
receiving its upstream parent ID; wait only on the final stage:

```python
next_stage = client.submit({
    "name": "next-stage", "project": "research", "extension": "summarizer@1",
    "submission_key": "operation-42.next",
    "workload": {"input_shape": "fixed-v1", "units": 100},
    "after": {"job": producer["id"], "outputs": {
        "first/input": "first/metrics.json", "second/input": "second/metrics.json"}},
    "outputs": {"summary.json": "results"},
    "fan_out": {"max_concurrency": 8, "pieces": [
        {"key": "first", "args": ["--input", "first/input"]},
        {"key": "second", "args": ["--input", "second/input"]}]},
})
```

An ordinary consumer uses the same whole-parent `after` mapping. `Client.run`
and Go `RunOptions.After` accept it too; Go uses an empty `Piece`.
Read `dependency.executions[KEY]` for immutable accepted producing attempts.
Every producer piece must succeed; failure fails the consumer without an attempt,
and upstream cancellation stops downstream stages and their children. Explicit
keyed input paths are common inputs to every piece, with no automatic enumeration.

### Retained execution ledger

`client.get(job_id)["ledger"]` reports historical completeness and the latest
sequence. `client.ledger(job_id, after=0, high_water=None, limit=100)` reads a page.
Keep the first page's `high_water` and pass `after=page["next"]` until
`has_more` is false. `complete` describes coverage, independently of pagination;
older history may be incomplete. Entries enumerate attempts, sessions, native
custody generations and exact releases, without diagnostic row caps. See the
[ledger contract](../../docs/jobs.md#retained-per-job-ledger) for fields,
retention and explicit HTTP 410 expiration.

`client.status()` returns the compact view: `counts`, `alert_groups`, `hyphas`
(one row per worker), running/waiting `jobs` with full IDs and reasons, and
`paused` grouped by project and reason with their `ids`. On queues that predate
it, the same call returns the snapshot. `client.status(snapshot=True)` returns
the summary snapshot (full current job and machine objects) for callers that
need it. `client.status(sections="work,storage")` restores
selected retained diagnostics; supported sections are `jobs`, `machines`,
`storage`, `work`, `health`, `efficiency`, `usage`, and `diagnostics`.
`client.status(full=True)` restores every existing field and all history.
`jobs="recent"` adds a history page sized by negotiated capacity.
`client.status(jobs="active", project="example")` filters work;
`jobs="all"`, `limit=100`, and `before=reply["jobs_page"]["next_before"]`
page history. `since` accepts an inclusive submission timestamp in RFC3339.
`client.list(project="example")` collects all pages automatically. Older queues
ignore these parameters and keep returning their legacy full snapshot.

Wait for several jobs with `client.wait_many([job_a, job_b])` or
`client.wait([job_a, job_b])`. Both return full terminal Jobs in input order.
Use one call per agent rather than a thread per job. Supporting queues use one
revision-based `/api/wait` from the first observation, with no bootstrap GET;
older queues fall back to lightweight reads after one unsupported-endpoint probe.
The batch-v1 limit is 256 distinct IDs. Wait timeouts never cancel jobs.

New queue replies include scalar deadline and start metadata. Older batch queues
may omit it: the client tries one metadata read within a shared batch-v1 hold interval (at most 20 seconds
for all metadata reads in that reply). Successful reads retain the job deadline; slow/shed reads leave metadata
unavailable so batch observation continues. Use an owner timeout when that bound
matters. Queue execution
deadlines always apply. A full terminal Job is still fetched for results.

### Fixed warm pieces

An ordinary plain-command job can use the worker's
[`WarmPieces` helper](src/mycelium/warm_pieces.py) inside main. Run
[the scoring example](examples/warm_score.py) with the declarations in
[the jobs guide](../../docs/jobs.md#fixed-warm-pieces). The helper uses an
attempt-local descriptor and needs no queue client or fleet token.
