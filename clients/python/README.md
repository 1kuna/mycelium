# Mycelium Python client

Python 3.10+, no required dependencies. Extras include `yaml`, `serving`, `qualification` and `vision`.

```sh
python -m pip install './clients/python[yaml]'
python -m pip install 'mycelium-client[yaml] @ git+https://github.com/OWNER/mycelium.git@REF#subdirectory=clients/python'
```

For an authenticated OpenAI-compatible endpoint, install
`'./clients/python[serving]'` and follow the [chat gateway guide](../../docs/services.md#chat-gateway).
After [configuring caller access](../../docs/services.md#configure-a-caller-once),
use `async with Workflow.from_installed(model) as scope` across your dispatches.

Run the serving tests from the repository root with Go, the serving and qualification extras and
`myce` from this revision on your PATH. Set `TEST_PYTHON` to the absolute
interpreter path in the test environment. On macOS run from an unactivated
shell. Activating a uv environment or using `uv run` can put uv's Python
first on the worker PATH, where the sandbox blocks loading libpython before
the launcher reaches readiness.

```sh
export PYTHONPATH=clients/python/src:clients/python/tests
MYCE_TEST_SERVING=1 MYCE_TEST_CLI=myce "$TEST_PYTHON" -m unittest test_serving.QualificationTests test_serving.StartupTests
myce dev --workers 2 -- env MYCE_TEST_SERVING=1 "$TEST_PYTHON" -m unittest test_serving.ServingTests
myce dev --workers 3 -- env MYCE_TEST_SERVING=1 MYCE_TEST_WORKERS=3 "$TEST_PYTHON" -m unittest \
  test_serving.ServingTests.test_waiting_chat_fills_each_card_that_opens
myce dev --workers 1 --fake-cards 3 -- env MYCE_TEST_SERVING=1 MYCE_TEST_CARDS=3 "$TEST_PYTHON" -m unittest \
  test_serving.ServingTests.test_added_engine_leaves_a_waiting_job_all_its_cards
```

## Measure a serving candidate

Run the operator on the measured worker with the `qualification` extra,
access to its private custody directory, and a queue client environment.
On a replicated queue it also reads the matching header in the adjacent
`launches` directory. Keep both directories private to the worker and
operator. The launcher binds its verified file list to that exact header.

```sh
python -m mycelium.qualification run manifest.json --plan plan.json --store records --scope team
```

Keep both JSON files private. Start with the [expanded manifest and
plan fixture](tests/test_serving.py) and the [workload definitions](../../docs/design-model-serving.md#build-order-and-acceptance).
Use one window per grid. The installed adapter uses `llama.cpp`,
`gguf-v1`, one accelerator, full offload and a frozen source tar with
`engine/binary`. Supply all effective flags. The launcher checks each
candidate against the selected executable, argv and staged files.
The runner binds the target and any draft to the awarded GPU using its
local engine name (`CUDA0`, `MTL0` or `SYCL0`). If the driver fails to
initialize, the engine must fail startup. Requalify older grids with a
fresh trial ID before serving. Their measurements remain readable.
Set `window` to the usable token budget for each simultaneous request.
For concurrent sessions set `cont-batching` to true, choose `kv-unified`
explicitly (true for a shared cache, false for fixed partitions) and set
`kv-unified-per-slot` to the physical capacity per session. Include any
extra space needed for speculative decoding within the native context.
Qualify each layout separately. The grid checks retrieval at the promised
window and measures the entire allocation. Only the tested window is
offered to clients.

To compare weight encodings under one ID, keep `target.reference` fixed.
List the alternatives in the manifest's `weight_sources`, each in the
same format as the reference. Set each candidate's `weights` to
`digest(source)` from `mycelium.qualification` and use `publisher-gguf`
as the alternative's `provenance`. Include a reference candidate in the
same trial. The planner can choose any approved passing encoding.

The first reference configuration (fewest slots, then manifest order)
must pass. If another candidate returns a wrong answer or tool arguments,
the operator reports its digest on stderr, waits for release and continues
the remaining candidates. The JSON result contains only complete passes.
Reopening that trial remembers the rejection. Use a fresh trial to retest.
An interrupted run, failed reference or missing release stops publication.

Use this option only for a public Hugging Face `owner/repo`. Before
uploading, the operator requests the fixed revision's public metadata
and checks a single declared base model, matching names and every
shard's published size and SHA-256. The first shard of each encoding must
contain matching GGUF v3 architecture metadata, tokenizer, template and
native window. The tokenizer digest covers a map of `tokenizer.*` keys
to SHA-256 of the encoded GGUF values including their types, excluding
`tokenizer.chat_template`. Hash the raw template string separately.
Each encoding runs the full suite on the same device. The sealed
alternative links to the passing reference record. Replaying a complete
trial requires no Hub access. Keep both records. Omit
`weight_sources` for a private or single-encoding model.

For image measurements, install the `vision` extra on the operator.
Put the SHA-256 of one compatible GGUF projector in `target.processors`
and its file in the artifact map. The adapter supplies `--mmproj`.
Pin any `image-min-tokens` and `image-max-tokens` in the candidate flags.
Alongside the six text workloads, add an OCR workload for each supported
format and option combination. For example, a 448 × 160 PNG case has
`"image_format": "png"` and `"image_pixels": 71680` in its token bucket.
Use at least two distinct images and exact transcripts, one per concurrent
sequence, with `finish` set to `stop`. Within each OCR workload, vary only
the image and expected answer. Keep the answer out of the prompt and omit
tools, constrained output and logit bias. Include every example used to choose
settings, even failed probes, in the private plan's `screening` list. Give
each example's `messages` and, for OCR, its `expected` text. Use an empty
list if no screening was done. Pin `digest(screening)` in `policy.screening`.
The runner checks for overlapping prompts, decoded images and OCR answers
before staging. Only the digest goes into the recorded policy. Text-only
plans can use the same split. The native chat input counter, prefill
and reported usage must match the declared prompt length.

The plan supplies the following inputs.

- `project`, `trial` (unique run name), `timeout` in seconds per bounded
  eval, `machine`, `custody` directory, `inventory` fingerprint, ordered
  `devices` fingerprints and operator-probed `hardware` execution class.
  The runner uses one matching enabled card for the whole grid. If several
  cards have the same fingerprint, set `device_id` to measure a specific
  one and use a distinct trial per card. A retry checks the original
  allocation before it reuses the measurements.
- `artifacts` maps each pinned SHA-256 to a local file, including the source
  tar, release archive and shards. `key` names the private engine key file.
- `suite` maps each workload to reference cases with `messages`, exact
  `expected` content and `finish`. Supply independent cases for every
  simultaneous sequence. Include `retrieval` cases at `start`, `middle`
  and `end` in a full-window bucket. For tool calls supply `tools`,
  `finish: tool_calls` and the expected name and parsed arguments.
  For structured output supply `response_format` and the parsed answer.
  Keep `prompt_tokens` and `output_tokens` exact for the six required
  workloads and every boundary probe. For additional reasoning cases
  with a natural stop or tool call, set `min_output_tokens` in the
  workload to allow a range through `output_tokens` inclusive. The runner
  requires reasoning, checks both token counters and records actual lengths.
  Exercise features used together in one workload. Include each option
  the client needs, such as `reasoning_effort`, `temperature`, `top_p`,
  `tool_choice`, penalties and `stop`. Use a separate workload
  for each combination. The gateway matches these measurements against
  incoming turns using prompt size, output budget and active requests.
- `policy` gives `replicas` (maximum simultaneous engines), `compute`
  (include a competing CPU hash workload), per-job `limits` and shared
  `budget`. Both memory maps give `combined_bytes` on unified hardware,
  or `host_bytes` and `device_bytes` on discrete hardware. Each engine
  reserves its limits during the trial. On unified hardware, the runner
  reserves the worker peak plus the pinned target, draft and projector file sizes.
  Clean mappings may coexist with GPU allocations missing from RSS.
  Raise this floor to cover both sampled residency and the sum of the
  lifetime peaks of the launcher, single-process engine and control
  command. Budget the competing CPU job's whole reservation
  (up to 1 GiB). Only engine jobs set the serving minimum. Pin the suite and
  policy in the manifest with `mycelium.qualification.digest`.

The runner submits preemptible eval jobs and publishes after every required
launch has passed and released. Rerun the same trial to reopen sealed
measurements. A failed or interrupted recheck withdraws earlier passes for
that candidate, execution class, machine and devices in every scope.
Use a fresh trial to qualify again. Read currently usable
coverage with `QualificationStore.eligible` and fresh execution classes.
`performance.measured` requires an exact workload, occupancy, start mode,
replica count and competing load. A CPU competitor qualifies only that
workload. Native serving and shared placement remain separate release gates.

Use a matching worker with the eval launch barrier. Unified trials require
the launcher to return the resident memory bound at exit. The operator records
queueing, staging and verification in `preparation_us`, then releases the
verified launchers together. `load_us` spans release through the last ready
signal. The launcher receipts must show overlapping loads. Any change to
worker custody from release through the last observation rejects the round.
Cold totals include preparation, load and service once each. Grids before
version 5 lack per-job residency evidence and remain historical measurements.

Use `mycelium.performance.replay(training_samples(recipes), holdout)`
to evaluate forecasts offline. Supply each turn as an arrival and result
pair with a distinct ID. The arrival gives the model digest, feature tuple
and prompt size as `bucket`, the same size (`short` or `long`) as `size`,
`shared`, `cold`, `burst`, `prompt_tokens`, `input_bytes`, output `budget`
and `routes`. Omit `budget` when the caller supplied no output limit.
Capture `input_bytes` with `performance.prompt_bytes(body)`
at arrival. Older samples use four bytes per prompt token. To replay a
gateway that has already learned reply lengths, include the public model
ID as `model` and pass its aggregate `output_lengths` snapshot from
before the holdout. Replay freezes that snapshot across all arrivals.
Key each route by recipe, occupancy, replica count and competing compute.
Its costs are `wait_us` and `setup_us` at arrival, including any remaining
load time. Replay uses the gateway's completion bounds and first-token
tie break, then scores the selected route's projected median. The result gives
`output_tokens` and `elapsed_us` by route through the final token.
A missing elapsed time counts as a timeout. The report gives sample counts,
forecast errors, and excess latency over the fastest measured route for
each prompt size and sharing group. Exact wins and replay with known output
length help explain the routing decisions.

## Run a portable command

Use the installed CLI and client from a Git project. It sends the files as
they are on disk. Pass arguments as a list. The default runs the command once.

```python
from mycelium import Client

client = Client.from_installed()
command = ["python3", "measure.py"]
fixture = dict(needs={"platform": "cpu", "cpu_cores": 2, "host_memory_gb": 4},
               inputs={"numbers.txt": "../sample.txt"},
               references={"result.txt": "../expected.txt"})
report = client.run_command(command, mode="resolve", **fixture)
print(report["discovery"], report["targets"])
# Use qualify only when running this fixture repeatedly is safe.
result = client.run_command(command, mode="qualify", out="../accepted", **fixture)
print(result.files["result.txt"])
```

`resolve` sends metadata and lock data for placement advice. It uploads
no source archive and starts no jobs. For placement alone, pass
`mode="resolve", summary=True` to group matching decisions in `targets`.
Each group lists `machines`, a target string like `linux/arm64/cuda`,
`eligible` and any `reason` or `resource_wait`. If no route is eligible,
read the report in `EntryPreparationError.receipt`.

The CLI detects the project's lock. If it cannot tell which one the command
needs, pass `lock="requirements.txt"`, or `lock="none"` for installed tools.
Use the same value for preview, qualification and retries.

Use the same scheduling options for preview and submission with either
`run_command` or `run_entry`. For spare capacity, pass `priority="low"`
and `preemptible=True` when restarting from scratch is safe. A job with
tested checkpoint recovery can use low priority without allowing a fresh
start. For an owner-set deadline, pass `class_="deadline"` and an RFC3339
string in `deadline`. The separate `timeout` limits only the caller's wait.

Check `report["discovery"]["inferred"].get("unstaged_reads", [])` in a
full preview for source lines that may read a missing file. The summary
includes the same hints in `notes`. Check for optional or generated data
before passing approved files in `inputs`. Discovery never opens those
files or adds inputs on its own.

`qualify` tests eligible unverified
routes against the same fixture before submitting one verified job.
`verified` requires existing matches and skips trials. Only the reference
size and digest travel. Use `outputs=["result.txt"]` for an output without
a reference. Paths for inputs and references are relative to the project
`root`. Keep downloads outside the source tree.

The CLI and Python share submission keys and recovery. `wait=False` returns
the final receipt after any trials. Otherwise `timeout` limits the wait for
that job. A refused preview or failed qualification raises
`EntryPreparationError` with the CLI diagnostic in `reason` and any
printed report in `receipt`. Final outcomes and interruption match
`run_entry` below.

## Run an adapter entry

```python
from mycelium import Client

client = Client.from_installed()
outcome = client.run_entry("train", out="accepted", key="train-2026-11-11", args=["--epochs", "3"])
print(outcome.files)  # {"model.bin": PosixPath(".../accepted/model.bin")}
```

To check eligibility first, use `client.run_entry("train", mode="resolve", args=["--epochs", "3"], summary=True)`.
Include the same inputs and scheduling options you plan to run. The CLI equivalent
is `myce run --entry train --resolve --summary -- --epochs 3`. Both return
placement advice without uploading files or submitting a job.

`run_entry` drives the installed `myce run --entry`, so the same entry and key
from Python or the CLI is one job, and rerunning after a lost reply resumes
it. It waits, downloads and verifies every output, and returns
`EntryOutcome(job, receipt, exit_code, files)` with the CLI's exit codes. A
failed job raises `EntryFailedError` (unless `check=False`);
`EntryPreparationError` carries the CLI's code (64, 65, 69, 75); `timeout`
raises `TimeoutError` and leaves the job running; Ctrl-C raises
`EntryInterrupted` (exit 126) without cancelling. Options: `inputs={DEST:
PATH}`, `class_`, `root`, `adapter`, `wait=False`.

## Submit, wait and read

Batch existing jobs with `client.wait_many(job_ids)`; it returns them in
the order given. Pass `stop_on_intervention=True` when the caller can
handle a submitter repair hold. Catch `WaitIntervention` to inspect
`jobs` and reattach with the original `job_ids` after fixing the hold.

```python
from pathlib import Path
from mycelium import Client

client = Client()  # MYCE_QUEUE (default localhost:7331) and MYCE_TOKEN
job = client.submit(Path("job.yaml"))          # or a dict; str means YAML text
for chunk in client.logs(job["id"], follow=True):
    print(chunk["text"], end="", flush=True)
result = client.wait(job["id"], timeout=600)   # timeout never cancels
assert result["state"] == "succeeded", result.get("reason")
client.download_results(job["id"], "accepted")  # verified {name: path}
```

When you pass a `Path`, the client reads each job or pipeline stage's
`environment.lock_file` and its companions relative to the YAML file.
Mappings and YAML strings must carry their own environment files.

- For [shared chat](../../docs/services.md#shared-inference-for-a-workflow),
  use `async with Workflow.open(base_url, api_key, model) as scope` and
  `async with scope.chat(messages) as reply` for each turn. The gateway
  uses the model's configured window. Add `context=262144` to require that window.
  The client renews the lease and waits for admission. On direct HTTP
  requests, retry a 503 after `Retry-After` only when the gateway returns
  `X-Mycelium-Admission: waiting`.
- For general interactive jobs, `client.submit(job, replicas=N)` requests
  all-or-nothing admission of identical copies of a preemptible job with a
  `submission_key`. A copy may wait for lower-priority work to release its
  device. If immediate admission fails with HTTP 409 `model_not_loaded`,
  catch `mycelium.ModelNotLoadedError` and inspect `error.reason`. A key
  conflict raises `APIError` with code `submission_key_conflict`. Use
  `client.submit(job, replicas=N, queue_replicas=True)` to let copies wait
  in priority order and start independently. Cancel the returned parent to
  withdraw the group.
- `client.status()` returns the compact view; `sections=`, `jobs="all"`,
  `project=` and `before=` page and filter it. `client.get(id)`,
  `client.list(project=...)` and `client.ledger(id)` read jobs.
- `client.wait_many([a, b])` waits for every named job and returns
  them in input order. Both wait methods retry queue stalls, transport
  timeouts and restarts until completion or the wait or job deadline.
  A timeout leaves the jobs running. Resume with the same IDs.
- Put a stable `submission_key` in the spec before the first request; the same
  spec and key return the same job, a changed spec raises `APIError` 409
  `submission_key_conflict`.
- `client.cancel(id, project=...)` verifies the owning project. Calling
  `client.cancel(id)` skips that check. Use
  `client.cancel_submission(project, key)` to cancel by submission key. For a pieces
  parent, read `get(id)["cancellation"]["release"]` until `confirmed` or
  `not_applicable`.
- `client.pause(id, reason=...)`, `client.pause(id, project=..., reason=...,
  yield_=True)` for a running job, `client.resume(id)`.
- `after:` edges work in `submit` dicts exactly as in YAML
  ([stages](../../docs/jobs.md#start-a-consumer-when-one-piece-is-accepted)).
- `upload_file`, `submit_and_wait` (keyed, retried) and `download_result`
  move files with size and SHA-256 checks.

Reads and keyed submissions report throttling or a restart on stderr and
retry until the queue recovers or the caller's deadline expires.
`Client(timeout=...)` bounds queue calls and `Client(transfer_timeout=...)`
bounds transfers. A queue that answers progress checks while holding its lock
can raise `QueueStalledError` (`queue_stalled`, a `TimeoutError`) outside waits.
Stalled transfers raise `TransferStalledError`. Permanent refusals such as
failed authorization raise `APIError` immediately with the HTTP status and
body. Unkeyed writes are never replayed.

## Installed queue authority

`Client.from_installed()` uses the installation's credential and certificate
pin without exporting them. It needs OpenSSL: macOS's `/usr/bin/python3` uses
LibreSSL and raises `UnsupportedTLSRuntimeError`. Use Homebrew or python.org
Python (`python3 -c 'import ssl; print(ssl.OPENSSL_VERSION)'`).

## Resumable commands

For a portable command that already restores its progress, use
`client.run_command(["python", "train.py"], resumable=True)`. This selects
the same local file checkpoints as `myce init --resumable`. Test a restore
first. Use a separate fresh run for reference comparisons.

```python
from mycelium import Checkpoint, StopSignal

checkpoint = Checkpoint()  # requires MYCE_CHECKPOINT_DIR
step = checkpoint.load(0)
with StopSignal() as stop:
    while step < 100 and not stop.requested:
        step += 1          # one bounded, retry-safe unit of work
        if checkpoint.due() and not stop.requested:
            checkpoint.save(step)
    if stop.requested:
        checkpoint.save(step)  # final save before exit
```

`load_files()` and `with checkpoint.save_files(expected_bytes=N) as path:`
handle any files; `save(state, format="torch", expected_bytes=N)` and
`load(format="torch")` handle PyTorch (loaded onto `MYCE_DEVICE`;
`map_location="cpu"` to override). `StopSignal` sets `requested` on SIGTERM or
SIGINT; use it on the main thread. See the
[checkpoint contract](../../docs/files.md#resumable-jobs) and the
[PyTorch example](../../docs/examples/run-anywhere/README.md#checkpoint-recipes).

## Tests (no GPU)

```sh
PYTHONPATH=clients/python/src python3 -m unittest discover -s clients/python/tests -v
```

Discovery skips the `myce dev` integration tests by default. To include
them, point `MYCE_TEST_CLI` at a prebuilt v7 CLI. For an installed CLI, run

```sh
MYCE_TEST_CLI="$(command -v myce)" PYTHONPATH=clients/python/src python3 -m unittest discover -s clients/python/tests -v
```

The full gate and quick gates that select the Python client supply the CLI
they build from the checkout.
