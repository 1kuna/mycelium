# Mycelium Python client

Python 3.10+, no required dependencies. Extras include `yaml` and `serving`.

```sh
python -m pip install './clients/python[yaml]'
python -m pip install 'mycelium-client[yaml] @ git+https://github.com/OWNER/mycelium.git@REF#subdirectory=clients/python'
```

For an authenticated OpenAI-compatible endpoint, install
`'./clients/python[serving]'` and follow the [chat gateway guide](../../docs/services.md#chat-gateway).
Run the serving tests from the repository root with Go, the serving extra and
`myce` from this revision on your PATH.

```sh
PYTHONPATH=clients/python/src:clients/python/tests myce dev --workers 2 -- env MYCE_TEST_SERVING=1 MYCE_TEST_CLI=myce python -m unittest test_serving
```

## Run an adapter entry

```python
from mycelium import Client

client = Client.from_installed()
outcome = client.run_entry("train", out="accepted", key="train-2026-11-11", args=["--epochs", "3"])
print(outcome.files)  # {"model.bin": PosixPath(".../accepted/model.bin")}
```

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

- `client.submit(job, replicas=2)` requests two identical copies of a keyed,
  preemptible interactive job. A copy may wait for a lower-tier attempt to
  save and release its device. Check both servers for readiness after
  admission. Catch `mycelium.ReplicaCapacityError` to read `error.available` and
  `error.reason`. A submission key conflict raises `APIError` with code
  `submission_key_conflict`. Use `client.submit(job, replicas=2, queue_replicas=True)`
  to keep both copies queued at interactive priority until each fits.
  Cancel the returned parent to withdraw the set.
- `client.status()` returns the compact view; `sections=`, `jobs="all"`,
  `project=` and `before=` page and filter it. `client.get(id)`,
  `client.list(project=...)` and `client.ledger(id)` read jobs.
- `client.wait_many([a, b])` waits for up to 256 jobs in one call and returns
  them in input order. Both wait methods retry queue stalls, transport
  timeouts and restarts until completion or the wait or job deadline.
  A timeout leaves the jobs running. Resume with the same IDs.
- Put a stable `submission_key` in the spec before the first request; the same
  spec and key return the same job, a changed spec raises `APIError` 409
  `submission_key_conflict`.
- `client.cancel(id)` or `client.cancel_submission(project, key)`; for a pieces
  parent, read `get(id)["cancellation"]["release"]` until `confirmed` or
  `not_applicable`.
- `client.pause(id, reason=...)`, `client.pause(id, project=..., reason=...,
  yield_=True)` for a running job, `client.resume(id)`.
- `after:` edges work in `submit` dicts exactly as in YAML
  ([stages](../../docs/jobs.md#start-a-consumer-when-one-piece-is-accepted)).
- `upload_file`, `submit_and_wait` (keyed, retried) and `download_result`
  move files with size and SHA-256 checks.

Outside waits, a stalled queue can raise `QueueStalledError` (`queue_stalled`,
a `TimeoutError`). Reads and keyed submissions are safe to repeat.
`Client(timeout=...)` and `Client(transfer_timeout=...)` set your own bounds.
Stalled transfers raise `TransferStalledError`. `APIError` keeps the HTTP
status and body. Unkeyed writes are never replayed.

## Installed queue authority

`Client.from_installed()` uses the installation's credential and certificate
pin without exporting them. It needs OpenSSL: macOS's `/usr/bin/python3` uses
LibreSSL and raises `UnsupportedTLSRuntimeError`. Use Homebrew or python.org
Python (`python3 -c 'import ssl; print(ssl.OPENSSL_VERSION)'`).

## Resumable commands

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
