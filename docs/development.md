# Develop and verify Mycelium

Everything here runs on a laptop without a GPU unless it says otherwise. Fake
inventory never qualifies native hardware.

## Laptop test gates

With Go 1.25.6+, a C compiler and Python 3.9+ (3.11 for client checks):

```sh
./scripts/gate.sh quick
go test -race -count=1 ./internal/myce -run '^TestName$'
./scripts/gate.sh full
```

**Quick** builds the CLI, vets, checks Go function reachability and Markdown links
(`scripts/check-doc-links.py`) and race-tests a selection printed in its log:
changed tests and their consumers (against the merge base with `origin/main`;
`quick BASE` widens it), plus fixed canaries for status docs, planning, restart
and wait outcomes. Changes under `skills/` or `clients/python/` run the
consumer examples against a real `myce dev`. When the usual mappings miss a
Go file, quick looks for tests in its package that reference declarations in
the file, including private helpers. If there are no references, it runs the
package's tests. An unmapped core edit can also select `TestScenario` when
`scripts/gate-scenario-functions.tsv` lists every function it touches.
Quick requires full for root module edits or when it finds no related tests.
Regenerate the scenario coverage list with
`python3 scripts/gate-related.py --scenario-functions` after adding scenarios.

The deadcode check loads Darwin and Linux builds and reports functions in
ordinary Go source files that are unreachable in every build that includes
them. Test callers count for reachability, including calls into fixture
packages. Native Darwin gates include cgo. Other hosts load the portable
Darwin build.

**Full** runs every Go package under the race detector, the Python client
suite and the adjacent-release check, in up to four parallel groups within one
hour. Run it once per release batch.

On Mycelium workers, gates and the Go test profile use the supplied `GOCACHE`
directly. The worker's disk sweep reclaims idle build objects when it needs
space. Local gates and the Go test profile share Go's configured build cache
and take turns under a filesystem lock. They trim allocated cache objects to
15 GiB before each run and again on normal exit. The next startup trim covers
objects left by an interrupted run.

### Lima gates VM disk

Use the guest's weekly `fstrim.timer` for recurring discard. Verify it
with `bash scripts/gate-vm-disk.sh INSTANCE`. If the timer is disabled,
enable it in the guest with `sudo systemctl enable --now fstrim.timer`.
On Lima's VZ backend the guest discards unused blocks from the sparse
raw disk. The host's allocated size can fall after the command returns.
Compare the script's host `du` and guest `df` readings. The image's
advertised capacity is independent of its allocated size.

For an idle maintenance window, reserve the guest so no new gates
can start and wait for existing gates to finish. Then run:

```sh
bash scripts/gate-vm-disk.sh INSTANCE --trim
```

This locks the guest Go cache, releases downloaded APT packages, and trims
the guest root filesystem without stopping the VM. If gates use custom
Go cache locations, pass the absolute paths of all their guest caches
after `--trim`. The VZ driver owns the image throughout the trim.

The gate wrapper trims the local Go build cache before and after gate
runs. Use `docker system df` during the same idle window to inspect
container growth. Use `docker image prune` for dangling images and
`docker builder prune` for unused build cache when those categories grow.
Use the package managers' cache commands for download caches, such as
`uv cache prune`. Run the trim again after releasing guest cache bytes.

`myce dev --workers 1 --fake-unified-memory` exercises unified-memory GPU
placement with ordinary commands. Give any ignored evidence folder containing
Go files its own `go.mod` (or a name starting with `.` or `_`) so `./...`
skips it.

### Release upgrade compatibility

Full runs `scripts/upgrade-compat.py` against the current sources and the
adjacent predecessor ([MY-42](DECISIONS.md#my-42)): real loopback queue and
worker processes in both directions, retained history, keyed attempt identity,
config readability and a worker kept running across queue restarts. The
[release command](operations.md#release-in-one-command) passes the queue's
deployed release; in a checkout, the newest release tag before `HEAD` is the
default. Job sources have no Git history, so a gate job without the release
command needs `-- --previous SHA --old-version VERSION`, which `scripts/gate.sh
full` also accepts. The source and fixture binaries live in the run's scratch
directory. Go compilation uses the shared build cache.

### Queue scenarios and release replay

Run `go test -race -count=1 ./internal/myce ./cmd/myce -run '^TestScenario'`
for the consumer and worker journeys. `internal/scenario.Run` takes a
backend factory for the HTTP handler, clock and tick. The current queue
adapter lives in `internal/myce/scenario_backend_test.go`. A replacement
supplies its own adapter and runs the same JSON scenarios.

- Placement covers compatible hardware, hard constraints, backfill,
  scarce capacity, worker departure, production priority and filling idle
  capacity before preemption.
- Wait covers observable outcomes, durable receipts, batch and cancelled
  observation, actionable holds, expiry, timed pause release and upstream
  dependencies.
- Memory covers unsized submissions, learning from completed work, hard
  floors against device and host readings, and preserving a saved attempt
  through preemption and release.
- The worker journey runs a real command in `myce dev`. A peer reads the
  final save and publishes verified output after the former attempt releases.
- `TestScenarioWorker*` in `internal/myce` run real workers and commands on
  two dev machines: every planned stop cause moving a saving job, owner
  return (CPU back within a second, at most one save interval lost), sleep,
  a refused launch that reports and releases, a foreground restart that keeps
  custody, and an attempt end that leaves no process behind.

Before removing subsystem tests, deliberately break the covered behavior and
check that its scenario fails.

Beside the scenarios, keep a test only for a guarantee, a security invariant
or a real incident that no scenario can reach. A test for a production incident
stays, and the fix's sources map to it in `scripts/gate-related.py`
(`INCIDENT_TESTS`) so quick selects it.

Run the replay once per release batch before deployment on the private
operator Mac or queue host. Use an SQLite online backup from a read-only
connection on the queue host and record its UTC snapshot time. Holding a read
transaction while taking the backup pins its generation even as workers write.
Keep the backup in a mode-0700 directory outside any checkout, with the
database mode 0600. Capture worker readings in the same operation using an
authorized read of `GET /api/status?view=snapshot&sections=machines`. Save
that response as a private 0600 file. The queue drops volatile worker readings
from SQLite on purpose. Capture on a stable fleet so the report's worker
sessions match the backup. Use the completed SQLite backup to list the frozen
bundle digests, including references in split and compressed records. Copy
those blobs into the private file store's `blobs/` directory. Keep the backup,
manifest, blobs and replay report on those hosts. The report contains job and
machine IDs.

```sh
(
  set -e
  umask 077
  sqlite3 -bail -readonly "$LIVE_DB" ".timeout 5000" \
    "BEGIN; SELECT 1 FROM sqlite_schema LIMIT 1;" ".backup $PRIVATE_COPY" "ROLLBACK;"
  go run ./scripts/replay-blobs "$PRIVATE_COPY" > "${PRIVATE_COPY}.blobs"
  set --
  if [ -s "${PRIVATE_COPY}.blobs" ]; then
    mkdir -p "$PRIVATE_FILE_STORE/blobs"
    rsync -rt --files-from="${PRIVATE_COPY}.blobs" "$LIVE_FILE_STORE/blobs/" "$PRIVATE_FILE_STORE/blobs/"
    set -- --files "$PRIVATE_FILE_STORE"
  fi
  ./scripts/gate.sh release --state "$PRIVATE_COPY" --at "$SNAPSHOT_UTC" \
    --baseline "$DEPLOYED_SHA" --workers "$PRIVATE_WORKERS" "$@"
)
```

Use the deployed queue's full commit SHA. The candidate is the current
checkout or the full SHA supplied with `--candidate`. Omit `--files` if
the manifest is empty. The gate opens separate copies under a filesystem
and network sandbox. On Linux, the sandbox uses bubblewrap with namespaces
enabled. Prefer the queue host for a cold-storage comparison.

Replay runs in deployed/candidate/candidate/deployed order. Each leg opens
its own copy, rebuilds attempt reports from the status route, and replays
placement in fixed worker order. Then it runs one check-in loop per captured
worker at a 500 ms cadence, 15 submits at a one-second cadence, and the queue's
ordinary upkeep loop. Five captured workers produce 150 mixed check-ins.
Replay removes each working copy after its leg. Delete the captured inputs
after the comparison.

The gate reports startup phases, restart to first offer when observed,
serial check-in p50 and p99, mixed check-in and submit p99, and each waiting
job's first worker, device and offer sweep. The restart measurement adds queue
load to the time from the first replay check-in to the first new offer.
It excludes the harness's status read that reconstructs the reports.
Both pairs must pass. The default release gate fails on refused or missing
requests, load over 1.5× deployed, serial check-in latency over both 1.5× and
a 10 ms increase, or a deployed offer that disappears, arrives later, or
changes worker or device. An offer for paused work also fails.

For the queue-core swap, add `--queue-core` to require at least 150 mixed
check-ins per leg, mixed check-in p99 below 250 ms, mixed submit p99 below 1 s,
and both load and restart to first offer no slower than deployed. Use a
capture that can produce an offer. For the storage proof, run on the queue
host with `TMPDIR` on the same filesystem as the production queue database
and point the gate at a private backup.

The replay models placement at startup with saved inventory and current attempt
custody. Native launches, live memory and driver behavior, remote mounts and
worker-side publication still need their own evidence.

### Shared queue laptop proof

With PostgreSQL's `initdb` and `pg_ctl` on PATH, as an unprivileged user:

```sh
go test -race -count=1 -v ./internal/myce -run '^TestSharedQueue(Member|Rows|Postgres)'
```

This runs separate queue processes over a disposable PostgreSQL cluster
through shutdown, kill, suspension, database loss, partitions and catch-up
([MY-40 stage 2](design-queue-beyond-one-host.md#shortest-path-from-today)). For a
manual run, set `MYCE_SHARED_QUEUE_PG_DSN` and start queues and workers with
`--shared-queue-proof`, each with its own `--db` or `--state-dir`.

### External client failover

For a shared queue, `MYCE_QUEUE` (or `--queue`, or Python `Client(...)`'s first
argument) can list several comma-separated member origins. Clients try them in
order and stick with one that answers. After an ambiguous failure, reads and
keyed submissions are safe to replay; check a write's state before repeating
it. An installation's fleet environment file can hold the list, so installed
`myce` and `Client.from_installed()` fail over too.

### Fleet gates

Commit first. `scripts/gate-fleet-quick.sh [BASE]` runs quick on Linux and
Darwin workers. Full runs on one release target as `myce run --entry
mycelium-gate-full-OS-ARCH --out DIR -- --previous SHA --old-version VERSION`;
the release command submits one per target. On failure, `myce result JOB
--attempt N --out DIR` returns `kept/gate-failures.txt`. Ad-hoc tests:
`myce run --entry mycelium-go-test -- -race ./internal/myce -run '^TestName$'`.

## Main CI and release gates

[`main-quick`](../.github/workflows/main-quick.yml) builds each push to `main`
on a self-hosted runner, runs vet and race-enabled scenarios, and checks links; PR pushes don't run it and nobody
waits on it. The [release command](operations.md#release-in-one-command) runs
the full gate on every release target once per release batch.

### Local merge proof

Under [MY-41](DECISIONS.md#my-41), merge when quick plus the change's targeted
tests pass; no review or per-PR full gate. Fix breakage forward. Just before
merging, `scripts/gate-merge-check.sh` checks that the branch doesn't revert
newer main changes (`--allow-reverts` for an intended revert) and that the
would-be merge builds and vets.

## Reusable fleet CI listener

A repository can send CI for pushes to `main` to Mycelium through a
self-hosted GitHub Actions runner on a fleet machine.

### Public repository and private authority

Register the runner to the repository only. The workflow runs on pushes to
main, never `pull_request`, so forks can't reach it; require approval for all
outside contributors. Grant only `contents: read`, pin checkout to a SHA with
`persist-credentials: false`, and start the runner and `myce` through `env -i`
with only HOME, USER, PATH and locale: no fleet or GitHub token in the
environment. `myce` reads the host's installed authority. This trusts main
writers; it is not a boundary against them.

### Runner operation

Install the standard runner release (verify its SHA-256) in a private
directory, register it with a short-lived token and label `mycelium-ci`, and
run it as a low-priority user service. Before enabling, check that the
service context (not just SSH) can reach the queue with installed authority;
on macOS, Local Network privacy can block a launchd service. Keep runner logs
private. Test listener changes with `python3 scripts/test-myce-ci.py --dev
/path/to/myce`.

### Reuse the CI listener

Install [`myce-ci.sh`](../scripts/myce-ci.sh) from a pinned commit on the
runner's PATH. Commit an [adapter](adapter.md) with `class: ci` entries, then in
the push workflow:

```yaml
steps:
  - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683 # v4.2.2
    with:
      ref: ${{ github.sha }}
      persist-credentials: false
      fetch-depth: 1
  - name: Test the event commit
    timeout-minutes: 345
    shell: bash
    run: |
      exec myce-ci.sh run source-only "$GITHUB_SHA" sample "$GITHUB_RUN_ID:$GITHUB_RUN_ATTEMPT" full
  - name: Cancel unfinished gates owned by this attempt
    if: failure() || cancelled()
    timeout-minutes: 5
    shell: bash
    run: |
      exec myce-ci.sh cancel "$GITHUB_SHA" sample "$GITHUB_RUN_ID:$GITHUB_RUN_ATTEMPT" full
```

Each entry gets one `myce run --out`; the workflow fails if any entry fails.
The `cancel` step requires Python 3 and prints a directory name under
`$HOME/.local/state/myce-ci/cancellations` on the runner. From the runner
account, open `<entry>.json` in that directory for the cancellation command's
sanitized arguments, exit status, stdout, stderr and elapsed seconds. This
directory survives Actions job cleanup. Keep the receipts private and remove
the directory when diagnosis is complete. Receipt storage errors are reported
separately from the cancellation outcome.

Source modes: **`source-only`** sends committed HEAD without `.git`;
**`full-history`** needs `fetch-depth: 0` and an entry command of
`[bash, .myce-ci.sh, restore, bash, scripts/ci.sh]`, which restores the commit
and its ancestors from a bundle before running the suite.

## Native acceptance checklist

Native behaviour (devices, service managers, memory, reboot) needs evidence
from real hosts in an authorized maintenance window; keep host identities and
paths private. Record binary hashes, config and rollback state first, preserve
running work, and stop at the first failed check.

| Case | Required evidence |
| --- | --- |
| Install/redeploy | Saved settings and secret references preserved; rerunning after an injected failure finishes the install. |
| Queue maintenance | Drain keeps started work; disable-stop keeps exact custody until cleanup. |
| Freshness/outage | Missing or stale workers and a queue outage never look healthy or authorize new work. |
| Reboot | Disabled policy survives; old sessions can't authorize new work. |
| Queue restart | Keyed replay returns the same job; changed specs conflict; succeeded jobs don't rerun. |
| Runtime/resources | Native groups, sidecar cleanup and memory limits; each GPU attempt sees only its card. |

Before a queue cutover, compare complete `myce status --history --json`
snapshots, not default status.

## Laptop component probes

`myce dev` runs the real queue, API and command runner with fake GPUs. The
bounded smoke test:

```sh
go build -o .reports/myce ./cmd/myce
MYCE_DEV_SMOKE_BINARY="$PWD/.reports/myce" go test -race -count=3 ./cmd/myce -run '^TestDevStandaloneSmoke$'
```

`TestMaintenancePlannedStopsDoNotConsumeRetries` and `TestDevProbeQueueRestart`
cover maintenance, restart and keyed replay with injected time.
