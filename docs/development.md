# Develop and verify Mycelium

Everything here runs on a laptop without a GPU unless it says otherwise. Fake
inventory never qualifies native hardware.

## While editing

Run these from the repository root, even before committing.

```sh
./scripts/dev.sh --explain
./scripts/dev.sh
./scripts/dev.sh TestRestart
```

Use the first command to inspect the selection, the second to run it, and
the third to reproduce a specific Go test. If a name appears in several
packages, give the directory first, as in `./scripts/dev.sh ./v7/scenario TestRestart`.

The default compares against the merge base with `origin/main` (override
with `--base REF`) and includes staged, unstaged and new files. An edit
inside Go tests in one package can select just those tests. Otherwise the
command checks directly changed packages. For a broad core change it asks
for a test name because the whole suite writes large databases. Exit 2
means the selection needs attention, including paths without a Go check.

A failure prints the command to rerun and a private temporary JSON log.
Timing measures from starting Go until its first package starts, then until
the first test starts, including local scheduling waits. Test durations can
overlap across packages. For a concurrency change, also exercise the affected
path under the race detector.

```sh
go test -race -count=1 ./v7/scenario -run '^TestRestart$'
```

Before merging, run the [quick gate and merge checks](#local-merge-proof).

## Laptop test gates

With Go 1.25.6+, a C compiler, Python 3 and Python 3.11 for client checks:

```sh
./scripts/gate.sh quick
./scripts/gate.sh full
```

Quick builds the v7 CLI, runs vet and checks Go reachability and documentation links. It race-tests
the placement, restart, wait, worker and job-schema canaries and any changed
Go packages. It compares against the merge base with `origin/main` by default.
Pass `quick BASE` to include a wider batch. Skill or Python client edits also
run the client suite.

Full runs the Go suite under the race detector, the Python client suite and
the reusable CI listener tests. Run it once per release batch.

Gate summaries list the slowest top-level tests. On Linux they also report
write bytes and cancelled writes per package, including child processes
the test binary waited for. These counters include temporary files and
exclude writes to memory-backed filesystems. CI includes the summary on
the workflow run.

On Mycelium workers, gates and the Go test profile put the Go build cache and
compiler scratch in `MYCE_SCRATCH_DIR`. The worker owns that directory for the
life of the attempt. Trusted Go jobs can start from a digest-pinned seed
([warm Go build cache](../skills/mycelium/references/go-cache.md)). Local gates and the Go test profile share Go's configured
build cache under a filesystem lock. They trim allocated cache objects to
15 GiB before each run and again on normal exit. The next startup trim covers
objects left by an interrupted run.

Local macOS runs of core, paged, shared, store, and worker share a test slot.
A focused run uses one Go execution thread: `go test -run '^TestName$'` shares a pool
across checkouts, with one slot per six logical CPUs, at least one and at
most three. A whole-package run is exclusive and uses a third of the host's
CPUs. Replay and crash fixtures inherit their parent's locks. A dedicated CI
runner with `CI=true` uses the regular Go scheduler and package parallelism.

Core tests run in parallel with `t.Parallel()`. Leave it out of a test that
asserts a wall-clock limit or starts a child process.

### Lima gates VM disk

For a native Linux gate in a checkout inside a running Lima VZ guest:

```sh
bash scripts/gate-vm-disk.sh INSTANCE --gate /guest/path/to/mycelium quick
```

This runs `scripts/gate.sh`, with its usual `quick [BASE]` or `full` arguments.
The guest wrapper serializes cycles and maintenance. Its dedicated Go build
cache is trimmed to 2 GiB between runs so the laptop's 15 GiB cache allowance
doesn't accumulate inside the VM. Its dedicated Go module cache is cleared
with `go clean -modcache` when downloads and extracted modules together exceed
1 GiB. A measured gate module set was about 0.5 GiB. Both limits apply between
runs. The active gate can use more space while compiling or fetching modules.
Test scratch, including uv and pixi test caches, is removed by the native gate
on exit. After the gate exits the wrapper discards unused guest blocks if
the guest has no running containers. Keep using the wrapper for each cycle.
The Linux dead-code check covers Linux-only files. Run the gate on macOS to
check Darwin and shared declarations with the native SDK.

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

This locks the default and dedicated guest build caches, releases downloaded APT packages, and trims
the guest root filesystem without stopping the VM. If gates use custom
Go cache locations, pass the absolute paths of all their guest caches
after `--trim`. The VZ driver owns the image throughout the trim.

The native gate pulls no container images and leaves the guest's Docker
stores alone. Use `docker system df` during the same idle window to inspect
container growth. Use `docker image prune` for dangling images and
`docker builder prune` for unused build cache when those categories grow.
Use the package managers' cache commands for download caches, such as
`uv cache prune`. Run the trim again after releasing guest cache bytes.

`myce dev --workers 1 --fake-unified-memory` exercises unified-memory GPU
placement with ordinary commands. Give any ignored evidence folder containing
Go files its own `go.mod` (or a name starting with `.` or `_`) so `./...`
skips it.

### Queue scenarios

Run `go test -race -count=1 ./v7/scenario` for the v7 consumer, placement and
worker journeys, including the pinned job reply schemas.

### Fleet gates

Commit first. On a development machine that sends gates to the fleet, set
`git config --local mycelium.gate linux` once for the checkout and its
worktrees. Both `scripts/gate.sh quick [BASE]` and `scripts/gate.sh full`
then run on a Linux worker of either architecture. Quick computes its package
selection locally. Commit adapter changes before running either gate.
The command streams the run and requires the verified `gate-result.txt`
for the requested mode. Expired or missing results fail the gate.
Use `MYCE_GATE=native` for a single native run, or set the Git option to
`native` to restore local checks. Worker jobs always run their gates in place.

`scripts/gate-fleet-quick.sh [BASE]` runs quick on Linux and Darwin workers.
Run full explicitly with `myce run --entry mycelium-gate-full-linux --out DIR`
or `myce run --entry mycelium-gate-full-darwin-arm64 --out DIR`. On failure,
`myce result JOB --attempt N --out DIR` returns `kept/gate-failures.txt`.
For ad-hoc tests, use
`myce run --entry mycelium-go-test -- -race ./v7/scenario -run '^TestRestart$'`.
`mycelium-core-darwin` and `mycelium-core-linux` split the whole core suite
across the fleet from a commit you haven't pushed. Add
`--priority low --preemptible` for background runs.

## Main CI and release gates

[`main-quick`](../.github/workflows/main-quick.yml) builds each push to
`main`, runs vet and race-enabled v7 scenarios, and checks links. Its
`build-volume` job runs the FUSE tests on a native Linux runner with
`MYCE_TEST_REQUIRE_FUSE=1` so missing mount prerequisites fail CI. Inside
Linux jobs with `NoNewPrivs`, the tests report why they cannot mount a
volume. Pull requests split the core suite across four Linux runners. Each push
to `main` splits the native macOS tests across five macOS runners and runs the
largest supported jobs on Linux. A deploy reads those results instead of
testing the commit again, and runs only the tests that need a real Mac. To run one shard, use
`scripts/gate-checks.sh release --shard 1/4 ./v7/core`.
Run the full gate before a release batch. For deployment, use the
[v7 deploy command](operations.md#deploy-a-v7-hotfix).

### Local merge proof

Under the [merge rules](DECISIONS.md#my-41), merge when quick, the change's
targeted tests and required checks pass. Safety-critical changes also need
an independent review of the final head (MY-77). Just before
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
`[bash, .ci-restore.sh, restore, bash, scripts/ci.sh]`, which restores the commit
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
bounded smoke test is the [README quick start](../README.md#quick-start).
Inside `myce dev -- COMMAND`, the CLI and Python's `Client.from_installed()`
use the temporary queue. Keep the session environment intact. A missing
address or token stops the command before it can use installed credentials.
