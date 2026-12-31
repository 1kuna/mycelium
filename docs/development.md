# Develop and verify Mycelium

Everything here runs on a laptop without a GPU unless it says otherwise. Fake
inventory never qualifies native hardware.

The Go implementation is in [`v7/`](../v7), with the `myce` entry point in
[`v7/cmd`](../v7/cmd) and its package map in the
[architecture spec](v7/spec.md#42-packages). The desktop
apps live in [`apps/`](../apps), and the Python package and its tests in
[`clients/python/`](../clients/python). Test and build commands live in
[`scripts/`](../scripts) and use the locked gate environment in [`env/`](../env).
[`deploy/`](../deploy) holds optional host helpers. The agent skill ships from
[`skills/`](../skills), and the published API schemas live in
[`docs/schemas/`](schemas).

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

Before merging, follow the [merge checks](#local-merge-proof).

## Laptop test gates

With Go 1.26.7+, a C compiler, Python 3 and Python 3.11 for client checks:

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
the reusable CI listener tests. Use it when you want the whole suite in one
place. A release doesn't need it, because a deploy reads `main`'s CI results.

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

Local macOS runs of core, store and worker take one of the
host's test lanes, one per three logical CPUs, shared across checkouts. A
focused `go test -run '^TestName$'` uses one Go execution thread and a whole
package uses three. Crash fixtures inherit their parent's lane. A
dedicated CI runner with `CI=true` uses the regular Go scheduler and package
parallelism.

Core tests run in parallel with `t.Parallel()`. Leave it out of a test that
asserts a wall-clock limit or starts a child process.

Go tests on macOS and Linux keep their temporary files in one locked folder
per process, `$TMPDIR/myce-test-UID/N`, removed on exit. The next run clears
folders whose process was killed and detaches any build volume still mounted
there. On macOS it also clears `go-build` folders left by a killed Go command.
A new package whose tests write files needs the same `TestMain` as its
neighbours.

`myce dev --workers 1 --fake-unified-memory -- sh` opens a shell for testing
unified-memory GPU placement with ordinary commands. `--fake-cards N` gives each worker more
cards, and `POST /api/dev/workers/fake-1/lose` ends a worker and its commands
without telling the queue. Give any ignored evidence folder containing
Go files its own `go.mod` (or a name starting with `.` or `_`) so `./...`
skips it.

### Queue scenarios

Run `go test -race -count=1 ./v7/scenario` for the v7 consumer, placement and
worker journeys, including the pinned job reply schemas.

### Fleet gates

On a development machine that sends gates to the fleet, set
`git config --local mycelium.gate linux` once for the checkout and its
worktrees. Both `scripts/gate.sh quick [BASE]` and `scripts/gate.sh full`
then run on Linux workers of either architecture. Quick computes its package
selection locally. Both gates use the files on disk, including uncommitted
adapter edits. Both require verified `gate-result.txt` receipts. Full reports
one outcome for the pieces and waits for all of them to finish.
Use `MYCE_GATE=native` for a single native run, or set the Git option to
`native` to restore local checks. Worker jobs always run their gates in place.

Run full explicitly with `MYCE_GATE=linux ./scripts/gate.sh full`. The wrapper
generates one plan from the current checkout with `go list -race ./...`. It
uses [past package timings](../scripts/gate-full-timings.json) when available
and a default estimate for new packages. Set `MYCE_GATE_TIMINGS` to use a
different JSON file mapping package names to seconds. Each worker checks the
plan against its own package list before running its assigned packages under
the race detector. The summary shows which architecture ran each piece and
which tests skipped, including tests that need hardware the worker lacks.
Add `--out DIR` with an empty directory to keep the plan, source and architecture
receipts, and package outcomes with test names and Linux write counts.
The `checks` piece runs the build, vet and script and client
checks. For a failed piece, `myce result JOB --attempt N --out DIR` returns
`kept/gate-failures.txt`. Use `myce run --entry mycelium-gate-full-darwin-arm64 --out DIR`
for the single-worker Mac gate.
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
volume. Pull requests split the core suite across four Linux runners and run
the environment suite in a separate shard. The Linux release job covers
Linux-specific tests in packages that the PR shards did not run. Runs on
`main` split the native macOS tests across five macOS runners. A deploy reads those results instead of
testing the commit again, and runs only the tests that need a real Mac.

`main` finishes the run it started and keeps only the newest commit waiting. A
commit that was replaced while waiting can't be deployed; deploy a newer one.

To run one shard, use `scripts/gate-checks.sh release --shard 1/4 ./v7/core`.

For deployment, use the
[v7 deploy command](operations.md#deploy-a-v7-hotfix).

### Local merge proof

Under the [merge rules](DECISIONS.md#development-and-releases), merge when the tests that cover
the change and CI pass. Changes with irreversible effects also need an
independent review of the final head. Just before
merging, `scripts/gate-merge-check.sh` checks that the branch doesn't revert
newer main changes (`--allow-reverts` for an intended revert) and that the
branch merges cleanly. Main CI builds and vets the merged result.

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

Source modes: **`source-only`** sends the checkout without `.git`;
**`full-history`** needs `fetch-depth: 0` and an entry command of
`[bash, .ci-restore.sh, restore, bash, scripts/ci.sh]`, which restores the commit
and its ancestors from a bundle before running the suite.

## Native acceptance checklist

Native behaviour (devices, service managers, memory, reboot) needs evidence
from real hosts. Tests that can interrupt running work or restart a machine
wait until it is idle. Keep host identities and paths private. Record binary
hashes, config and rollback state first, preserve running work, and stop at
the first failed check.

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

## Linux cgroup proof

The uncapped proof compares the worker's inventory, memory pools and available
RAM with a release on Linux. Make a source archive with
`git archive --format=tar.gz -o /tmp/mycelium-release.tar.gz RELEASE_SHA` and run:

```sh
myce run --summary --entry mycelium-lab-cgroup-uncapped \
  --input live.tar.gz=/tmp/mycelium-release.tar.gz
```
