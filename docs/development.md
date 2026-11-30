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

**Quick** builds the CLI, vets, checks Markdown links
(`scripts/check-doc-links.py`) and race-tests a selection printed in its log:
changed tests and their consumers (against the merge base with `origin/main`;
`quick BASE` widens it), plus fixed canaries for status docs, planning, restart
and wait outcomes. Changes under `skills/` or `clients/python/` run the
consumer examples against a real `myce dev`. Module edits and unmapped Go
files need full.

**Full** runs every Go package under the race detector, the Python client
suite and the adjacent-release check, in up to four parallel groups within one
hour. Run it once per release batch.

`myce dev --workers 1 --fake-unified-memory` exercises unified-memory GPU
placement with ordinary commands. Give any ignored evidence folder containing
Go files its own `go.mod` (or a name starting with `.` or `_`) so `./...`
skips it.

### Release upgrade compatibility

Full runs `scripts/upgrade-compat.py` against the current sources and one
pinned predecessor ([MY-42](DECISIONS.md#my-42)): real loopback queue and
worker processes in both directions, retained history, keyed attempt identity,
config readability and a worker kept running across queue restarts. Advance
`PREVIOUS`, `OLD_VERSION` and `VERSION` together each release; `--previous SHA
--old-version VERSION` adds another predecessor. `upgrade-compat.py
file-holdings` checks the file store's first collection after upgrade.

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
Darwin workers. Full runs as `myce run --entry mycelium-gate-full --out DIR`
(or `mycelium-gate-full-darwin`). On failure, `myce result JOB --attempt N
--out DIR` returns `kept/gate-failures.txt`. Ad-hoc tests:
`myce run --profile go-test -- -race ./internal/myce -run '^TestName$'`.

## Main CI and release gates

[`main-quick`](../.github/workflows/main-quick.yml) builds each push to `main`
on a self-hosted runner and checks links; PR pushes don't run it and nobody
waits on it. The release worker runs the full Darwin and Linux gates once per
release batch ([operations](operations.md#publish-and-approve-an-onboarding-release)).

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
| Install/redeploy | Saved settings and secret references preserved; an injected failure rolls back through the service manager. |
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

`TestMaintenance*` and `TestDevProbeQueueRestart` cover maintenance, restart
and keyed replay with injected time.

## Generated status documentation

Run `go generate ./internal/statusdoc` after changing status types; it
rewrites the [field inventory](status.md#generated-field-inventory).
`TestStatusFieldsCurrent` runs in every quick gate.
