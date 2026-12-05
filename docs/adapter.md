# Author reusable project work

Describe a project's work once, in `.mycelium/adapter.yaml`, then run any entry
with `myce run --entry NAME`.

| Need | Use |
| --- | --- |
| One installed command | `myce run -- CMD` |
| Reusable project work | `myce init`, then `myce run --entry NAME --wait --out DIR` |
| A spec built in code | `myce submit job.yaml` or Python `client.submit(spec)` ([jobs](jobs.md)) |
| Native implementations per backend, qualified against a recorded baseline | [An entry with variants](#write-an-extension) |

## Project instruction file

The smallest file is a project and one command:

```yaml
project: example
entries:
  test:
    run: {command: [python3, -m, pytest]}
```

`myce run` picks the `default` entry (or the only one); `--entry NAME` picks
another, and arguments after `--` are appended. Defaults:

| Field | Default |
| --- | --- |
| `default` | The only entry |
| `source` | Committed Git `HEAD` |
| `class` | `experiment` |
| `needs` | `{cpu_cores: 1, memory: auto, platform: cpu}` |
| `environment` | The worker's installed tools |
| `checks` | None: exit status and outputs decide success |
| `targets` | Any machine type that fits (non-production) |

An entry states its command, `inputs`, `outputs`, `needs`, `environment`,
class and `checks` up front; everything else goes under `advanced:`
([settings](jobs.md#advanced-settings)). A fuller entry:

```yaml
project: example
default: analyze
entries:
  analyze:
    source: {git: HEAD, paths: [scripts/]}
    run: {command: [python3, scripts/analyze.py]}
    environment: {backend: pixi, lock_file: pixi.lock}
    outputs: {result.json: results}
    checks:
      result: [python3, scripts/analyze.py, --check]
```

Plain commands run unsandboxed (MY-25); `advanced: {isolation: ci}` suits builds
and tests, `sandboxed` gives a full boundary ([native isolation](native-isolation.md)).

### Entries without targets

A non-production entry without `targets` runs on any machine type where its
platform, Pixi lock and `needs.tools` fit. The first failure on a type where
the recipe (command, checks, inputs, environment, lock, tools, platform) never
succeeded is a **coverage finding**: the queue skips that type for the entry
and requeues elsewhere, and `entry_coverage.findings` in status names the type
and fix. Any recipe change clears the skips. `advanced: {portable: true}` with a
uv or Pixi lock asserts the whole payload runs on every target the lock covers
([CPU target discovery](environments.md#discover-cpu-targets-from-locks)).
Production entries keep explicit targets until each machine kind has accepted
output parity (MY-19, MY-51).

Before authoring, `myce portability --adapter .mycelium/adapter.yaml --entry
NAME` shows coverage, and `myce spec check --resolve --entry NAME
.mycelium/adapter.yaml` shows which machines can take it now. Record any hard
requirement as `advanced.pin`.

### Probe a software capability instead of pinning a host

`needs.tools` checks that executables exist (and that `xcodebuild` and `xcrun`
work, on supporting workers). For anything deeper, such as a library, SDK or
rendering path, add a qualification check and a recorded baseline to the
entry; workers where the check fails stay unqualified for it:

```yaml
entries:
  app-build:
    targets: [{os: darwin, arch: arm64, platform: cpu}]
    needs: {platform: cpu, tools: [xcodebuild, xcrun]}
    run: {command: [sh, build.sh]}
    checks:
      qualification: [sh, '{extension}/scripts/check-xcode.sh']
    baselines:
      extension:app-build:
        input: probes/xcode.input
        output: probes/xcode.ok
        measure: exact
        native: Full Xcode and the iOS Simulator SDK are usable
        variation: Exact marker after developer-tool and SDK checks pass
```

```sh
# scripts/check-xcode.sh
set -eu
xcodebuild -version
sdk="$(xcrun --sdk iphonesimulator --show-sdk-path)"
test -n "$sdk" && test -d "$sdk"
printf 'xcode-ios-simulator-ok\n' > "$MYCE_CHECK_OUTPUT"
```

`probes/xcode.ok` holds `xcode-ios-simulator-ok` and a newline; the input can
be empty.

#### Report a qualification error

A failing check can print one JSON object on its own log line (at most 512
bytes, near the end) before exiting nonzero:

```json
{"code":"native_stage_failed","exception_type":"ModuleNotFoundError","missing_module":"example.renderer"}
```

`code` is required: lowercase, at most 64 characters, starting with a letter.
`exception_type` and `missing_module` are optional dotted identifiers. The
useful job's status then names the check job and these fields. Fix the recipe and resubmit with a new key.

## Run, wait and fetch in one command

```sh
myce run --entry analyze --wait --out accepted-results
myce run --out accepted-results --output report.json -- python report.py
```

`--wait` streams state to stderr and logs to stdout; `--out DIR` (which implies
`--wait`) downloads accepted outputs and verifies each file's size and SHA-256.
Rerunning the same command adopts the same job and fetches again. Exit codes
(the same as Python `run_entry`):

| Code | Meaning |
| --- | --- |
| `0` | Succeeded; every output verified into `DIR` |
| `1`–`255` | The command's own failing exit code |
| `1` | Failed or cancelled without a command exit code |
| `126` | Detached (Ctrl-C, SIGTERM, parent exit); the job continues |
| `64` | Invalid flags, entry or source |
| `65` | Intent conflict or queue refusal |
| `69` | Queue, upload or authority unavailable (including `input_import_failed`) |
| `75` | Temporarily busy (for example `submission_busy`) |
| `78` | No qualified target |
| `125` | Accepted, but waiting, transport or output verification failed |

Without `--wait`, `myce run --entry NAME` prints a JSON receipt and returns;
then `myce wait JOB_ID` and `myce result JOB_ID --out DIR`. Receipts live in
`.mycelium/receipts/`; keep them private and ignored. Use a new `--key` for an
intentional repeat.

## Initialize an adapter

```sh
myce init                                   # entry "test" running python -m pytest
myce init --entry report --output report.json -- python scripts/report.py
myce init --resumable --entry train -- python train.py
```

`myce init` picks up `pixi.lock`, `uv.lock` or `package-lock.json` with its
matching manifest. Choose with `--lock` when more than one exists. For uv,
Python comes from `.python-version`, `requires-python` or `--python 3.X`. Repeat `--output` for files,
folders or quoted globs. It never overwrites an existing adapter and never
submits. See the [fresh-project journey](../skills/mycelium/setup-project.md#try-a-fresh-project-on-a-laptop).

## Completion notification

The queue's completion webhook is the one notification path. A project
registers its receiver once, then submits with
`myce run --entry NAME --notify TARGET` (or `MYCE_NOTIFY`) and keeps the
returned job ID. The queue posts the terminal event and retries receiver
failures with the same `delivery_id`. See the
[T3 binding guide](../skills/mycelium/t3-binding.md). Fetch verified outputs
with `myce result JOB_ID --out DIR`.

```sh
myce notify set TARGET --project PROJECT < receiver-url-file
```

The URL is read from stdin and is a secret: the queue stores it in queue
state, accepts it only after a canary POST (`"status": "canary"`) gets a 2xx
answer, and never returns, logs or renders it. Running the command again
with the same name rotates the URL and redelivers that receiver's failed
notifications with their original `delivery_id`. A project credential with
`control` can register only its own project's receivers.

Receivers must be HTTPS at a public address. The queue checks every canary
and delivery when it connects, against the address DNS returned, and refuses
loopback, link-local (including cloud metadata), private, carrier-grade NAT
and other special-use ranges; it uses no proxy and follows no redirects. A
refused delivery fails with `receiver_destination_denied`. `myce dev` allows
loopback. To let projects use a receiver on a private network, the operator
starts the queue with `--notify-allow` (or `MYCE_NOTIFY_ALLOW`), a
comma-separated list of host names, addresses and CIDR ranges, for example
`--notify-allow 192.168.1.0/24,receiver.internal`. Plain HTTP carries the URL
and payload in cleartext, so it goes only to an allowed address that isn't
public; the check repeats on every canary and delivery against the address
actually dialed, so an allowed name that later resolves to a public address
gets nothing. T3 scheduled-task webhooks use a public HTTPS relay and need no
allowance.

A failing delivery shows on the job as `notify` (state `retrying` or, after
five attempts, `failed`) and as a `notify_retrying` or `notify_failed`
finding, and `myce status` lists it under `notify_failures` until the owner
fixes the receiver. A job whose target was never registered fails the same
way with `receiver_not_registered`.

Clients from before the queue webhook ran a local notifier executable from
`--notify PATH`. The queue still accepts their submissions and `/api/wait`
calls; it no longer offers the claim protocol, so such a client runs its
notifier itself after it sees the job finish, without queue deduplication or
placement-blocked alerts. Switch those projects to a registered receiver.
`--completion-webhooks` is retired: the queue never reads the file, and while
the file exists `myce status` lists an operator finding (`operator_findings`)
until the file and the flag are removed.

Receiver URLs are credentials. They live in the queue database's own
`notify_receivers` table, which the previous release leaves alone, so a
downgrade and re-upgrade keeps them. Every SQLite file the queue opens for
queue state (the database, its `-wal`, `-shm` and `-journal` files,
shared-queue replicas, and cutover and rollback staging) is owner-only; the
queue tightens existing files on open. Its directory must be private too: the
queue refuses to start when other users can write the database directory or
its `.uploads`, `.files` or `.joining` roots, and lists an operator finding
when they can read them. Backups and copies carry the same secrets
([backups](operations.md#queue-backup-restore-and-relocation)). In a shared
queue the full URL travels in the PostgreSQL change and snapshot payloads, so
restrict grants on that database, treat its backups as credentials, and keep
statement and parameter logging off for the queue's role.

## Queue health notification

`myce queue --health-notify EXECUTABLE` (or `MYCE_HEALTH_NOTIFY`) sends host
problems to an operator receiver with the same `--check` and stdin contract. The
queue refuses to start if the check fails. Each opening has a `delivery_id`;
its closing appends `/closed`; failures retry the same ID, so deduplicate.
`--health-storage-delay 5m` sets how long storage must be unavailable before
an alert. Status `health_alerts` lists open and recent problems. The hook gets
no fleet token.

<a id="write-an-extension"></a>
## Write an entry with native variants

Give each variant its exact OS, architecture and backend. Set the member
commands, resources, locks and native comparison in that variant.

```yaml
project: example
entries:
  analyze:
    source: {git: HEAD, paths: [app/]}
    outputs: {result.json: results}
    variants:
      - target: {os: linux, arch: amd64, platform: cuda}
        needs: {memory: auto}
        environments:
          app: {backend: uv, python: '3.11', lock_file: app/uv.lock}
        execution:
          main:
            environment: app
            command: ['{env.app.python}', '{extension}/app/analyze.py']
        checks:
          qualification: ['{env.app.python}', '{extension}/app/check.py']
        baselines:
          extension:analyze:
            input: app/baseline/input.json
            output: app/baseline/native-output.json
            measure: exact
            native: Baseline recorded on CUDA with the locked Python environment
            variation: Three recorded runs produced identical outputs
```

The check reads `MYCE_CHECK_INPUT` and writes its output to
`MYCE_CHECK_OUTPUT`. Record the baseline on a native target. Numeric checks
use `measure: numeric` and measured `absolute` and `relative` tolerances.
Keep scripts and baseline files in the selected source. Large immutable data
can use input or asset references. Commands use `{extension}`,
`{env.NAME.python}`, `{assets.NAME}` and `MYCE_DEVICE` as needed.

<a id="install-and-qualify"></a>
### Qualify and run the entry

```sh
myce portability --adapter .mycelium/adapter.yaml --entry analyze
myce run --entry analyze --wait --out accepted
```

First demand prepares the chosen target and compares its check output with the
recorded baseline before running useful work. Inspect the job's history for
qualification failures. Compare outputs against the project's reference and
record machine-kind parity before adding a target to production.

### Move an existing extension registration

The previous release's registrations and selectors remain usable for one
release. To move a folder, preview the converted entry and repeat with
`--apply` after review:

```sh
myce adapter convert --extension DIR --project example --out converted.yaml
```

For a legacy platform without an exact target, supply
`--target OS/ARCH/PLATFORM` for each intended alternative. Move the reviewed
entry into `.mycelium/adapter.yaml` and switch callers to `myce run --entry`.
The converted recipe qualifies on first demand.

<a id="move-profiles-to-entries"></a>
### Move a profile

Put the project at the top of the adapter and the job under `entries:`.
Rename `check` to `checks.result` and keep the source, targets and inputs.
Submit generated adapters with `myce run --adapter FILE --entry NAME` from
the original working directory. Resolve pending profile submissions with the
CLI that created them before switching the caller to an entry.

## Debug a failed job

`myce status`, then `myce logs ID` (`--follow` for live output; any unique
prefix of at least 8 characters works). Common causes: editing files under a
frozen version, an unpaired lock, absolute input paths, fixed ports, a bare
`python3` instead of `{env.NAME.python}`, or changing a spec under an existing
key. Never weaken a check to get green.
