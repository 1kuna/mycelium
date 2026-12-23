# Author reusable project work

Describe a project's work once, in `.mycelium/adapter.yaml`, then run any entry
with `myce run --entry NAME`.

| Need | Use |
| --- | --- |
| One installed command | `myce run --wait -- CMD` |
| Reusable project work | `myce init`, then `myce run --out DIR` |
| A spec built in code | `myce submit job.yaml` or Python `client.submit(spec)` ([jobs](jobs.md)) |
| A retired profile | [Move it to an entry](#move-profiles-to-entries) |
| Native implementations per backend, qualified against a recorded baseline | An [extension](#write-an-extension) |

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
| `placement.targets` | Any machine type that fits (non-production) |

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

Plain commands default to credential protection (MY-25). Use
`advanced: {isolation: ci}` for builds and tests that need a private home.
On macOS, every mode uses Seatbelt and macOS rejects a second profile.
See [native isolation](native-isolation.md).

### Entries without targets

A non-production entry without `placement.targets` runs on any machine type where its
platform, Pixi lock and `needs.tools` fit. The first failure on a type where
the recipe (command, checks, inputs, environment, lock, tools, platform) never
succeeded is a **coverage finding**: the queue skips that type for the entry
and requeues elsewhere, and `entry_coverage.findings` in status names the type
and fix. Any recipe change clears the skips. Targets that are listed must
name the OS and architecture. Production entries keep explicit targets until each machine kind has accepted
output parity (MY-19, MY-51).

Before submitting, run `myce portability --entry NAME` for coverage and
`myce run --resolve --entry NAME` for current eligibility. Both read
`.mycelium/adapter.yaml` and check local variants before registration.
Pass `--adapter FILE` to either command for another file. Preview accepts
the same `--input DEST=PATH`, scheduling flags and trailing arguments as a run.
The queue receives arguments, input digests and lock data. Keep credentials
out of arguments and exclude `.config/myce/` from source and inputs.
Record any hard pin and its reason in [`placement`](jobs.md#placement).

### Probe a software capability instead of pinning a host

`needs.tools` checks that executables exist (and that `xcodebuild` and `xcrun`
work, on supporting workers). If the command uses only installed tools and
bundled scripts, omit the environment. For a library, SDK or rendering path,
give the variant a qualification check and a recorded baseline. A worker
where the check fails stays unqualified for that variant.

```yaml
entries:
  app-build:
    variants:
      - target: {os: darwin, arch: arm64, platform: cpu}
        needs: {tools: [xcodebuild, xcrun]}
        execution: {main: {command: [sh, '{extension}/build.sh']}}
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
useful job's status then names the check job and these fields. Fix, register a
new version, and resubmit with a new key.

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

`myce init` picks up `pixi.lock` (with `pixi.toml`) or `uv.lock` (with
`pyproject.toml`; Python version from `.python-version`, `requires-python` or
`--python 3.X`); `--lock` chooses when both exist. Repeat `--output` for files,
folders or quoted globs. It never overwrites an existing adapter and never
submits. See the [fresh-project journey](../skills/mycelium/setup-project.md#try-a-fresh-project-on-a-laptop).

## Completion notification

To submit a batch without inherited completion receivers, use
`myce run --id-only --entry NAME` or `myce run --id-only -- CMD` for each new
job. Keep the IDs and use one `myce wait --summary ID1 ID2 ...` for final
counts and failure details. Waiting and keyed replays preserve an existing
job's receiver binding.

To add a wake after acceptance, run `myce notify attach JOB_ID TARGET`.
Use the parent job and a completion receiver registered in its project.
An eligible finished job becomes due immediately. The retry window still
starts at finish. Repeating the command returns the same `delivery_id`,
preserves acknowledgements and leaves the job's submission key intact.
If a job was superseded, attach to the replacement job for its completion.
The queue refuses a different receiver once bound.

A project registers its receiver once, then submits with
`myce run --entry NAME --notify TARGET` (or `MYCE_NOTIFY`) and keeps the
returned job ID. The queue posts the terminal event and retries receiver
failures with the same `delivery_id`. See the
[T3 binding guide](../skills/mycelium/t3-binding.md). Fetch verified outputs
with `myce result JOB_ID --out DIR`.
An entry uses the adapter's project. For a one-off command, use
`myce run --project PROJECT -- CMD` to look up the receiver in its registered
project. Without `--project`, inline commands use `default`.
Use `--output NAME` to make a file available to
`myce result`. When you need to wait in the current shell, `myce run --wait`
or `myce run --out DIR` takes precedence over the inherited `MYCE_NOTIFY`.

```sh
myce notify set TARGET --project PROJECT < receiver-url-file
```

The URL is read from stdin and is a secret: the queue stores it in queue
state after validating its format and never returns, logs or renders it.
Registration makes no outbound request. Running the command again
with the same name updates the URL and clears the current retry delay for
outstanding notifications, which keep their original `delivery_id`. The v7 queue
requires the fleet bearer token for registration and attachment. It checks
the receiver against the job’s project when attaching.

Receivers must be HTTPS at a public address. The queue checks every delivery
when it connects, against the address DNS returned, and refuses
loopback, link-local (including cloud metadata), private, carrier-grade NAT
and other special-use ranges; it uses no proxy and follows no redirects. A
refused delivery fails with `receiver_destination_denied`. `myce dev` allows
loopback. To let projects use a receiver on a private network, the operator
starts the queue with `--notify-allow` (or `MYCE_NOTIFY_ALLOW`), a
comma-separated list of host names, addresses and CIDR ranges, for example
`--notify-allow 192.168.1.0/24,receiver.internal`. Plain HTTP carries the URL
and payload in cleartext, so it goes only to an allowed address that isn't
public; the check repeats on every delivery against the address
actually dialed, so an allowed name that later resolves to a public address
gets nothing. T3 scheduled-task webhooks use a public HTTPS relay and need no
allowance.

The queue retries a failed completion with backoff up to one hour between
attempts. Retries end when the receiver acknowledges the event or 72 hours
after the job finishes, whichever comes first. A shorter configured result
retention can end retries earlier. A missing registration is a delivery
failure. `myce status` and `myce health` report deliveries still owed after
a failed attempt.

Clients from before the queue webhook ran a local notifier executable from
`--notify PATH`. The queue still accepts their submissions and `/api/wait`
calls; it no longer offers the claim protocol, so such a client runs its
notifier itself after it sees the job finish, without queue deduplication or
placement-blocked alerts. Switch those projects to a registered receiver.

Receiver URLs are credentials. They live in the queue database's
`receivers` table. Every SQLite file the queue opens for
queue state (the database, its `-wal`, `-shm` and `-journal` files,
shared-queue replicas, and cutover and rollback staging) is owner-only; the
queue sets their mode to `0600` on open. At startup it sets the configured and
resolved database parent directories and the default `.uploads`, `.files` and
`.joining` roots to mode `0700`. It removes ACLs from these paths, including
Linux default ACLs that new state would inherit. If the queue cannot tighten
a path, the startup error identifies the path and its owner when known.
Backups and copies carry the same secrets
([backups](operations.md#queue-backup-restore-and-relocation)). In the
[shared queue](design-queue-consensus.md), protect every replica, Raft
log, migration journal and snapshot as a credential. Keep URLs out of
diagnostics and logs.

Before activation, verify that every member can apply receiver registrations
and both submission and completion delivery records. Compare registrations,
outstanding deliveries and retry state at the seal. Require the same formats
on join and rejoin. Route registration to the leader. Only the ready leader
dispatches committed obligations. A retry after handover uses the same
`delivery_id`.

## Queue health notification

`myce queue --health-notify EXECUTABLE` (or `MYCE_HEALTH_NOTIFY`) sends host
problems to an operator receiver with the same `--check` and stdin contract. The
queue refuses to start if the check fails. Each opening has a `delivery_id`;
its closing appends `/closed`; failures retry the same ID, so deduplicate.
`--health-storage-delay 5m` sets how long storage must be unavailable before
an alert. Status `health_alerts` lists open and recent problems. The hook gets
no fleet token.

## Write an extension

New integrations use adapter entries with `variants` ([MY-22](DECISIONS.md#my-22)).
An existing extension folder names its work by the extension's own name
(`extension:NAME`), with one native implementation per target, each qualified
against a recorded baseline before it gets real work. Each variant has its own
environment, command and check:

```yaml
name: example
version: '1'
purpose: Describe the useful work in one sentence.
variants:
  - target: {os: linux, arch: amd64, platform: cuda}
    environments:
      app: {backend: uv, python: '3.11', lock_file: gpu/requirements.txt}
    needs: {memory: auto}
    execution:
      main:
        environment: app
        command: ['{env.app.python}', '{extension}/existing_gpu_app.py']
    check: [sh, check.sh]
```

- Only regular files, small enough for the queue's memory; models and packages
  download in `setup` into `MYCE_EXTENSION_CACHE`, once per worker and version.
- Scripts get `MYCE_EXTENSION_DIR`, `MYCE_EXTENSION_CACHE`, `MYCE_DEVICE`,
  `MYCE_PLATFORM` and `MYCE_WORK`; argv expands `{extension}`, `{cache}`,
  `{work}`, `{env.NAME.python}` and `{assets.NAME}` without a shell.
- New registrations are sandboxed; `isolation: unsandboxed` needs a public
  `reason`.
- Editing files means a new version.

### Bundle a native baseline

Record inputs **and actual outputs** on hardware that runs the work natively,
with allowances from measured variation:

```yaml
baselines:
  extension:example:
    input: baseline/input.json
    output: baseline/native-output.json
    measure: numeric
    absolute: 0
    relative: 0
    native: Describe the native backend, software, model and precision.
    variation: Describe the repeated measurements supporting these allowances.
```

`exact` compares bytes. For `numeric`, both files must be nonempty JSON
arrays of equal length containing only numbers in the finite float64
range. A missing measurement such as `null` fails the check. Each decimal
must satisfy `|actual - expected| <= absolute + relative * |expected|`.
`platform_baselines.PLATFORM.KEY` records a different baseline per backend.
Never fabricate a baseline or widen an allowance to pass.

## Install and qualify

On the worker, with its queue running:

```sh
myce extension add ./extensions/example
myce extension check --gpu xpu --device 0 example@1     # --gpu cpu without --device for CPU
```

`add` registers the frozen folder (identical re-adds are no-ops). `check` runs
setup and the qualification check through the worker; `--timeout` (default 10
minutes) bounds each check's execution, and a check gets an hour to start. A
check that never started leaves the earlier result unchanged. On failure the
CLI prints the check log path; fix, bump the version, add and check again.

The check reads the baseline's `input` from the extension folder as
`MYCE_CHECK_INPUT` and writes `MYCE_CHECK_OUTPUT`. When a job's first attempt
on a machine runs the check, the check gets that job's models
(`MYCE_MODEL_*`) and environment but not its inputs (`MYCE_INPUT_*`). Its
verdict is reused for later jobs. On upgrade, the worker reruns an
unversioned pass at first use because the old receipt omitted which
comparison ran. Earlier failures still require an explicit recheck.
A check job submitted with
`extension_check` keeps its own declared inputs as check data.
`myce portability --extension NAME@VERSION` lists uncovered targets.

Jobs then name the extension, not a command:

```yaml
name: useful-work
project: demo
extension: example@1
args: [--input, input.json, --output, output.json]
inputs: {input.json: inputs/input.json}
outputs: {output.json: results}
```

Mycelium picks a qualified implementation and records its exact name, version and digest
on every attempt. Production widening needs output parity on each target.

## Move profiles to entries

Use an adapter entry under `entries:` in `.mycelium/adapter.yaml`
([MY-22](DECISIONS.md#my-22)). Move the profile's job fields into the entry,
put `project` at the top level, and put result checks under `checks.result`.
Use `myce run --entry ENTRY`, or `myce run --adapter FILE --entry ENTRY`
for generated entries. Run from the same working directory so relative paths
resolve as before.

Reconcile any uncertain submission with its original CLI and key first.
A converted entry has a new default key, and its intent will conflict with a
receipt for the original profile if you reuse its explicit key. Retain job
names and projects to carry the learned memory and history across.

`myce adapter convert --extension DIR --project PROJECT` turns an extension
folder into an entry. Conversion never overwrites a file, switches callers or
changes saved jobs.

## Debug a failed job

`myce status`, then `myce logs ID` (`--follow` for live output; any unique
prefix of at least 8 characters works). Common causes: editing files under a
frozen version, an unpaired lock, absolute input paths, fixed ports, a bare
`python3` instead of `{env.NAME.python}`, or changing a spec under an existing
key. Never weaken a check to get green.
