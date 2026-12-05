# Author reusable project work

Describe a project's work once, in `.mycelium/adapter.yaml`, then run any entry
with `myce run --entry NAME`.

| Need | Use |
| --- | --- |
| One installed command | `myce run -- CMD` |
| Reusable project work | `myce init`, then `myce run --entry NAME --wait --out DIR` |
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
queue sets their mode to `0600` on open. At startup it sets the configured and
resolved database parent directories and the default `.uploads`, `.files` and
`.joining` roots to mode `0700`. It removes ACLs from these paths, including
Linux default ACLs that new state would inherit. If the queue cannot tighten
a path, the startup error identifies the path and its owner when known.
Backups and copies carry the same secrets
([backups](operations.md#queue-backup-restore-and-relocation)). In a shared
queue the full URL travels in the PostgreSQL change and snapshot payloads, so
restrict grants on that database, treat its backups as credentials, and keep
statement and parameter logging off for the queue's role.

Keep shared receiver registration disabled during a rollout from members
that predate receiver registration. Once every member and any rollback
binary understands the `notify_receivers` row, enable it on the PostgreSQL
authority database and restart the members so their connections pick it up.

```sql
ALTER DATABASE myce_queue SET myce.notify_receivers TO 'on';
```

Use the authority's actual database name. Enable the setting before cutover
if the single queue already has registered receivers. Once receiver rows
are committed, shared members must support them to join or catch up.

## Queue health notification

`myce queue --health-notify EXECUTABLE` (or `MYCE_HEALTH_NOTIFY`) sends host
problems to an operator receiver with the same `--check` and stdin contract. The
queue refuses to start if the check fails. Each opening has a `delivery_id`;
its closing appends `/closed`; failures retry the same ID, so deduplicate.
`--health-storage-delay 5m` sets how long storage must be unavailable before
an alert. Status `health_alerts` lists open and recent problems. The hook gets
no fleet token.

## Write an extension

An extension teaches Mycelium a **kind of work** or **program type** with one
native implementation per target, each qualified against a recorded baseline
before it gets real work. `myce extension init FOLDER` writes a version 1
skeleton for the local OS and architecture. Use `--name` and `--gpu` to set
its name and backend. Edit the generated `extension.yaml` to describe the
app's command, check and outputs.

```yaml
name: example
version: '1'
purpose: Describe the useful work in one sentence.
platforms: [metal, cuda, xpu]
kinds: [example-work]
memory_gb: 2
host_memory_gb: 1
setup: [python3, setup.py]
run: [python3, '{extension}/run.py']
check: [python3, check.py]
notes: |
  Prerequisites, model identity and limitations.
```

Or compose per-target variants, each with its own environment, command and
check:

```yaml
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
  kind:example-work:
    input: baseline/input.json
    output: baseline/native-output.json
    measure: numeric
    absolute: 0
    relative: 0
    native: Describe the native backend, software, model and precision.
    variation: Describe the repeated measurements supporting these allowances.
```

`platform_baselines.PLATFORM.KEY` records a different baseline per backend.
Never fabricate a baseline or widen an allowance to pass.

## Install and qualify

On the worker, with its queue running:

```sh
myce extension add ./extensions/example
myce extension check --gpu xpu --device 0 example@1     # --gpu cpu without --device for CPU
myce extension list --gpu xpu --device 0
```

`add` registers the frozen folder (identical re-adds are no-ops). `check` runs
setup and the qualification check through the worker; `--timeout` (default 10
minutes) bounds each check's execution, and a check gets an hour to start. A
check that never started leaves the earlier result unchanged. On failure the
CLI prints the check log path; fix, bump the version, add and check again.
`myce portability --extension NAME@VERSION` lists uncovered targets.

Jobs then name the work, not a command:

```yaml
name: useful-work
project: demo
kind: example-work
args: [--input, input.json, --output, output.json]
inputs: {input.json: inputs/input.json}
outputs: {output.json: results}
```

(or `program: {type: pytorch-script, file: train.py, args: [...]}`). Mycelium
picks a qualified implementation and records its exact name, version and digest
on every attempt. Production widening needs output parity on each target.

## Move profiles to entries

Profiles (`.mycelium/profiles/NAME.yaml`, `myce run --profile`) are retired
([MY-22](DECISIONS.md#my-22)); `myce run --profile` now refuses with exit 64.
Each project still holding profiles makes this one change, from the project
root:

1. First, with the old CLI and the original profile, rerun any submission
   whose outcome you don't know (`submission unconfirmed` or
   `input_import_failed`) with its original key until it returns a job.
   Conversion changes the default key, and reusing an old key from the same
   checkout refuses with `submission_key_conflict` (exit 65), because the
   local receipt holds the profile's intent.
2. Convert every profile into one new file. The first command prints the
   plan, the second writes it:

   ```sh
   myce adapter convert --profile .mycelium/profiles/a.yaml --profile .mycelium/profiles/b.yaml \
     --out .mycelium/converted.yaml
   myce adapter convert --profile .mycelium/profiles/a.yaml --profile .mycelium/profiles/b.yaml \
     --out .mycelium/converted.yaml --apply
   ```

   Every field carries over, targets included, so each job places as it
   did. Remove targets afterwards only where the job really runs anywhere
   ([MY-26](DECISIONS.md#my-26)).
3. Move the converted entries under `entries:` in `.mycelium/adapter.yaml`,
   skipping any entry that file already has, then delete `converted.yaml` and
   `.mycelium/profiles/`.
4. Replace each caller:

   | Before | After |
   | --- | --- |
   | `myce run --profile NAME ARGS` | `myce run --entry ENTRY ARGS` |
   | `myce spec check --resolve .mycelium/profiles/NAME.yaml` | `myce spec check --resolve --entry ENTRY .mycelium/adapter.yaml` |
   | `profile_*` refusal codes | `entry_*` (same meaning) |

   `ENTRY` is the profile's `name:` lowercased. The conversion prints each
   one. Arguments after `--`, `--input`, `--key`, `--class`, `--deadline`,
   `--supersedes`, `--wait` and `--out` work the same.

Job names and projects are unchanged, so learned memory and history carry
over. After the switch, use new keys: a converted entry gets a new default
key, and an old explicit `--key` refuses as in step 1. Queued and running jobs
are not affected.

**Generated profiles.** A tool that writes a profile file per run (YAML or
JSON, anywhere on disk) and submits it with `myce run --profile FILE` should
write an adapter file instead. Use the same fields, with `project` at the
top, the job under `entries: {KEY: ...}`, and `check` renamed to
`checks: {result: [...]}`. Submit it with `myce run --adapter FILE --entry KEY`
from the same working directory as before, since relative paths resolve
from there. Until the tool changes, `myce adapter convert --profile FILE --out
FILE.adapter.yaml --apply` converts one generated file the same way.

`myce adapter convert --extension DIR` turns an extension folder into an
entry the same way. Extension-only conversion needs `--project`. Conversion
never overwrites a file, switches callers or changes saved jobs.

## Debug a failed job

`myce status`, then `myce logs ID` (`--follow` for live output; any unique
prefix of at least 8 characters works). Common causes: editing files under a
frozen version, an unpaired lock, absolute input paths, fixed ports, a bare
`python3` instead of `{env.NAME.python}`, or changing a spec under an existing
key. Never weaken a check to get green.
