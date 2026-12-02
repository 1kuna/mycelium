# Author reusable project work

Describe a project's work once, in `.mycelium/adapter.yaml`, then run any entry
with `myce run --entry NAME`.

| Need | Use |
| --- | --- |
| One installed command | `myce run -- CMD` |
| Reusable project work | `myce init`, then `myce run --entry NAME --wait --out DIR` |
| A spec built in code | `myce submit job.yaml` or Python `client.submit(spec)` ([jobs](jobs.md)) |
| A retired profile | [Move it to an entry](#move-profiles-to-entries) |
| Native software with a recipe per backend (CUDA, XPU, Metal, CPU) | An entry with [variants](#entries-with-variants) |
| A retired extension | [Move it to an entry](#move-extensions-to-entries) |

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
restriction in `advanced.requirement_reasons`.

### Probe a software capability instead of pinning a host

`needs.tools` checks that executables exist (and that `xcodebuild` and `xcrun`
work, on supporting workers); machines without them are skipped. For anything
deeper, such as a library, SDK or rendering path, let the entry's own first
run on that machine type fail fast: the [coverage finding](#entries-without-targets)
then keeps the entry off that type until its recipe changes.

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

## Entries with variants

An entry with `variants` carries one complete recipe per backend: its exact
target, environments, resource needs, command (with optional sidecars) and
optional `setup`. The queue runs the variant whose target matches a machine,
so the same entry runs on CUDA, XPU, Metal or CPU machines with no other
change ([MY-22](DECISIONS.md#my-22), [MY-27](DECISIONS.md#my-27)).

```yaml
project: example
entries:
  render:
    source: {directory: tools/render}
    inputs: {input.json: data/input.json}
    outputs: {result.json: results}
    variants:
      - target: {os: linux, arch: amd64, platform: cuda}
        environments:
          app: {backend: uv, python: '3.12', lock_file: env/cuda/requirements.txt}
        needs: {cpu_cores: 2, memory: auto}
        setup: ['{env.app.python}', '{source}/fetch_model.py', '{cache}']
        execution:
          main:
            command: ['{env.app.python}', '{source}/run.py', input.json, result.json]
            environment: app
            env: {MODEL_DIR: '{cache}/model'}
      - target: {os: darwin, arch: arm64, platform: metal}
        environments:
          app: {backend: uv, python: '3.12', lock_file: env/metal/requirements.txt}
        needs: {cpu_cores: 2, memory: auto}
        execution:
          main:
            command: ['{env.app.python}', '{source}/run.py', input.json, result.json]
            environment: app
```

- The source travels as job files, like any entry. `{source}` is its folder in
  the attempt; `{env.NAME.python}` and `{env.NAME.root}` name a prepared
  environment; `{cache}` is a per-machine folder that keeps its contents
  between runs of the same source.
- Each environment's lock file lives in the source. Machines build it once and
  reuse it; production preparation takes a core ahead of lower tiers.
- `setup` runs once per machine, source and environment, before the first
  command, with `{cache}` writable. Use it for downloads and one-time installs.
- Commands get `MYCE_SOURCE_DIR`, `MYCE_CACHE_DIR`, `MYCE_DEVICE`,
  `MYCE_PLATFORM` and `MYCE_WORK` (`extension:NAME`). Arguments after `--` are
  appended to the main command; `checks.result` wraps it as for plain entries.
- A variant entry runs sandboxed unless it declares `isolation: unsandboxed`
  with a `reason` ([native isolation](native-isolation.md)).
- A variant's `reference: {input_shape, unit, units}` names the work its
  `workload` declarations measure, so learned memory and duration compare
  like with like.

## Production on a new machine kind

Production runs where the project has approved the machine kind for the
entry's work, `extension:NAME` (MY-19, MY-51). Run the entry as an experiment
on a machine of the new kind, compare its outputs with your reference, then
approve that kind:

```sh
myce run --entry render --class experiment --wait --out check-output
# compare check-output with the reference by your project's criteria
myce parity add --project example --work extension:render --evidence JOB_ID
myce parity list --project example
```

With an approval list, production runs only on the listed kinds and status
shows `production_parity_kind` elsewhere. An entry with more than one variant
needs an approval before production runs on any kind (`production_parity`).
An entry with one variant and no list runs where that variant matches.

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

Conversion never overwrites a file, switches callers or changes saved jobs.

## Move extensions to entries

Extensions are retired ([MY-69](DECISIONS.md#my-69)). For one release they
keep working where they can translate:

- `myce extension add DIR` (and a previous release's CLI) still registers a
  version whose variants name exact OS/arch/platform targets. The answer
  carries the `extension_deprecated` finding and the convert command.
- A job that names a registered version (`extension: NAME@VERSION`, or the
  Python client's `run`) runs as the entry job that registration describes,
  keeping its environments, setup cache, learned memory and production
  approvals. Its `setup` runs once more on each machine after the upgrade.
  While the fleet upgrades, a worker still on the previous release keeps
  running the registrations it has already qualified.
- Refused with `extension_retired` and the convert command: a registration
  without exact variants or with `assets`, any `kind`, `program` or
  `extension_check` selector, and `myce extension check|list|init`. Production
  parity replaces per-machine checks: drop `extension check` from release
  scripts.

Convert each extension once, from the project root:

1. Convert the folder. The first command prints the plan, the second writes
   it:

   ```sh
   myce adapter convert --extension path/to/extension --project PROJECT --out .mycelium/converted.yaml
   myce adapter convert --extension path/to/extension --project PROJECT --out .mycelium/converted.yaml --apply
   ```

   The entry key is the extension's name, so its work identity stays
   `extension:NAME` and existing production approvals keep applying.
   Variants, environments, setup, isolation and outputs carry over; `{extension}`
   becomes `{source}`; `check`, `baselines` and `quality` are dropped, since
   production parity replaces per-machine qualification. A legacy extension
   without variants needs `--target OS/ARCH/PLATFORM` for each backend.
2. Move the entry under `entries:` in `.mycelium/adapter.yaml` and delete
   `converted.yaml`. Keep the extension folder as the entry's `source`, or move
   it and update `source.directory`.
3. Replace each caller:

   | Before | After |
   | --- | --- |
   | `myce extension add DIR` then a job with `extension: NAME@VERSION` | `myce run --entry NAME` (new source versions need no registration) |
   | Python `client.run("NAME@VERSION", inputs=..., ...)` | Python `client.run_entry("NAME", ...)` |
   | `myce extension check` | an experiment run, then `myce parity add` ([parity](#production-on-a-new-machine-kind)) |
   | job `inputs`, `args`, `workload`, `fan_out` | the same fields on the entry or its caller |

4. Check `myce parity list --project PROJECT` still shows the
   `extension:NAME` kinds production needs, then run one experiment through the
   entry on each production kind before the next production window.

A converted entry's source digest is new, so its learned memory starts from
its first runs, as a new extension version always did. Queued and running jobs
are not affected.

## Debug a failed job

`myce status`, then `myce logs ID` (`--follow` for live output; any unique
prefix of at least 8 characters works). Common causes: an
unpaired lock, absolute input paths, fixed ports, a bare
`python3` instead of `{env.NAME.python}`, or changing a spec under an existing
key. Never weaken a check to get green.
