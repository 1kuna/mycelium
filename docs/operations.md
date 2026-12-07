# Operate Mycelium

- [Install the queue](#install-and-upgrade)
- [Add each other machine](#4-add-each-other-machine)
- [Upgrade the fleet](#rolling-fleet-upgrades)
- [Day-to-day controls](#day-to-day-controls)
- [Recover](#recover)

Run `myce` as the service's ordinary account. Keep the fleet credential
private. Use installed authority for operator commands.

## Install and upgrade

### 0. Ask the user

1. Which computer is the **hub**? Pick one that stays on, running Linux or an
   Apple Silicon Mac. It keeps the job list and can also run jobs.
2. Which other computers should join, and how can you reach each one (a terminal
   on it, SSH, or the user pasting commands)?
3. Where is the shared network drive (NAS) mounted on the hub for the queue
   installation below?

### Shared orchestration hosts

A machine running agents or interactive tools can also be a worker. Measure its
external-memory history and owner bursts, then use the [shared-host profile](#shared-interactive-hosts)
with positive CPU/RAM allowances. Keep ordinary fitting machines first; permit
light native CPU work inside the shared host's limits. Do not clear an existing
drain to make a setup appear ready. Hard CPU shares and pressure yielding require
the separate qualification described there.

### 1. Check prerequisites on every machine

- **OS:** Linux on x86-64 or ARM64, or macOS on Apple Silicon.
- **Network:** the same local network, with the hub reachable from the others.
- **Shared drive:** mount the NAS on the hub if using the installed queue below.
  Workers automatically use a matching mount when available. A worker without
  one can still join and take jobs that can run without it. For a worker that
  needs direct access to the drive, mount it through the OS and use `--nas PATH`
  if automatic discovery cannot select it.
- **GPU drivers already working:** for Nvidia, `nvidia-smi` lists the card. For
  Intel GPUs on Linux, the Level Zero/oneAPI runtime is installed. Apple GPUs
  need nothing. CPU-only machines are fine.
- **Native Python builds on Linux:** provide a C compiler for jobs that build
  C extensions at runtime. For jobs that use the distro Python, install the
  matching development headers (on Ubuntu and Debian, `python3-dev` for the
  distro's default `python3`). Mycelium's uv and requirements environments
  supply their own Python headers.
- **Hub only:** Git and Go 1.25.6 or newer (`go version`) to build `myce`.

### 2. Install the hub

On the hub, from a checkout of this repository:

```sh
go build -o myce ./cmd/myce
```

Find the hub's local network address (HUB_IP, for example from `ip -4 addr` or
`ipconfig getifaddr en0`). Then create the private fleet credential without
displaying it:

```sh
mkdir -p ~/.config/myce && umask 077
printf 'MYCE_TOKEN=%s\nMYCE_QUEUE=http://HUB_IP:7331\n' "$(openssl rand -hex 32)" \
  > ~/.config/myce/fleet.env
chmod 600 ~/.config/myce/fleet.env
```

Install the hub service, which listens on the local network, so other machines can reach it:

```sh
./myce install queue --listen HUB_IP:7331 --queue http://HUB_IP:7331 --nas NAS_PATH --dry-run
./myce install queue --listen HUB_IP:7331 --queue http://HUB_IP:7331 --nas NAS_PATH
```

Both install commands act on the local machine. The dry run checks prerequisites
and prints the installation plan. Install measures the rest: hardware, chassis,
the mounted NAS, and the credential in `~/.config/myce/fleet.env`. Afterwards,
`myce status` lists anything wrong with this machine's services as `health:`
lines. On Linux, if the installer reports `lingering_permission_required`, ask
the user to run `sudo loginctl enable-linger USER` once, then repeat the install.

Install takes only what it can't measure:

| Option | Why it is asked |
| --- | --- |
| `--queue URL` | The queue's address, when it moved or can't be discovered. |
| `--nas PATH` | The fleet NAS, when more than one share is mounted or none matches. |
| `--listen ADDR` (queue) | Which network sees the queue is your choice. Default `127.0.0.1:7331`. |
| `--file-store-bytes`, `--file-store-production-reserve` (queue) | How much disk job files get, and how much of it production keeps. |
| `--shared-authority`, `--shared-authority-password-file` (queue) | A shared-queue member's PostgreSQL authority and its password file. |
| `--file-store`, `--checkpoints` (queue) | The file store and checkpoint root a shared-queue cutover chose, which every member must use. |
| `--db` (queue) | The database a shared-queue rollback restored into. |
| `--environment-config` | Where you keep the environment catalog the queue and workers share. |
| `--instance NAME`, `--device SEL` (worker) | One Linux worker per card, and which card it owns. |
| `--reserve-host-memory-gb GB` (worker) | Host memory the owner keeps for itself. |
| `--personal` (worker) | The owner's own machine (MY-72). On a Mac the worker doesn't start at login; the menu bar app's switch starts it, and while it's on, the owner's own use doesn't freeze or move work. Install starts it once to prove it runs. |
| `--memory-gb GB` (worker) | Memory of a card that can't report it. |
| `--native-read-root`, `--native-exec-root` (worker) | Folders native jobs may read or run: a permission. |
| `--config PATH` | An existing installation outside the default place. |
| `--installed-release-manifest FILE` (worker) | Signed evidence recovery asks for when Linux hides the running binary. |

An existing installation keeps its saved settings; rerunning install upgrades it
in place. Settings an older installer saved as options, such as a cache size,
stay as saved and keep reaching the service.

### Retire shared-wait registrations

The current CLI uses `myce wait JOB_ID` and queue webhooks for completion.
When upgrading a client that used the retired shared-wait observer, let its
old waits finish or resume them with `myce wait` using the job IDs from their
receipts. After the old observer exits and the account has stopped using the
old CLI, run this once as that account, with the same cache location it used
before the upgrade. Linux uses an absolute `XDG_CACHE_HOME` when set and
`$HOME/.cache` otherwise. macOS uses `$HOME/Library/Caches`. The command
removes only old registrations and interrupted writes in the observer cache,
without opening them. Project receipts stay in place.

```sh
python3 - <<'PY'
from contextlib import ExitStack
import fcntl
import os
from pathlib import Path
import re
import sys

xdg_cache = os.environ.get("XDG_CACHE_HOME") if sys.platform != "darwin" else None
if xdg_cache:
    cache = Path(xdg_cache)
    if not cache.is_absolute():
        raise SystemExit("XDG_CACHE_HOME must be an absolute path.")
else:
    home = os.environ.get("HOME")
    if not home:
        raise SystemExit("HOME is required to locate the legacy observer cache.")
    cache = Path(home) / ("Library/Caches" if sys.platform == "darwin" else ".cache")
with ExitStack() as cleanup:
    try:
        # Clean lexically, as the retired Go filepath.Join did, before the OS resolves symlinks.
        root = os.open(os.path.normpath(cache / "myce/observers"), os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError:
        raise SystemExit(0)
    cleanup.callback(os.close, root)
    info = os.fstat(root)
    if info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise SystemExit("The legacy observer cache must be private and owned by this account.")

    for name in ("startup.lock", "observer.lock"):
        lock = os.open(name, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600, dir_fd=root)
        cleanup.callback(os.close, lock)
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("The old shared-wait observer or CLI is still active.") from None

    with os.scandir(root) as entries:
        for entry in entries:
            if re.fullmatch(r"[0-9a-f]{64}\.json|\.receipt-[0-9]+", entry.name) and entry.is_file(follow_symlinks=False):
                os.unlink(entry.name, dir_fd=root)
PY
```

### 3. Make the hub a worker too

```sh
./myce install worker --dry-run
./myce install worker
```

It uses the same fleet credential file, so there is nothing to pass.

### 4. Add each other machine

**Option A: one pasted line.** On the hub, or any machine that has joined, run:

```sh
./myce invite
```

It prints one line. Run that exact line in a terminal on the new machine. It
downloads `myce`, checks its size, checksum and reported version against the
approved signed release, and only then hands it a one-time ticket. It installs
the worker and waits until the hub sees it. Paste it as printed. A battery or laptop chassis enables personal-machine
mode, which lends when the machine is idle, plugged in and cool. A worker
without a NAS can take regular jobs and use the queue's file store. The line has a one-time ticket that expires after 15 minutes
(`--expires` allows up to 1h), and it never contains the fleet token.

`myce invite` needs an approved signed release
([publish and approve a release](#publish-and-approve-an-onboarding-release));
without one it refuses with `release_unavailable` rather than hand a ticket to
an unverified binary. It prints the queue address this machine uses. If that is
loopback (a local shared-queue member) or the new machine can't reach it, pass
`--queue HTTPS_JOINING_ORIGIN`. Pasting a new line on an enrolled machine
upgrades it in place to the approved release.

**Option B: without a signed release.** Copy a `myce` binary for the new
machine and the fleet credential file (`~/.config/myce/fleet.env`, mode
`0600`) to it by private means such as `scp`. Build the binary on that machine,
or cross-build it on the hub (for example `GOOS=linux GOARCH=amd64 go build -o
myce ./cmd/myce`; build a Mac binary on a Mac). Then run `./myce install worker
--dry-run` and `./myce install worker` there. To upgrade such a worker, run
`install worker` again from the new binary.

### 5. Verify

On the hub, with the credential loaded (`set -a; . ~/.config/myce/fleet.env; set +a`):

```sh
./myce status
```

Every machine should appear with its GPUs, CPU and memory. A machine reporting
`ready` takes work now. `polite_waiting` means it's waiting for its user to step
away, which is also a success. `disabled` or `drained` means someone paused it
(`myce host resume HOST` turns it back on). See [status fields](status.md).

### 6. Run a first job

```sh
./myce run -- echo hello
./myce run --gpu cuda -- nvidia-smi
```

The first command runs on any free machine and prints `hello`. The second needs
an Nvidia GPU. Use `--gpu xpu` for Intel or `--gpu metal` for Apple, with a
command that exists there. `run` waits and streams the output. Add `--detach` to
get a job ID instead, then use `myce wait ID` and `myce logs ID`.
Use `myce logs ID --after SEQ` to resume from a recorded sequence. For
verified inline outputs, put `--out DIR --output NAME` before the command's
`--` separator.

Use a supported client with plain `myce run`; installed older clients need an
explicit upgrade through the normal installer. See [jobs](jobs.md) for submit YAML.

### 7. Report back to the user

List each machine, its hardware and its state from `myce status`, plus the
output of the test jobs. Say where the credential file lives, but not its
contents. Mention anything you skipped or had to change. Point them to
[day-to-day controls](#day-to-day-controls) for upkeep.

## Publish and approve an onboarding release

Run the full Darwin and Linux gates once for the release batch. Build from the
exact committed candidate on the native signing Mac with Go, Python 3 and
Xcode command-line tools. Supply `MYCE_DEVELOPER_ID` through its private
environment.

```sh
python3 scripts/release-build.py fleet VERSION COMMIT OUTPUT
```

Use a fresh output directory. This builds Linux through the release profile,
downloads and verifies the accepted artifacts, builds and signs the Darwin
binary, and assembles the release. Keep the existing Linux job receipt if
assembly fails. Recover that job with `myce wait JOB_ID` and
`myce result JOB_ID --out OUTPUT`; the build script's `darwin` and `assemble`
subcommands let you resume without another Linux submission.

Pass `--signing-key PRIVATE_SIGNING_KEY` if the approved Ed25519 key is on the
signing Mac. If it lives on a separate trusted publisher, transfer the
assembled artifacts and independently retain the assembly receipt's SHA-256.
On that publisher, sign with:

```sh
myce release manifest --dir ASSEMBLED_DIR --version VERSION --commit COMMIT \
  --assembly-receipt ASSEMBLED_DIR/build-provenance.json \
  --assembly-sha256 TRUSTED_ASSEMBLY_RECEIPT_SHA256 --signing-key PRIVATE_SIGNING_KEY
```

The manifest command reads the assembly and signing key on the authorized
publisher. Keep signing keys there. Verify the signed manifest
with the independently provisioned public key before publishing:

```sh
myce release approve --verify-only --release-manifest ASSEMBLED_DIR/release.json \
  --release-key PUBLIC_PEM --release-url HTTPS_PUBLISHER_DIRECTORY
```

Serve the signed manifest and artifacts unchanged from an HTTPS directory
that serves downloads directly. For a private CA, pass its public certificate
with `--release-ca PUBLIC_CA_PEM` when verifying and approving.

On first setup, provision publisher trust locally on the queue host with
`--release-manifest RELEASE_JSON --release-key PUBLIC_PEM --release-url
HTTPS_PUBLISHER_DIRECTORY` on the normal queue command. Keep the existing
queue config and state. The same local route rotates the publisher key.
For subsequent releases, [advance the stored default](#advance-the-default-after-a-signed-update).

## Check queue activation

After restarting the installed queue or activating a queue configuration
change, run `myce status --json` against that queue. Confirm
`queue_runtime.state` is `fresh` and `queue_runtime.failure` is absent.
If you captured the session before a restart, verify the current
`queue_runtime.session` differs. For a config change without a restart, wait
for a proof whose `observed_at` follows activation. This read works outside
fleet upgrades. A pending, late, failed, unmanaged or missing row leaves
activation unverified. See [queue runtime status](status.md#queue-runtime).

## Advance the default after a signed update

Approve the published release with the queue's existing publisher public key.
On the queue host, use the installed configuration:

```sh
myce release approve --config QUEUE_CONFIG \
  --release-manifest RELEASE_JSON --release-key PUBLIC_PEM \
  --release-url HTTPS_PUBLISHER_DIRECTORY
```

Include `--release-ca PUBLIC_CA_PEM` for private publisher trust. If the queue
reports `release_publisher_key_unavailable`, provision trust through the
local queue startup route above. Approval sets the stored onboarding default.
It leaves running binaries in place. An identical retry is safe after a
lost response. Previously printed invites stay bound to their original
release, so generate new invites after approval.

## Rolling fleet upgrades

Use `myce fleet upgrade` for managed hosts. A full rollout first updates the
queue and verifies its health. The new queue accepts previous-release worker
check-ins and then updates workers one at a time. A worker on the queue host
follows the same order. Worker start proofs use the new queue's placement
policy. The rollout preserves running attempts through live takeover when
proved and defers normal worker replacement when takeover cannot be proved.
Check [failure codes and repairs](reference/fleet-upgrades.md#failure-codes-and-repairs)
for a stopped rollout.

### Upgrade the approved release

Before upgrading, approve the signed release and collect complete status
history using `myce status --history --json`.

```sh
myce fleet upgrade
myce fleet upgrade --release VERSION
myce fleet upgrade --host HOST
```

The command starts an operation. Read `myce status` for each host's phase,
wait, failure, or deferral. Use `myce status --history` for retained detail
as indented JSON or add `--json` for the queue's JSON response.
Compare worker sessions, release and service health,
preserved job IDs and attempts, accepted outputs, and retained history with
the before snapshot. Verify the installed consumer skill if the release
changed it.

The rollout can report `complete` with offline, drained or disabled workers
recorded as `deferred`. This includes selected workers whose instructions the
queue has yet to issue. Once the queue issues an instruction, it keeps the
replacement fenced until it verifies the outcome or stops for repair. A
deferred worker resumes the same rollout on a healthy check-in once admission
is enabled. Keep operator maintenance in place until its owner is ready to
lift it. An explicit new rollout supersedes the previous operation. For
deferrals that require a rerun, status gives the reason and the next step.
`--host` selects only the named worker service.

Use `--urgency critical` only when an authorized fix requires the interruption
fallback. A critical upgrade first tries live takeover. Restore only operator
maintenance you created.

### Close a stopped worker replacement

When a rollout stops in `worker_update` or `worker_health` and the worker
has been restored to its pre-update signed release, use the operation ID
from `myce status` and the publisher's signed manifest for the restored
release. Run the command on the recovered host as the worker service account,
with the installed worker config. If the restored binary predates
`fleet close`, run a CLI that supports it from a separate path.

```sh
myce fleet close --config WORKER_CONFIG --release-manifest SIGNED_MANIFEST.json OPERATION
```

Close holds the local update lock through the queue decision, after checking
the worker's installed binary and service-manager process. Let an active
update helper finish, and resolve any pending or unconfirmed restart before
trying again. The queue cross-checks the local process and binary with the
worker's current check-in.

The queue verifies the manifest against its configured publisher key. The
selected platform artifact must match the pre-update version and hash, the
running image, and the installed binary. The worker must report healthy
runtime proof observed after the rollout stopped. Any retained execution
must have exact adoption proof from the current session or have released
through ordinary completion and cleanup.

The receipt reports `state: closed` and retains the stopped phase and
failure. Closing releases the update's admission fence and any matching
upgrade-owned drain on the recovered host. If a memory rebase needs that
drain, the operator retains it for the rebase. The receipt and `myce status`
name any remaining whole-host exclusion, drain owner, and pending operator
memory rebase. Remove a whole-host exclusion via the owner API before
resuming host admission.
Existing attempts continue. Check `myce status` for the original attempt IDs
and the next eligible job's start.

If close is refused, check the operation ID, the publisher signature and
installed release, the current worker proof, and any pending releases in
`myce host status HOST`. Fix forward and rerun the upgrade for failures
outside worker replacement.

### Upgrading after request fields are removed

The current queue reads stored jobs from earlier releases with its persisted
state decoder. Values for fields removed from the request schema are ignored
there. HTTP request decoding remains strict, so removed fields receive the
generic unknown-field error. No field-specific migration step is required.

Run the adjacent-release compatibility check before the release, then follow
the ordinary rolling-upgrade order.

### Preserve accepted work evidence across a release

Compare complete `myce status --history --json` snapshots, or follow all
`jobs=all` pages. Compare accepted observation records, job and submission
identities, exact attempt custody, and output manifests. Default status omits
old terminal jobs.

### Verify the installed consumer skill

Read the queue's signed release version from `myce status --json`
(`queue_release.version`). On each account and machine that supplies the skill
to agents, use the verified binary for that release. Run
`myce skill status --json` and confirm each used copy reports `current` and
both version fields match the queue. Include custom skill directories when
checking and installing. Keep the output private because it contains paths.

If a managed copy is stale, verify the binary with
`myce version --expect-version VERSION`, run `myce skill install`, then
recheck. For an edited, unmanaged, newer or symlinked copy, inspect
`myce skill install --replace --dry-run` before an authorized replacement.

## Recover

- [Worker restart and queue reconnect](#foreground-and-service-control)
- [Missing worker runtime proof](#recover-a-worker-missing-fleet-runtime-proof)
- [Queue backup, restore and relocation](#queue-backup-restore-and-relocation)
- [Shared queue cutover and rollback](#shared-queue-cutover-and-rollback)
- [Attempt cleanup custody](#native-cleanup-custody)

## Foreground and service control

`myce join` runs a worker against the configured queue. `myce service --config
CONFIG` uses the installed settings. Stop through the owning service manager or
foreground interrupt. Ctrl-C drains through a responsive queue. If queue
contact times out during that drain, the foreground worker stops locally and
keeps unpublished attempt custody in its spool for the next worker start.
An unavailable queue cannot authorize a new payload.
`myce detect --config CONFIG` reports GPU inventory.

A worker using a joining file rediscovers the queue after consecutive check-in
connection failures. It keeps its running attempts and verifies the invitation's
certificate pin and credential before switching to a reachable member. The last
successful check-in address stays available alongside discovery at startup and
during reconnects. The original joining address still identifies local attempt
state. An explicit `myce join --queue` selects a fixed endpoint for that run.

## Remove a worker for good

Run `myce uninstall` on the worker. Use `--config CONFIG` to select a specific
installation. `--dry-run` previews the local removal without contacting the
queue. For a temporary departure, use `myce leave` and rejoin later. Leave closes
admission before prompting about any running job that cannot save.

Uninstall closes admission and uses the ordinary leave rules. Resumable work
requeues through the checkpoint and release fences. Non-resumable work finishes
on the worker by default. Add `--now` to stop it and requeue it from scratch.
Once the queue confirms release, uninstall stops and disables the service,
retires the worker, removes its installed credential copy, and moves its service
definition and role directory to recoverable Trash. The final worker on a host
also clears its host maintenance status. Shared credential files, external
data directories and NAS data stay in place.

Keep the queue reachable during removal. If the command stops partway through,
rerun it with the same installation config to finish. `myce uninstall --config
CONFIG` for a queue installation still stops its local service and archives its
role files. Follow the queue maintenance procedures before removing a queue.

## Recover a worker missing fleet runtime proof

Use the verified signed candidate and the worker's exact saved config. Run
`myce host drain HOST --wait` or preserve existing maintenance.
Confirm `myce host status HOST` shows a fresh worker and `quiescent: true`.
Keep admission closed throughout the install and coordinate with the owner of
any existing drain or rollout.

```sh
NEW_MYCE install worker --config WORKER_CONFIG --dry-run
NEW_MYCE install worker --config WORKER_CONFIG
```

The preview checks queue custody, the enrollment session, the managed process
and the installed executable. If Linux reports a private executable mapping,
the installer checks the saved slot against signed release evidence. If it
asks for a manifest, pass `--installed-release-manifest INSTALLED_RELEASE_JSON`
to both commands, using the publisher-signed manifest for the currently
installed release. The install takes the local update lock, repeats the checks
and handles stopping and starting the existing service. Check the replacement's fresh
session, service health and signed release hash before resuming only your own
drain.

## Queue backup, restore and relocation

Mycelium has one SQLite writer. Queue loss stops submissions, new starts,
acknowledged cancellation and queue-mediated routing. Running commands may
continue, subject to their inputs and external dependencies. Moving the queue
changes its failure domain; it does not provide automatic failover or replicated
availability. Keep the database on a local filesystem, not a network share.

Use the installer, service manager, a verified stopped-state backup and SQLite
integrity checking. There is no `myce backup` or `myce restore` command.
The database holds project receiver URLs and credential digests. Make every
backup or copy owner-only: run `sqlite3 .backup` and any copy under `umask
077`, check the result is mode `0600` in a `0700` directory, and treat
shared-queue replicas and the shared PostgreSQL database, its grants, its
backups and any statement or parameter logging as carrying the full URLs.
Rehearse on an isolated queue fixture before an authorized cutover. Measure disk
headroom, transfer and verification time, and restore/rejoin time for the actual
roots; derive downtime and recovery expectations from that rehearsal.

### Queue-only rollback to the previous release

[MY-42](DECISIONS.md#my-42) supports the current release and its immediate
predecessor. Before rolling back, verify the exact installed pair with the
[release compatibility checks](development.md#release-upgrade-compatibility).
The procedure uses the complete current state generation.

1. Stop the queue service and prevent its supervisor from restarting it. Verify
   the queue process is gone. Preserve the complete stopped generation described
   below. Keep worker spools, joining identity, file store and configured roots
   in place; workers can reconnect with their existing sessions and custody.
2. Start the exact previous queue binary with the preserved config and roots,
   using the existing installation's release-replacement procedure. Verify the
   expected job IDs, pending custody and worker reconnection before resuming
   submissions. This is an operator-directed queue rollback; it does not
   downgrade or restart workers. Normal restart grace and attempt fencing apply.

The adjacent-release check exercises both reopen directions. If a rollback
needs a backup, restore its database and referenced files as one generation.

After changing the running queue release in either direction,
[verify the installed consumer skill](#verify-the-installed-consumer-skill).

### Preserve one complete generation

Inventory the active configuration and every referenced root. Preserve privately:

- SQLite DB and any WAL/SHM companions, including job/key/attempt/custody history,
  learned curves, live policy, maintenance and release approvals. Paused jobs,
  their reason/expiry/revision and waiting qualification jobs are live state;
  preserve them with their original submission keys, inputs and queue age.
- Queue file store (`DB.files` by default), implicit `DB.uploads`, any configured
  upload spool, retained logs and other referenced roots. `QueueStateRoots` in
  `internal/myce/queue_roots.go` enumerates startup roots.
- Joining identity (`DB.joining` by default), certificate/private key, enrollment
  authority and existing credential. An identity change invalidates existing pins.
- Saved config, catalogs, policy/bootstrap files, publisher trust, credential
  references and service metadata. Record effective limits, retention and timeouts;
  persisted live policy must not be replaced with stale bootstrap YAML.

Shared checkpoints/models stay on their existing storage with relative
assignments. Configure destination-local mount roots and preserve worker spools
and identities in place. Across operating systems, preserve configuration meaning
and permissions; generate native service metadata rather than copying units.

### Consistent copy and restore

1. Pause producers and drain workers to exact settlement, including preparation,
   engines, pending releases, buffered results and uploads. Record maintenance
   created by this operation so unrelated drains/disables remain authoritative.
2. A pre-copy of large immutable payloads with rsync can reduce downtime. An
   online filesystem copy of the DB is not a SQLite-consistent backup. Python's
   backup sleep argument is not a bandwidth limit.
3. Record config/root hashes and authenticated history, policy/revision, curve
   and authority baselines. Stop and disable the source queue service; verify its
   process and listeners are gone and it cannot auto-restart. Never serve two
   queues with the same identity. If source fencing is uncertain, do not activate
   the destination.
4. Copy the stopped DB and companions together with the complete root set. Final
   sync must reconcile removals in an owned destination mirror, so pre-copy cannot
   resurrect reclaimed uploads. Keep an independent backup outside that mirror;
   never apply a destructive sync to the backup. Compare SHA-256 manifests,
   including non-default roots, and verify permissions/modes separately.
5. Run SQLite `PRAGMA integrity_check` on the local restored DB before activation.
   Do not vacuum as part of relocation. Restore all state before starting a fresh
   installation; never expose an empty DB or newly generated identity. Use the
   approved native release and the installer's dry-run with every preserved
   non-default setting. Confirm that the release can express custom roots and
   trust settings; resolve any gap before activation.

A SQLite online backup alone does not freeze referenced files or authority. A
complete online recovery scheme needs a consistent referenced-file snapshot too;
plain rsync of a live DB is insufficient.

### Preserve endpoint authority and verify cutover

Inventory direct endpoint configurations, environment overrides, explicit client
URLs and pinned joining files. Queue HTTP origin and joining TLS origin are
distinct; `--queue` is not a TLS listener flag. Preserve the certificate identity:
the pin is SHA-256 of certificate DER, not an SPKI pin. Discovery supplies
candidate addresses; the existing pin and credential authenticate them.

Point a worker at the moved queue with its saved config:

```sh
myce install worker --config WORKER_CONFIG --queue NEW_QUEUE_ORIGIN --dry-run
myce install worker --config WORKER_CONFIG --queue NEW_QUEUE_ORIGIN
```

If the installer reports `worker_unit_argv`, keep the incumbent unit and
reconcile the named settings with the saved worker configuration before
retrying. The installer refuses the rewrite before it publishes the new unit.

A pinned worker repairs its saved joining address with the saved certificate
pin, so pass the new HTTPS joining origin. Discovery can also locate the
preserved identity during a running worker's reconnect or on restart. A queue
with a new identity needs each worker removed (`myce uninstall`) and joined
again with a new line. Refresh saved CLI,
environment and consumer endpoints too; discovery does not retarget an already
running client on every check-in. Do not disable pin checking, hand-edit authority
JSON or reuse a spent bootstrap ticket to force migration.

Before reopening admission, verify the release, local/shared storage, listener,
TLS fingerprint and authenticated API. Compare original history/key samples,
curves, live policy/revision, release approvals and publisher trust. Account for
expected age-based retention. Verify each expected worker identity, fresh session,
devices, service health and exact cleanup custody, then release only maintenance
created for the move. Compare output count/quality and control-call latency under
matched workloads. Keep admission closed and repair forward if preservation fails.

Restart grace is not an endpoint migration or proof of release. Restoring an older
backup can lose accepted jobs, cancellations, keys, policy and custody; reconcile
exact attempts before resuming. Keep the verified recovery generation privately
under the recovery policy and remove only verified rebuildable staging. Keep the
source service disabled. A cold restore still requires positive source fencing;
backup age defines possible data loss, not a promise of seamless failover.

## Native cleanup custody

If an installed worker retains a finished native attempt after a transient process
inspection failure, its custody can prevent upgrading to the cleanup retry fix.
During an authorized maintenance window, stop its existing worker service through
the owning service manager. As the ordinary worker account, run a staged new binary
without replacing the installed binary:

```sh
NEW_MYCE resolve-native --state-dir WORKER_SPOOL --attempt-id ATTEMPT_ID
```

Use the exact local execution identity from the attempt custody record, not the job
ID. The command exclusively locks the offline spool and requires a matching saved
finished result. It independently checks every recorded process group, PID,
native sidecar and cgroup, then checks open handles under the exact
`job-files/JOB/ATTEMPT` scratch folder using a descriptor inventory, including
unlinked files, from `lsof` (included on macOS; install it separately on Linux).
A live or reused PID, unknown identity, missing custody,
failed inspection, open handle or unavailable inspector retains custody. It never
signals processes or accepts an operator assertion. The default 30-second
inspection budget bounds a stuck inspector; expiry retains custody. Increase
`--timeout` for a busy account after inspecting the failure. An incomplete
inventory, including warnings about unavailable mounts, must be repaired before
retrying; it cannot serve as proof of release.

Success only clears the exact result's pending release locally, preserving its
failure outcome, scratch, process evidence and other attempts. It does not contact
the queue, change maintenance or rerun the payload. Restart the unchanged installed
worker and require fresh queue maintenance status confirming release before
rerunning the normal upgrade. Preserve existing drain/disable ownership throughout.
No manual spool or database edits are needed.

<a id="shared-queue-cutover-and-rollback"></a>

## Shared queue cutover and rollback

The single SQLite queue stays authoritative until stage 3 of the
[shared-queue design](design-queue-beyond-one-host.md). Follow its
[cutover and rollback procedure](design-queue-beyond-one-host.md#shared-queue-cutover-and-rollback);
`myce queue --shared-authority DSN` starts a member of that authority.

## Other recovery procedures

- **NAS mount lost or slow:** see [NAS mounts](#nas-mounts).
- **Accelerator quarantined after driver faults:** a Linux worker reads the
  kernel journal (`journalctl -k`, or `/dev/kmsg`) as its own account and
  quarantines a card on an xe, i915 or NVIDIA Xid fault matched to its PCI
  address. Faults within a second of a job stopping count as teardown; three
  teardown incidents on one card within an hour also quarantine it. Status shows
  `device_fault_*` health, or `fault_monitor_error` when the journal is
  unreadable (add the account to `systemd-journal`). After the driver or card is
  repaired, confirm that work and cleanup have settled on the host before
  rebooting to clear the quarantine.
- **Wait interrupted:** use the job ID from the saved receipt to run
  `myce wait JOB_ID` again. Its stdout contains terminal job states, and
  `myce status JOB_ID --history` shows retained detail.
- **Fleet upgrade stopped:** [failure codes and repairs](reference/fleet-upgrades.md#failure-codes-and-repairs),
  then [close a restored worker replacement](#close-a-stopped-worker-replacement)
  or [rerun the upgrade](#rolling-fleet-upgrades).
- **Queue check-ins slow under disk load:** keep the queue database on its own
  local disk. To cap detached job writes, set
  `IOWriteBandwidthMax` on the worker's jobs slice with
  `systemctl --user set-property --runtime`.
- **Shared host under owner pressure:** expected; see
  [shared interactive hosts](#shared-interactive-hosts).
- **File store full:** see [file store](#file-store).
- If `myce host status HOST` reports a stale `kvm`, `render` or `video` group,
  wait until the host is idle, then restart the user service manager itself or
  reboot the host. The worker inherits its groups from the user service manager.
  Check host status again after the worker reconnects to confirm the finding
  cleared.
- **Profile a slow queue:** start it with `--debug-listen 127.0.0.1:7332`
  (loopback only, off by default, unauthenticated) and fetch
  `/debug/pprof/profile` or `/debug/pprof/heap` through an SSH tunnel. The
  debug listener omits the process command line. Keep profiles private.

## Day-to-day controls

`myce status JOB_ID` prints the current state, reason and next action on
one line. Use `myce status JOB_ID --history` for attempt, cancellation and
recovery evidence.

Every command takes installed authority, or `--config QUEUE_CONFIG` on the
queue host. Status shows the result of each.

### Hosts and devices

```sh
myce host status HOST [--wait] [--history]
myce host drain HOST [--wait] [--timeout 30s]     # finish running work, take no more
myce host disable HOST [--stop] [--wait]          # take no more; --stop requeues running work
myce host resume HOST                             # undo drain or disable
myce host placement HOST --last-resort=true|false # use only when nothing else fits
myce host role HOST --role node|services|interactive
myce host device disable HOST DEVICE --reason TEXT
myce host device enable HOST DEVICE
```

Production waits when its eligible hosts are disabled. Explicit start and
give-up deadlines still apply. Resume only maintenance you created. Host status shows current health, release,
room, attempts and holds. Use `--history` to diagnose a fault with retained
device evidence or worker telemetry. The previous queue returns its full
report until upgraded. With `--wait`, host maintenance reports
whether the queue has confirmed that the host is quiescent. A timeout leaves
custody as recorded by the queue.

### Whole-machine validation

To requalify one card after a release, submit the validation job with a
device pin and `exclusive: device`:

```yaml
advanced:
  exclusive: device
  pin: {device: DEVICE, reason: "architecture: requalify this card after the release"}
```

It starts on that card once nothing else holds it, and nothing joins it while
it runs; the host's other cards and CPU keep working. A check that needs the
whole host uses `myce extension check --reserve` until whole-host exclusivity
arrives with the placement rewrite (single-path item 4). `myce reserve` and
the reservation routes were removed and now receive the generic unknown-route error. A reservation opened
before the upgrade, or by `myce extension check --reserve`, shows as a
`reservation_active` hold in `myce status` and ends with its job; cancel the
job to end it early.

### Project policy

Project weights, file retention and production holds live in the queue's live
policy:

```sh
myce policy get --yaml --config QUEUE_CONFIG > policy.yaml
# edit, then use the exported revision
myce policy set policy.yaml --if-revision N --config QUEUE_CONFIG
```

```yaml
projects:
  example:
    weight: 1
    file_retention: 72h   # finished jobs release files after 3 days
```

### File store

The queue's file store defaults to 100 GiB. Change its size, and protect part
of it for production work, with byte counts:

```sh
myce install queue --config QUEUE_CONFIG --file-store-bytes 214748364800 \
  --file-store-production-reserve 17179869184 --dry-run   # then without --dry-run
```

Use `myce env list` and `myce env get NAME` to inspect the environment
catalog. Inspect checkpoint evidence with `myce status JOB_ID --history`.

Submission resolves the selected entry to a job spec, then archives
its selected source. Use `myce run --class CLASS -- COMMAND` to set a job
class for an inline command. Use
`myce init` for new entries. Use `myce dev --workers N` to vary worker count in a disposable queue
with one fake GPU per worker. `myce extension init FOLDER` scaffolds an
version 1 extension for the local OS and architecture. Use `--name` and
`--gpu` to set its name and backend, then edit the command, check and outputs
in `extension.yaml`. Run `myce extension check` on the target worker to
qualify it.

### Retired resident model cache

The installed single queue's file sweep also trims retired, single-file model
entries in its colocated installed worker's local cache. It verifies each
digest and serializes unlink with accepting new queue references. This runs
above the disk floor and preserves bundles and unrecognized files. Caches on
remote workers and shared-queue members are left in place. Check the worker's
disk inventory for the free-space change and confirm a fresh check-in.

Model snapshot admission and worker cache trim reclaim entries without job
references. Running, queued and paused jobs (including released resumable
jobs) keep their snapshots, as do local readers, builders and attempt pins.
When a snapshot blocks admission, the refusal records its key and referencing
job IDs.

### Shared interactive hosts

A machine people also use can lend spare capacity. Read its external-memory
history in [status](status.md) and measure the extra RAM a representative owner
burst needs. Drain the host with `myce host drain HOST --wait`. Set the CPU and
memory allowances through the owner API at `POST /api/hosts/HOST/maintenance`
with `action: budget`, `cpu_budget_cores`, and `memory_budget_gb`. Then apply
the measured reserve and resume the host:

```sh
myce host profile HOST --shared=true --interactive-reserve-gb BURST_GIB
myce host resume HOST
```

The profile makes the host last-resort. When the owner's memory or CPU
pressure rises, the queue stops new work there and moves running jobs, which
resume elsewhere and return after a quiet period. Missing pressure samples
withhold new work; status `shared_host_reason` says why. `--shared=false`
removes the profile.

### Network and discovery

Workers find the queue by mDNS (`_mycelium._tcp.local.`, UDP 5353) and
authenticate it by the certificate pin in their invitation; the advertisement
carries no names or token. On Linux, discovery uses a running Avahi daemon's
tools; macOS uses `dns-sd`. Where multicast is blocked (other subnets, guest
networks, WSL2 NAT), pass a reachable HTTPS origin with
`myce invite --queue HTTPS_ORIGIN` or `myce join --queue HTTPS_ORIGIN`. Start
the queue with a fixed `--discovery-listen ADDRESS:PORT` so the saved address
survives restarts. Workers save the last working address. On macOS, a
launch agent may need Mycelium allowed under System Settings > Privacy &
Security > Local Network; the worker log says so, and rerunning the install
waits again. Don't disable firewalls to fix discovery.

### NAS mounts

The OS owns NAS mounts; Mycelium only probes them and holds work that needs a
missing mount. When a mount comes back, held work starts without restarting
anything.

- **Linux CIFS:** mount with `_netdev,nofail,x-systemd.automount,x-systemd.mount-timeout=30s`
  and keep `soft`. Add [deploy/checkpoint-mount-start-limit.conf](../deploy/checkpoint-mount-start-limit.conf)
  as a drop-in on the **mount** unit (`systemctl edit MOUNT.mount`) so repeated
  failures can't leave the automount in `mount-start-limit-hit`. If one is
  already failed, `systemctl reset-failed` the mount and automount units and
  start the automount; don't restart the worker or queue.
- **macOS SMB:** install the [remount helper](../deploy/macos-nas-remount.md).

Keep job writes on local disk and let declared outputs and checkpoints reach
the NAS asynchronously ([files](files.md)).

### Optional host additions

- [Read-only GPU telemetry broker](../deploy/gpu-telemetry/README.md) for
  Intel GPU memory readings that need root.
- [xe preemption timeout](../deploy/xe-preempt-timeout/README.md).

### Daily transfer telemetry

Queue records live beside the local database in `<database>.transfer-telemetry/`.
Worker records live in `transfer-telemetry/` inside the worker state directory.
Copy the dated JSONL files into one subdirectory per machine, including earlier
days for cache history and the following day for writes that crossed midnight.
From the source checkout run `python3 scripts/transfer-day.py YYYY-MM-DD collected/`.

The report assigns application payload bytes to the UTC day of observation.
`fleet_payload_bytes` counts the queue side of HTTP plus separate peer, NAS and
upstream legs. Worker HTTP rows show the worker side of the same exchange.
Cache hits show bytes avoided. Refetches are miss bytes for an entry observed
ready on that machine within the preceding seven days. Groups with an unknown
or ambiguous blob purpose retain the blob or attempt-file label. Package-cache
growth is a proxy for installer downloads, outside the payload total. Transport
overhead and traffic from job commands are outside the measurement.

The peak counts overlapping observed writes of files at least 64 MiB by opaque
configured destination ID. It depends on synchronized host clocks and records
from every writer. Each local ledger retains nine UTC dates and caps each file
at 64 MiB. Saturation, write failures and abrupt process exits can lose samples.
