# Operate Mycelium

This is the current runbook: set up, install and upgrade, maintain, back up and
recover. Explanations, field semantics and tuning live in
[reference pages](reference/README.md); finished one-time migrations live in the
[migration archive](reference/migrations.md).

Workers can join without a NAS and run jobs that use local or queue-managed files.
See [start here](START-HERE.md)
and [files](files.md). No installer mounts storage, changes drivers or opens firewalls.
Agent skill/harness installation lives [beside the skill](../skills/mycelium/setup-project.md).

| Task | Procedure | Reference |
| --- | --- | --- |
| Set up a new fleet | [steps 0–7](#0-ask-the-user) | [onboarding](reference/onboarding.md), [NAS mounts](reference/nas-mounts.md) |
| Install, reinstall or upgrade one service | [install and upgrade](#install-and-upgrade) | [installer transactions](reference/install.md) |
| Replace pre-v3 state | [archive old state](#archive-old-state-and-install-fresh) | [migration archive](reference/migrations.md) |
| Build, sign and approve a release | [publish](#publish-and-approve-an-onboarding-release), [advance the default](#advance-the-default-after-a-signed-update) | [invite and upgrade machines](reference/onboarding.md#invite-and-upgrade-machines) |
| Upgrade the whole fleet | [rolling fleet upgrades](#rolling-fleet-upgrades), [preserve accepted work evidence](#preserve-accepted-work-evidence-across-a-release) | [fleet upgrade internals and failure codes](reference/fleet-upgrades.md) |
| Upgrade one worker without draining it | [upgrade one worker](#upgrade-one-worker) | [fleet upgrade internals and failure codes](reference/fleet-upgrades.md) |
| Drain, disable, exclude or budget a host or device | [queue maintenance](#queue-maintenance) | [maintenance semantics](reference/queue-maintenance.md), [host capacity](reference/host-capacity.md) |
| Qualify an extension or reserve hardware | [extension check](#check-an-installed-workers-extension), [reservations](#reserve-a-host-or-its-devices-for-an-existing-validation-job) | [reservation semantics](reference/queue-maintenance.md#validation-reservation-semantics) |
| Change project or host policy | [live project policy](#change-live-project-policy) | [scheduling](scheduling.md) |
| Back up, move or compact the queue | [backup and relocation](#queue-backup-restore-and-relocation), [history retention](#queue-history-retention) | [queue disk I/O](reference/queue-io.md) |
| Inspect health and recover | [monitoring](#monitoring-and-failures), [cleanup custody](#native-cleanup-custody), [other recovery](#other-recovery-procedures) | [status fields](status.md) |
| Files, caches and retention | — | [file store](reference/file-store.md), [worker caches](reference/worker-caches.md) |
| Models and measurement | — | [models](reference/models.md), [services](services.md) |
| Daily-use, shared and Windows/WSL2 hosts | — | [shared and polite hosts](reference/shared-and-polite-hosts.md) |
| Native sandbox and isolation | — | [native execution](reference/native-execution.md), [isolation limits](native-isolation.md) |

[Native qualification](development.md#native-acceptance-checklist) and
[isolation limits](native-isolation.md) distinguish readiness from enforcement.

You are a coding agent setting up Mycelium on a user's own computers. Follow
these steps in order. Commands are written for a POSIX shell. Text in CAPITALS
is a placeholder that you fill in. If a flag here is rejected, run
`myce COMMAND --help`, use the closest current option, and tell the user what
differed. Use the supported client version for these commands.

## Rules

- Run every `myce` command as the user's ordinary account. Never run `myce` with
  `sudo` or as root, because it refuses to start that way.
- The fleet token is a password for the whole cluster. Never print, echo, log,
  paste into chat or commit it, and never put it on a command line. Keep the
  files that hold it at mode `0600`.
- Run every `install` with `--dry-run` first, show the user the plan, then run
  it for real.
- Don't install drivers, mount drives, change firewalls or touch machines the
  user didn't name without asking first.
- Only the user's own trusted commands should run on the cluster. Plain native
  jobs retain the v1 unsandboxed default; new adapters/extensions default to the
  native sandbox. See [isolation](native-isolation.md) for exceptions and limits.

## Linux core routing for ephemeral attempts

Ephemeral execution needs qualified Linux PID/mount namespaces and either a
file `kernel.core_pattern` (the helper sets both core limits to zero) or the
Mycelium router below. A pipe to apport, systemd-coredump or a router without
the required suppression protocol is refused. The worker
checks the exact pattern, root ownership/write permissions and the suppression
protocol at inventory and launch. A worker that launches into detached
`myce-attempt-*.scope` units checks its configured job slice before advertising
the capability. Each custodian checks its actual scope before staging inputs.
The router derives that slice from the worker service's cgroup and reads the
scope's exact `custodian-*.state.json` in the worker state directory. Install a
router that supports this layout before enabling ephemeral work on a detached
worker. `core_pipe_limit` must be nonzero so Linux keeps the dumping process's
`/proc` entries available until routing finishes.

There is no crash-router option in `myce install`. This is a separate,
privileged operator action using `/usr/local/libexec/myce-core-router` and
`myce-crash-router.service`. It changes **host-wide** routing. The service runs
after apport and sysctl startup; it refuses to replace a pattern another owner
changed. Non-Mycelium crashes still exec the saved apport handler with original
arguments, stdin and pidfd. Ordinary identified attempts retain bounded private
core capture and 72-hour expiry. Missing/corrupt config, unreadable membership
or unmatched attempt custody discard unread rather than forward private memory.
Ephemeral streams are closed before capture, expiration, locks or store-file
creation; only PID, signal, time and cgroup/attempt identity reach the journal.

Before changing routing, inspect `myce host status HOST`. Preserve existing
maintenance policy; otherwise take `myce host drain HOST --wait` and retain
ownership of that drain. Confirm quiescence and no pending ephemeral custody.
Use a release containing this router and worker code, and run these commands
on the Linux worker from its verified source checkout. Substitute the actual
user service and canonical worker state directory (not a payload directory):

```sh
WORKER_UNIT=myce-worker.service
WORKER_STATE=ABSOLUTE_WORKER_STATE_DIRECTORY
WORKER_CGROUP=$(systemctl --user show "$WORKER_UNIT" -p ControlGroup --value)
test -n "$WORKER_CGROUP"
cat /proc/sys/kernel/core_pattern
cat /proc/sys/kernel/core_pipe_limit
sudo install -d -m 0755 /usr/local/libexec
sudo install -d -m 0700 /var/lib/myce-crash /var/lib/myce-crash/keep
# Back up existing operator files before replacing them; retain these for undo.
sudo cp -an /etc/myce-crash.json /etc/myce-crash.json.before-ephemeral 2>/dev/null || test ! -e /etc/myce-crash.json
sudo cp -an /usr/local/libexec/myce-core-router /usr/local/libexec/myce-core-router.before-ephemeral 2>/dev/null || test ! -e /usr/local/libexec/myce-core-router
sudo cp -an /etc/systemd/system/myce-crash-router.service /etc/systemd/system/myce-crash-router.service.before-ephemeral 2>/dev/null || test ! -e /etc/systemd/system/myce-crash-router.service
sudo python3 - "$WORKER_CGROUP" "$WORKER_STATE" <<'PY'
import json, os, pathlib, sys
p = pathlib.Path('/etc/myce-crash.json')
cfg = json.loads(p.read_text()) if p.exists() else {
    'previous_core_pattern': pathlib.Path('/proc/sys/kernel/core_pattern').read_text().strip(),
    'budget_bytes': 1024 * 1024 * 1024,
}
apport = '|/usr/share/apport/apport -p%p -s%s -c%c -d%d -P%P -u%u -g%g -F%F -- %E'
if cfg['previous_core_pattern'].strip() != apport:
    raise SystemExit('This procedure supports a saved apport route only')
cfg.setdefault('previous_core_pipe_limit', int(pathlib.Path('/proc/sys/kernel/core_pipe_limit').read_text()))
workers = [{'cgroup': w['cgroup'], 'state_dir': w['state_dir']}
           for w in cfg.get('workers', []) if w['cgroup'] != sys.argv[1]]
workers.append({'cgroup': sys.argv[1], 'state_dir': os.path.realpath(sys.argv[2])})
# Publish only the routing metadata the unprivileged qualifier needs.
cfg = {key: cfg[key] for key in ('previous_core_pattern', 'previous_core_pipe_limit', 'budget_bytes')}
cfg['workers'] = workers  # Include every worker service on this host.
p.write_text(json.dumps(cfg) + '\n')
os.chmod(p, 0o644)  # Qualification reads routing metadata; this file has no credentials.
PY
sudo install -m 0755 deploy/myce-core-router /usr/local/libexec/myce-core-router
sudo install -m 0644 deploy/myce-crash-router.service /etc/systemd/system/myce-crash-router.service
# Preserve any positive operator limit. If zero, one handler is the minimum
# needed to keep /proc available; concurrent excess dumps are skipped by Linux.
test "$(cat /proc/sys/kernel/core_pipe_limit)" -gt 0 || sudo sysctl -w kernel.core_pipe_limit=1
sudo systemctl daemon-reload
sudo systemctl enable myce-crash-router.service
sudo systemctl restart myce-crash-router.service
cat /proc/sys/kernel/core_pattern
```

Repeat the config step for every worker service before activation. The store's
1 GiB budget above is an operator example; preserve an existing budget or choose
one for available space. It includes allocated blocks and pinned `keep/core-*`
files. Run `sudo /usr/local/libexec/myce-core-router --expire` to expire ordinary
cores without waiting for another ordinary crash. Payload bytes never enter
this store for an ephemeral attempt.

For persistence when the original pipe limit was zero, save the selected
positive `kernel.core_pipe_limit` in an operator-owned sysctl file, recording
its prior contents for undo. The service intentionally does not overwrite
sysctl policy. Verify the exact pattern and pipe limit after reboot, and
recheck fresh worker capability after upgrading/resuming the worker. A shell
outside the configured worker service or detached scope fails `--qualify`.
The installed worker runs this probe from its actual cgroup. The router and
worker executable each need the release's corresponding version.
For release qualification, use the fixed router from the verified checkout of
the signed worker release under test. The router is installed separately, so a
worker upgrade alone leaves any previously installed router in place.

Before accepting the release, use harmless fixtures on each Linux execution
host: an ephemeral managed-I/O success plus a fatal-signal attempt. Exercise
detached scope custody on a worker that launches into scopes. For the fatal
attempt, copy [fatal.yaml](../deploy/qualification/fatal.yaml), set a fresh
`submission_key` and restrict `advanced.allowed_machines` to the worker under
test. Submit it detached. Start the read-only observer on that worker as soon
as the exact attempt and its session are available, while the fixture is live:

```sh
sudo python3 deploy/qualification/observe-fatal.py "$WORKER_STATE" \
  "$JOB_ID" "$ATTEMPT" "$SESSION" --worker-cgroup "$WORKER_CGROUP" --wait 60
```

The observer requires the fixture marker and the `/usr/bin/python3` executable
in the exact attempt cgroup or a child cgroup. Check the scoped AppArmor label
where applicable, a one-ID UID map, and distinct user, mount, PID, IPC and
network namespace inodes. Require the fixture's `myce-fatal-signal-ready` marker
and exit 134, and match the observer's host PID, `cgroup` and `identity` to a
structured journal entry from the qualification window. Set the query variables
from the observer and the window start time:

```sh
sudo journalctl --since "$WINDOW_START" -o json SYSLOG_IDENTIFIER=myce-core-router \
  MYCE_CORE_CAPTURE=suppressed_ephemeral COREDUMP_SIGNAL=6 \
  COREDUMP_PID="$CRASH_PID" COREDUMP_CGROUP="$ATTEMPT_CGROUP" MYCE_ATTEMPT="$ATTEMPT_IDENTITY"
```

Check output hashes for successful fixtures, logs, exact-attempt cleanup
receipts and release, and absence of private payload, log and cache copies.
Compare read-only core-store listings before and after. No ephemeral core or
partial file may appear.
Verify an ordinary crash still captures within budget and a concurrent ordinary
consumer retains its cache/pins. Retry/requeue and restart recovery must also
pass. Record running release/SHA and sanitized evidence in #1585; laptop tests
do not qualify either Linux host. Resume only maintenance you own.

To undo, drain and confirm no pending ephemeral custody first. Run
`sudo systemctl disable --now myce-crash-router.service`: `ExecStop` restores
the saved apport pattern, refusing if another owner changed it. Restore the
recorded `previous_core_pipe_limit` with `sudo sysctl -w
kernel.core_pipe_limit=PREVIOUS_VALUE` and restore/remove only the sysctl file
you changed. If the service was not active, run
`sudo /usr/local/libexec/myce-core-router --deactivate` explicitly. Restore the
three `.before-ephemeral` files if they existed, or remove only the router,
config and unit installed by this procedure; then `sudo systemctl daemon-reload`.
Keep existing core-store data. If restoring a previously active legacy router,
restart its restored unit only after restoring its original config. Verify
`core_pattern`, pipe limit and fresh worker inventory: apport and the legacy
router must withhold ephemeral capability. Do not resume opted-in jobs on an
unsupported route.

## 0. Ask the user

1. Which computer is the **hub**? Pick one that stays on, running Linux or an
   Apple Silicon Mac. It keeps the job list and can also run jobs.
2. Which other computers should join, and how can you reach each one (a terminal
   on it, SSH, or the user pasting commands)?
3. Where is the shared network drive (NAS) mounted on the hub for the queue
   installation below?

## Shared orchestration hosts

A machine running agents or interactive tools can also be a worker. Measure its
external-memory history and owner bursts, then use the [shared-host profile](reference/shared-and-polite-hosts.md#shared-interactive-hosts)
with positive CPU/RAM allowances. Keep ordinary fitting machines first; permit
light native CPU work inside the shared host's limits. Do not clear an existing
drain to make a setup appear ready. Hard CPU shares and pressure yielding require
the separate qualification described there.

## 1. Check prerequisites on every machine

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
- **Hub only:** Git and Go 1.25.6 or newer (`go version`) to build `myce`.

## 2. Install the hub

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

Then run `./myce doctor` to check prerequisites. On Linux, if the installer
reports `lingering_permission_required`, ask the user to run
`sudo loginctl enable-linger USER` once, then repeat the install.

## 3. Create the first invitation

Load the credential into the environment without printing it, then write a
private invitation file. This bootstraps the first worker without requiring a
signed release; later workers can use the one-time invitations in step 4:

```sh
set -a; . ~/.config/myce/fleet.env; set +a
./myce invite --identity-dir ~/.local/share/mycelium/queue/state/myce.db.joining \
  --private-file --out invitation.json
```

The identity directory is the hub database path (shown in the
`install queue` plan) plus `.joining`. `invitation.json` contains the fleet
token: keep it mode `0600`, move it only by private means such as `scp`, and
delete every copy once installs are done.

Install a worker on the hub with it, so the hub also runs jobs.

```sh
./myce install worker --joining-file invitation.json --nas NAS_PATH --dry-run
./myce install worker --joining-file invitation.json --nas NAS_PATH
```

The new worker finds the hub on the local network by itself. If it can't (for
example, across subnets), see [address and network behavior](reference/onboarding.md#address-and-network-behavior).

## 4. Add each other machine

**Option A: one pasted line.** On the hub, or any machine that has joined, run:

```sh
./myce invite
```

It prints one line. Run that exact line in a terminal on the new machine. It
downloads and verifies `myce`, installs the worker and waits until the hub sees
it. Paste it as printed. A battery or laptop chassis enables personal-machine
mode, which lends when the machine is idle, plugged in and cool. A worker
without a NAS can take regular jobs and use the queue's file store. The line has a one-time ticket that expires after 15 minutes
(`--expires` allows up to 1h). It needs no Go or Git on the new machine, and it
never contains the fleet token. If it fails with `release_unavailable`, the hub
has no approved signed release. Either set one up with the user
([publish and approve a release](#publish-and-approve-an-onboarding-release)), or use option B.

**Option B: copy the invitation file.** This option needs no release. Copy
`invitation.json` and a `myce` binary for the new machine privately. Build the
binary on that machine, or cross-build it on the hub, for example
`GOOS=linux GOARCH=amd64 go build -o myce ./cmd/myce`. Build a Mac binary on a
Mac. On the new machine:

```sh
./myce install worker --joining-file invitation.json --dry-run
./myce install worker --joining-file invitation.json
rm invitation.json   # the installer keeps its own private copy
```

## 5. Verify

On the hub, with the credential loaded as in step 3:

```sh
./myce status
```

Every machine should appear with its GPUs, CPU and memory. A machine reporting
`ready` takes work now. `polite_waiting` means it's waiting for its user to step
away, which is also a success. `disabled` or `drained` means someone paused it
(`myce host resume HOST` turns it back on). See [status fields](status.md).

## 6. Run a first job

```sh
./myce run -- echo hello
./myce run --gpu cuda --mem 4G -- nvidia-smi
```

The first command runs on any free machine and prints `hello`. The second needs
an Nvidia GPU. Use `--gpu xpu` for Intel or `--gpu metal` for Apple, with a
command that exists there. `run` waits and streams the output. Add `--detach` to
get a job ID instead, then use `myce wait ID` and `myce logs ID`.

Use a supported client with plain `myce run`; installed older clients need an
explicit upgrade through the normal installer. See [jobs](jobs.md) for submit YAML.

## 7. Report back to the user

List each machine, its hardware and its state from `myce status`, plus the
output of the test jobs. Say where the credential file lives, but not its
contents. Mention anything you skipped or had to change. For upkeep (pausing a
machine, upgrades, uninstalling), point them to [operations](operations.md).

## Install and upgrade

Build the single binary and inspect a plan before installation:

```sh
go build -o myce ./cmd/myce
./myce install queue --dry-run
./myce install worker --dry-run
```

For an existing current installation, select its exact saved config:

```sh
./myce install worker --config WORKER_CONFIG --dry-run
./myce install queue --config QUEUE_CONFIG --dry-run
```

For resident models on a worker on another host, the foreground and
installed-worker forms both set the worker model proxy addresses:

```sh
myce join --queue QUEUE_URL --model-config MODEL_CATALOG \
  --model-listen WORKER_ADDRESS:7332 --model-advertise http://WORKER_ADDRESS:7332
myce install worker --config WORKER_CONFIG \
  --model-listen WORKER_ADDRESS:7332 --model-advertise http://WORKER_ADDRESS:7332
```

Add `--dry-run` to the install command to preview the settings. Choose a worker
address the queue can reach and a port distinct from the queue's port. Later
reinstalls and fleet upgrades preserve these settings.

Omitted flags preserve saved values, including false/zero/empty settings,
queue/NAS addresses, GPU runtime environment, catalogs and secret
references. Explicit flags overlay only their setting. Identity cannot be moved
over an existing installation. Fresh Linux installs use one `myce-worker.service` and spool per machine;
`--device` restricts its inventory. Split installations are below the [supported release floor](DECISIONS.md#my-42); archive their state and install a current machine worker.

The queue saves its selected TLS joining bind as `discovery_listen` in the queue
install config on first start and reuses it across restarts and reinstalls.
Older configs select and save a port on their next start. Foreground queues save
the same setting in `listen.json` beside their durable joining identity (default
`DB.joining`). Keep that directory with the database when restarting or moving it.
To set or change the installed bind, use:

```sh
myce install queue --config QUEUE_CONFIG --discovery-listen 0.0.0.0:7443
```

An empty setting or port `0` selects and saves an automatic port. If a saved port
is busy, the queue warns, selects and saves another automatic port, and continues;
saved HTTPS addresses may then need repair. A runtime `myce queue
--discovery-listen ADDRESS` overrides the saved setting and saves the selected
bind; an explicit busy address fails instead of falling back. Queue services read
this setting from the config at startup so generated service arguments cannot
retain an old automatic port.

If an enrolled worker has a stale HTTPS queue address and discovery is unavailable,
repair it through the supported reinstall path:

```sh
myce install worker --config WORKER_CONFIG --queue https://queue.example:7443
```

This verifies the new endpoint against the installed joining authority's existing
certificate pin, then publishes the authority's saved `address` before the worker
config's `queue`. On its next start the service reads `--joining-file`, so an
interruption between those writes leaves it able to use the verified new address
even while the config still shows the old one. Re-run the same repair command to reconcile
the config and finish installation. This also repairs older interrupted installs
that wrote only the config. The pin and credentials are preserved exactly.
A pin mismatch refuses the repair without changing installed files; this
path cannot replace the authority or rotate its pin. Changing an address requires
the new queue endpoint to be reachable. `--dry-run` verifies the saved pin and
credential against that endpoint and shows the proposed config change.

Preview and apply run the same read-only install preflight, including current
service-manager state, release-slot custody, rollback artifact readability and
storage metadata. Apply also verifies NAS writes, directory creation, lingering
changes, GPU access provisioning, service-context hardware and manager activation.
After reloading the unit, it checks the resulting effective drop-ins again.

Install, onboarding preflight and fleet updates check NAS reachability, but a
stalled operation or transient I/O/reachability error is a warning. It does not
prevent binary/config publication or service restart. Warnings report only root
role, operation, numeric errno, elapsed time and timeout state. Manual install
saves the last check in `state_dir/install-storage.json` (`storage_warning`);
a successful later check clears it. Fleet helpers retain `storage_warning` in
`state_dir/fleet-update.json`; capable queues also show it in the host's fleet
status. Previous queues receive no unsupported acknowledgement fields.

The measured 30-second no-progress bound (twice the recorded 14.90-second
contention tail, #289) limits waiting for one probe operation, not installation
eligibility. Completed operations renew the observation window. A syscall may
outlive the warning; the process retains single-sequence ownership until it
returns; no second sequence starts in that process while it is pending.
An enrolled worker can repair its pinned queue address, change its reserve, or
upgrade in place with its saved NAS unmounted when its checkpoint and environment
paths are within that selection. The installer records a warning and defers NAS
write probes. Fresh or changed NAS
selections still require the mounted share. Invalid directories or symlinks,
completed permission errors and local state/cache format errors remain fatal.

An installed worker can be readmitted degraded while its storage is
unavailable. Runtime mount health and `unavailable_roots` withhold work
requiring those roots until recovery. Use that live evidence to judge
admission. The install receipt records the preflight observation.

Drain/disable admission before installing an upgrade. Matching queue and workers
must use the current protocol. The installer updates only the selected service,
enables/starts it and restarts an existing Linux service. It installs no local
start condition or timer. Linux units retain GPU EnvironmentFile,
`Restart=on-failure`, `Delegate=memory cpu`, `KillMode=mixed` and bounded stop.
TERM goes only to the worker, which records and delivers attempt stops before
reporting infrastructure interruptions. Installed shutdown also stops
non-resumable CPU attempts; an interactive `join` still lets those finish.
After 45 seconds systemd retains a final group-wide KILL, including delegated
attempt cgroups. Payload failures observed before worker stop remain failures.
Installed TERM cancels GPU inventory, host
observations and pending queue I/O immediately. After local attempt cleanup is
durable, exit does not require a queue reply or a remote model plan; unacknowledged
results retain their exact attempt identity for startup replay. Interactive leave
continues to use the existing graceful queue handshake.
macOS uses the generated launchd service. Configuration and secret files stay
private. Never run the ordinary binary as root.

The installer's slot reconciliation (`fleet_slot_unapproved`), rollback snapshot
and service-manager stop/start timeouts are described in
[installer transaction details](reference/install.md).

For a signed-release deployment, installing the queue/worker bytes alone leaves
the default onboarding approval unchanged. After verifying the updated queue,
run `myce release approve --config QUEUE_CONFIG --release-manifest RELEASE_JSON
--release-key PUBLIC_PEM --release-url HTTPS_PUBLISHER_DIRECTORY` (plus
`--release-ca PUBLIC_CERTIFICATE_PEM` for a private publisher). This authenticated,
verified update persists the new default without changing catalogs or service
settings. Its public key must match the publisher key stored by queue-host startup;
API callers cannot provision or rotate trust. An existing queue without a stored
key refuses until its local command is restarted with the existing `--release-*`
flags (and usual catalog/service settings) to provision it.
Identical reruns are idempotent; older or changed equal-version API approvals
require `--allow-downgrade`. Do this before fresh invites or one-command onboarding;
see the [signed-release deployment step](#advance-the-default-after-a-signed-update).

Queue startup verifies retained `--release-*` flags, then logs and skips manifests
older than or equal to the persisted default. This preserves a newer API approval
across restarts while still provisioning the local publisher key. An explicit
startup `--allow-downgrade` applies the flag manifest instead; remove it after an
intentional downgrade so future restarts do not keep reverting the default.
Invalid signatures never qualify for skipping or forcing. Publisher-key rotation
remains a local queue-host restart with an independently provisioned key and a
manifest signed by it. Approval storage failures return HTTP 500
`release_approval_failed`; invalid input and downgrade refusals remain 4xx.

Saved configs accept the retired local-control fields during overlay and omit
them when rewritten; runtime options and secret references remain intact. Old state is never converted or
silently cleared. See [fresh install](#archive-old-state-and-install-fresh).

### Change the model catalog

1. Stage the new catalog at a separate path on each applicable machine. Keep
   the previous file available for recovery. Preview the queue and worker
   installs with `--model-config NEW_CATALOG --dry-run` and their saved configs.
2. Run `myce host drain HOST --wait` for every worker host, including the queue
   host if it runs a worker. Keep each host drained or disabled through the
   transition. Wait for running attempts, model engines and preparations to
   release before activating the new catalog on the queue.
3. Run `myce install queue --config QUEUE_CONFIG --model-config NEW_CATALOG`
   using a queue binary with catalog-transition support. Verify the queue is
   healthy. Known quiescent, drained workers on the previous catalog can still
   report service identity. The queue issues them no work and refuses to resume
   their hosts while they report the previous hash.
4. On each worker, rerun the preview against the updated queue, then run
   `myce install worker --config WORKER_CONFIG --model-config NEW_CATALOG`.
   The installer handles the service restart, including a [fresh enrolled
   worker missing fleet runtime proof](#recover-a-worker-missing-fleet-runtime-proof).
   `myce host status HOST` prints
   JSON. Check for a fresh worker and a changed `machine.model_config_hash`.
   Confirm that it matches across workers. `myce status --json` also shows the
   worker hashes. Keep a worker that still reports the old hash or the
   `model_catalog_stale` admission reason drained and retry the matching
   reinstall. Resume only drains you took once the workers on the host report
   the new hash.

On earlier queue releases that reject old-catalog check-ins, an active stale
worker can fail install with `fleet_existing_service_unavailable`. Drain and
verify custody is settled before switching the queue. For each worker, stop
its selected service through the service manager before running the matching
reinstall. If custody was never verified, restore the previous queue catalog
while admission stays drained and verify release before proceeding. A signed
binary-only upgrade preserves the configured catalog and cannot fix a mismatch.

### Recover a worker missing fleet runtime proof

Use the verified signed candidate and the worker's exact saved config. Run
`myce host drain HOST --wait` or preserve the existing drain or disable.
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
drain. For a catalog transition, pass the matching `--model-config` on both
commands and confirm the replacement reports the active catalog before resuming.

### Legacy EnvironmentFile workers

A compatible single-service worker with `environment_file` in its saved config
uses the ordinary in-place installer. The printed signed upgrade line identifies
this authority mode and gives the exact verified candidate/config command;
it does not require split-worker conversion or new credentials. The verified
candidate stays in the bootstrap cache. Use that candidate as `NEW_MYCE` below.

First inspect `myce host status HOST`. Preserve any existing operator drain or
disable; otherwise run `myce host drain HOST --wait` and record the drain you own.
Preview and install the same signed candidate using the exact saved config:

```sh
NEW_MYCE install worker --config WORKER_CONFIG --dry-run
NEW_MYCE install worker --config WORKER_CONFIG
```

The preview explicitly reports preservation of the EnvironmentFile credential
reference and lists any configuration changes. Omit authority flags to keep the
existing private file; never copy its token into output, argv or another config.
The installer preserves identity, service, spool/state, catalog/cache/runtime
settings and credential references, and restores the existing installation on
activation failure. Inspect preview changes before proceeding. This path does
not change queue maintenance or restart the queue. Verify the running release,
service health and fresh worker report afterward, then resume only the drain you
created. Existing operator maintenance remains in force. Platform mismatch is a
separate refusal requiring the correct signed OS/architecture artifact.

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
queue. For a temporary departure, use `myce leave` and rejoin later.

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

## Archive old state and install fresh

Old formats are refused; there is no converter. Every queue/worker/cache root
has `.myce-format` containing `v3` and a newline. Startup validates every root
before writing. Nonempty unmarked roots fail with `legacy_state_present`;
contents, checkpoints and unique evidence are preserved for operator handling.

Stop old services and prevent their restart before archiving whole data roots
outside active lookup paths. Inventory saved database, worker state and cache
paths, including custom roots. Preserve old configuration, credentials and GPU
environment. An old shared host-control directory and reconcile timer are retired
assets: preserve the directory. A worker installer upgrade stops, disables and
retires the obsolete user reconcile service/timer and `_host-start-check`
drop-ins, retaining backups and restoring their prior state if the upgrade fails. Do not start old binaries against new data or fabricate format markers.

Default data lives under `~/.local/share/mycelium/queue/state/` and
`~/.local/share/mycelium/worker[-INSTANCE]/state/`. Keep checkpoints and archives;
a fresh queue cannot adopt old attempts. Render configuration in the current
schema, retaining runtime options and secret references and removing retired
local-control settings. Run `myce install ROLE --config CONFIG --dry-run`, inspect
the plan, then perform the authorized install for matching queue and workers.

Queue maintenance controls admission from the first report. To stage a host,
set `myce host disable HOST` on the queue before starting its workers; the policy
persists across their first registration and rejoin. Configure its queue allowance
while disabled, inspect `myce host status HOST`, then explicitly resume. A new
host without prior policy is enabled by default. No local close/open operation,
root copy or timer is installed. Native activation and qualification remain a
separate operator task.

## Publish and approve an onboarding release

> **Release checklist: migrate preservation collectors before queue cutover.**
> With bounded status (#439), preservation and curve-provenance checks must use
> `/api/status?detail=full` or complete `jobs=all` pagination, including private
> release-script copies. Default status can omit old completed jobs even though
> curves remain present. Existing complete `/api/inspection` collectors remain
> supported. See [the upgrade requirement](#rolling-fleet-upgrades).

After rollout, [verify the installed consumer skill](#verify-the-installed-consumer-skill)
before claiming a skill update in the release notes.

The queue administrator provisions a trusted publisher HTTPS directory and an
Ed25519 public key independently of the release manifest. The signing key stays
with the publisher in a mode-0600 PKCS8 PEM file. Never distribute it with a release.
The repo-owned fleet build path uses the committed `release-build` Mycelium
profile for Linux and the local signing Mac for Darwin. Commit the release
source first. On the native Apple Silicon Mac holding the provisioned Developer
ID Application identity, with Go, Python 3 and Xcode command-line tools:

```sh
python3 scripts/release-build.py fleet v3.1.0 "$(git rev-parse HEAD)" .reports/release-v3.1.0
```

Set `MYCE_DEVELOPER_ID` through the Mac's private environment before running it.
Never put the identity, a signing key or credentials in a profile or logs. The
command refuses a missing identity, dirty checkout, or source commit mismatch;
resolves the committed profile, submits the Linux job with literal version and
commit arguments, waits and downloads hash-verified results; then builds and
verifies Darwin locally and assembles `.reports/release-v3.1.0/release/`.
The installed Mycelium CLI supplies authority internally. For agent use, bind
`MYCE_NOTIFY` to the submitting thread as described in the consumer skill.
No profile generation or textual replacement is involved, so `VERSION` cannot
corrupt tool names such as `GOVERSION`. The command does not publish or deploy.
Use a fresh output directory for each attempt; on a failure, retain its job
receipt and artifacts and resume with the explicit steps below.

The profile uses the existing `mycelium-gate` managed Go/Python environment,
two CPU cores and automatic learned memory, with no host pin. Both Linux targets
are CGO-disabled. Darwin is CGO-enabled and must report native owner sensing.
The shared `myce release build-targets` matrix selects the artifacts.
The Darwin executable embeds the stable identifier, Local Network usage
description and Bonjour service declaration. A timestamped hardened-runtime
Developer ID signature is applied and verified before hashes are recorded.
Ad-hoc signatures fail the Developer ID requirement. Tests use fake tools and
never touch a real keychain or signing key.

The same committed steps can be run separately, including recovery after a
completed Linux job (use its saved `job_id`, without resubmitting):

```sh
# From the clean checkout at COMMIT; arguments append literally to the profile.
myce spec check --resolve .mycelium/profiles/release-build.yaml
myce run --profile release-build -- VERSION COMMIT
myce wait JOB_ID
myce result JOB_ID --out .reports/linux-result

# On the native signing Mac, at the same COMMIT and with MYCE_DEVELOPER_ID set:
python3 scripts/release-build.py darwin VERSION COMMIT .reports/darwin-build
python3 scripts/release-build.py assemble VERSION COMMIT .reports/linux-result/release-linux .reports/darwin-build .reports/assembled
```

Each build writes a JSON receipt with its version, commit, artifact sizes and
SHA-256 hashes. Assembly checks both receipts, each artifact's embedded Go build ID
(version and commit) and target/CGO metadata, the Darwin runtime version/protocol/sensing
and its Developer ID signature, then rechecks copied hashes. A mismatch refuses
assembly before manifest signing. Output includes `manifest.unsigned.json`,
`build-provenance.json`, `build-provenance.sha256`, `SHA256SUMS` and the three
executables. The receipt records the checked Darwin runtime/protocol/native
sensing and Developer ID verification, binding them to the artifact hashes,
source commit and unsigned manifest bytes. Retain the receipt SHA-256 through an
independent trusted channel from this native assembly step. The unsigned
manifest is not an approved release.

If the Ed25519 publisher key is on this same Mac, append
`--signing-key PRIVATE_SIGNING_KEY` to `fleet` or `assemble` to generate the
signed `release.json` through the existing `myce release manifest` command.
Otherwise transfer the verified assembled directory unchanged to the provisioned
key host, including Linux, and use a host-native `myce` with these options.
The signing-only publisher needs no Go toolchain:

```sh
myce release manifest --dir ASSEMBLED_DIR --version VERSION --commit COMMIT \
  --assembly-receipt ASSEMBLED_DIR/build-provenance.json \
  --assembly-sha256 TRUSTED_ASSEMBLY_RECEIPT_SHA256 --signing-key PRIVATE_SIGNING_KEY
```

Use the receipt digest retained independently from native assembly; computing it
only from the transported receipt (or trusting its adjacent checksum file) does
not authenticate the recorded native checks. The publisher rechecks manifest,
artifact and build-receipt hashes, source/version and target/CGO metadata without
executing any candidate artifact. Exact build-ID version/commit proof comes from
the authenticated native assembly receipt, whose artifact hashes must match.
Native Darwin qualification still
happens on the Mac during assembly. Missing proof or a mismatch refuses signing.
The signer parses the newline-terminated unsigned manifest and signs exactly the
serialized JSON value it embeds in `release.json`; never sign the unsigned file
with an external wrapper.

Before immutable publication, use the host-native parser with the independently
provisioned public key and publisher HTTPS origin:

```sh
myce release approve --verify-only --release-manifest ASSEMBLED_DIR/release.json \
  --release-key PUBLIC_PEM --release-url HTTPS_PUBLISHER_DIRECTORY
```

Add `--release-ca PUBLIC_CA_PEM` when the publisher uses a privately provisioned
CA. Verify-only checks signature, manifest matrix/protocols and public trust
inputs through the ordinary approval validator, then exits without loading queue
authority, contacting the queue or writing approval, invitation or service state.
It does not fetch publisher artifacts, test HTTPS reachability or compare against
the queue's existing approval/trust anchor; ordinary approval still enforces
queue-side trust and upgrade policy.

Never copy a key to a build worker for convenience. The existing
`scripts/release.sh VERSION OUTPUT_DIR PRIVATE_SIGNING_KEY` remains a local
all-target legacy path; fleet release workers use the committed profile path
above. Versions must be full v-prefixed semver values and normally increase;
`+build` metadata does not change upgrade precedence.
Publish the assembled artifacts and signed `release.json` unchanged at an HTTPS
directory that serves them directly without redirects. Mac distribution signing,
Gatekeeper/notarization and actual launchd login/network behavior need separate
native acceptance; laptop tests do not establish those properties.

Add these options to the existing queue command with its usual private credential,
database, checkpoint and joining-listener configuration:

```sh
myce queue --release-manifest RELEASE_JSON --release-key PUBLIC_PEM \
  --release-url HTTPS_PUBLISHER_DIRECTORY
```

The queue refuses invalid signatures, incomplete target matrices, incompatible
protocols or a Mac artifact lacking native sensing. It persists both approval and
the locally provisioned publisher public key in SQLite. Only queue-host startup
can provision or rotate that key; fleet-token API callers cannot establish trust.
On restart, a verified startup manifest older than or equal to the stored approval
is skipped and logged, preserving a default advanced through `release approve`.
The local publisher key is still provisioned when the flag manifest is skipped,
so existing queues can acquire the stored trust without reverting their default.
Invalid startup manifests still fail verification, even when old enough to skip.
To deliberately apply an older or changed equal-version approval, append
`--allow-downgrade` to the queue command. Remove that override after the intended
change: leaving it with stale service flags explicitly reapplies their old release
on future restarts. Signature and manifest validation still apply. A pinned authenticated
`myce invite` fetches the approved public metadata; a queue without release
configuration returns `release_unavailable` and cannot mint a bootstrap command.
The publisher certificate trust is ordinary HTTPS. The LAN queue's full
certificate-DER pin is checked separately by the existing joining client;
it is not a curl SPKI `--pinnedpubkey` value.

For a private LAN HTTPS directory, the administrator may additionally pass
`--release-ca PUBLIC_CERTIFICATE_PEM` to the queue command. This explicitly
provisions the publisher's public CA certificate (or self-signed server
certificate); never pass its private key. The queue persists this certificate
with the approved release and supplies it to authenticated inviters. The inviter
must run a version supporting `--release-ca`. Its pinned queue connection
authenticates this trust material, which the bootstrap supplies to curl through
a private temporary `--cacert` file. TLS certificate validity and the publisher
URL's hostname/IP SAN are still verified; redirects remain refused. The temporary
certificate is removed before the executable runs and on download failure.
No system trust-store changes or TLS-verification bypass is used. Without this
option, ordinary HTTPS trust is unchanged. Existing joining certificates have no
hostname SAN and cannot serve as ordinary HTTPS publisher certificates; provision
a separate publisher certificate with the correct SAN. A static HTTPS directory
can serve the signed release without changing the queue's joining identity.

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

Installing signed runtime bytes on the queue or workers does **not** change the
queue's persisted default onboarding release. After publishing the artifacts and
installing the new runtime and [checking queue activation](#check-queue-activation),
advance that default as a deployment
step, before issuing fresh invites or using one-command onboarding:

```sh
myce release approve --config QUEUE_CONFIG \
  --release-manifest RELEASE_JSON --release-key PUBLIC_PEM \
  --release-url HTTPS_PUBLISHER_DIRECTORY
```

Run as the ordinary queue administrator. `--config` reads the existing saved
queue authority; no credential extraction or service reconfiguration is needed.
Installed hypha authority is also supported when `--config` is omitted. The queue
must already run a version supporting this command's approval endpoint.
Supply the independently provisioned publisher public key, never a key obtained
from the manifest. It must exactly match the key already persisted by the queue
host. The command verifies the signed manifest locally; the authenticated queue
verifies it again against its own stored key using the existing signature,
protocol, target-matrix and native-sensing checks before committing to SQLite.
The API cannot provision or rotate publisher keys, even with `--allow-downgrade`.
If the queue has no stored key (including an existing approval created by an older
version), the command refuses with `release_publisher_key_unavailable`. On the
queue host, restart the existing queue command with `--release-manifest`,
`--release-key` and `--release-url` as above to provision it. Retain the usual
catalog, database and service flags. Key rotation uses that same local procedure
with a valid manifest signed by the replacement key.
This approves the manifest; it does not download or install artifacts.

For a private publisher, add `--release-ca PUBLIC_CERTIFICATE_PEM` on each approval;
omitting it selects ordinary HTTPS trust. The command updates only the default
release, publisher URL and public CA. It preserves the loaded environment/model
catalogs, saved service settings, queue database path and joining identity, and
does not restart the queue or reinstall workers. Success prints the approved
version and publisher URL. Identical reruns are safe after a lost response;
older versions or changed metadata at equal version precedence require explicit
`--allow-downgrade`, which never bypasses signature or manifest validation.
Invalid approval input returns a 4xx code; queue storage/commit failures return
HTTP 500 `release_approval_failed` and leave the previous default and key intact.

After success, `GET /api/invites/release` over the authenticated queue connection
returns the new default. Run ordinary `myce invite` without release overrides for
fresh machines; one-command onboarding uses the same default. Previously printed
invitation lines remain bound to their original release.

To upgrade one machine with a printed invitation line, or to replace a
`development` build, see [invite and upgrade machines](reference/onboarding.md#invite-and-upgrade-machines).

## Rolling fleet upgrades

Linux workers already running in the configured slice can use the normal upgrade
below. If an older installation reports `worker_unit_migration_required`, use
the [r6.36 containment migration procedure](https://github.com/1kuna/mycelium/blob/9fda0cf1c2d972ce96add11ab7abb02e74b803bd/docs/operations.md#stage-linux-worker-containment-migration)
before activating the replacement. Install reruns still refuse to change the
active worker's slice or OOM score.

### Upgrade the approved release

`myce fleet upgrade` is the one way a release reaches the fleet (MY-21, MY-35,
MY-49, MY-55). Host by host it proves live takeover, swaps in the verified
binary, restarts the worker and checks health. Running attempts keep their
processes and identity. When takeover cannot be proved it waits for natural
completion, with a visible reason. No SSH, and nothing changes on a host except Mycelium's own
binary, restarted under its existing service unit.

For a release that changes the separately installed macOS SMB recovery
helper, also follow the [LaunchAgent upgrade procedure](reference/macos-smb-recovery.md#upgrade-the-launchagent)
on workers that use it.

Tested fixes deploy without a separate task, bundled one release at a time; roll
back if the queue is not healthy. Critical updates may deploy during a production
consumer's run (MY-39); patch time is weighed and is being made quick, but it is
not a precondition. Ordinary updates preserve a successful run through takeover, or wait naturally
when takeover is unproved. Fixing a run
failing because of Mycelium is allowed and expected. Orchestrator application:
announce rollouts to consumer orchestrators. Keep the fleet on a healthy, tested
release before each scheduled production window. There is no pre-production
freeze, consumer canary deploy gate, or need to ask about deploy timing
(MY-33, amended by MY-39).

**Before.** Publish the signed release and approve it with `myce release approve`
([publish](#publish-and-approve-an-onboarding-release)). Save the queue's
complete history for the after-check: `myce status --history --json > before.json`.

**Run.**

```sh
myce fleet upgrade                      # the approved release, normal urgency
myce fleet upgrade --release vX.Y.Z     # name the approved release explicitly
myce fleet upgrade --urgency critical   # MY-35/MY-39: explicit interruption fallback
myce fleet upgrade --host HOST          # one worker only; see "Upgrade one worker" below
```

The command returns the operation and exits; the queue runs it. `myce status`
shows each host's `phase`, `wait` and `failure`. At operation creation, a
worker with a managed identity/protocol proof that is temporarily stale or
unhealthy is `deferred`, with `outcome: deferred` and a measured runtime reason.
Other hosts proceed. Before updating the queue host, the same operation revisits
these initially unavailable workers: a fresh healthy proof allows the normal
update and startup checks; a worker still unavailable remains deferred at
completion. Its existing binary and maintenance policy stay untouched until it
recovers. No managed proof, an incompatible target, legacy siblings, and
unsupported identity/protocol evidence still refuse operation creation. Runtime
failures during replacement, restart or startup verification still stop the
operation.

For each host in turn the queue:

1. **Picks the host.** Hosts idle now go first, hosts running production after,
   and the queue's own host last. A normal update leaves a host enabled while
   draining it would strand open production work: a
   [production lease](#production-leases) or a queued production stage,
   including one still waiting on `after:` (#1387). Its wait names that work;
   the host goes once the work starts, ends, or the lease closes or expires.
2. **Proves takeover.** Each installed batch attempt has an independent
   custodian with durable exact attempt/session and PID/birth identity, plus
   its systemd scope (Linux) or launchd job (Darwin). The custodian keeps the
   existing runner, logs, result writer, memory/RSS guards, cache pins and stop
   control alive. The new worker adopts publication and release custody under
   the same queue session and attempt. No completion wait or stop is needed,
   including production and non-resumable work. A brief cutover fence blocks
   new placement/launches without taking a host drain. Preparation offers that
   have yet to pass launch authorization cannot acquire custody during this
   fence. A verified, durably finished detached attempt can also hand over
   pending result publication.
3. **Falls back to natural drain when proof is missing.** The `wait` reason
   explains missing custodian support, identity/attempt mismatch, preparation,
   Linux shared-host aggregate CPU quota, model or unresolved cleanup custody.
   For older workers the reason can also name a resident bridge. Older workers need
   this first natural drain before their first custodian-capable release.
   `myce status --history --json` retains the most recent natural wait for
   each host as `takeover_wait` on the reported operation, including after the
   host advances. An omitted field means no wait was recorded by that release.
   Normal urgency waits automatically, discarding any older undelivered
   `planned_stops` deadlines. The release operator can explicitly request
   [checkpoint and requeue](#checkpoint-work-during-a-normal-upgrade) during
   an upgrade-owned drain.
   An operator's drain/disable remains theirs and is never resumed.
   Orchestrator reading of MY-55 with MY-35/MY-39: explicit `--urgency critical`
   still tries takeover first; only when takeover is impossible (or the fix
   requires restarting work) does it retain the existing tier-stop behavior.
   It never escalates a normal update automatically. If the fix requires
   restarting running work, explicitly use `myce host disable HOST --stop --wait`
   before the critical upgrade, then resume only the policy you own afterward.
   `--urgency critical` by itself still prefers takeover. `stop_requests` records
   interruption requests. Replacement after a stop requires exact release
   evidence even after grace expires. The queue host's worker can update
   while model calls and streams remain active. During the queue service's
   own step, new model calls pause and existing calls and streams finish
   before the queue restarts. Worker job admission remains enabled during
   that wait whenever the host is eligible for takeover.
4. **Updates each Mycelium service on the host**, the worker first and then, on
   the queue's host, the queue. The service fetches the release through the
   queue's authenticated endpoint and checks it against its locally pinned
   publisher key, the signed size and SHA-256, the reported version and
   protocols, and on macOS its code-signing identity. It asks the queue once
   more, replaces the installed binary atomically and restarts its existing
   service. Settings, units and state are untouched.
5. **Checks health**: a fresh runtime proof from a new process running the
   release's exact bytes, with a healthy service manager and runner smoke,
   stable for 30 seconds. The replacement proves the same live attempts under
   the original session. A planned handover retains that exact custody across
   long restart gaps, queue restart, health failure and rerun; ordinary loss
   timeouts cannot requeue those jobs. If adoption remains unproved, recover
   the installed worker and its original spool/session. The cutover fence and
   charge remain until exact adoption or release; do not erase state or force
   a fresh session to make an update proceed.
6. **Proves assignment startup** (`worker_start`). After the worker's health
   and takeover checks pass, clears the cutover fence or resumes only the drain
   this operation owns. Ordinary admission resumes on that host while later
   hosts wait. The queue creates one `mycelium/maintenance` CPU job named
   `fleet-start-probe`, pinned to the upgraded worker: one core, 128 MiB, no
   environment, network or GPU, and a shell check that fleet credentials were
   stripped. The ordinary scheduler, detached custodian, start gate and result
   path must record Started, success and confirmed release on that exact
   replacement PID/session/image before advancement. If useful work wins
   admission first, a newly assigned attempt reaching Started on that verified
   worker also proves startup; the upgrade never waits for that customer's job
   to finish. Attempts already present when health passed cannot supply this
   proof, even if the replacement retains their session. The unused smoke is
   cancelled normally. Idle hosts get the same
   probe; no customer assignment or operator acknowledgement is needed.
   The `wait` field names its job ID. All normal policy and resource checks
   apply, and the smoke never plans stops to make room. This CPU fallback does
   not qualify GPU execution or application environments. A completed host's
   `wait` field identifies the assignment that proved startup.
7. **Advances** after the probe passes (and, on the queue host, the queue
   update passes), or **defers** a never-assigned probe when current scheduler
   accounting shows shared-host owner pressure or insufficient CPU/RAM capacity.
   A deferred host retains its upgraded binary, exact runtime identity and
   maintenance policy. From the first measured deferral the queue gives the
   same probe up to the existing 15-minute service-step budget to accumulate
   one core and its measured RAM requirement on that host. Production-class
   queued work gets first claim on contested room. Other work can use surplus
   while the probe waits and yields the worker's next admission turn once the
   probe is ready. Waiting jobs may show `host_capacity_accumulation`; running
   jobs finish naturally and other hosts keep scheduling.
   A late healthy runtime proof keeps the reservation while the queue waits
   for fresh proof of the same process. Other hosts advance in their usual
   order, with the queue host last. The operation revisits each deferred host
   and accepts only verified startup. If the admission window expires, the
   operation finishes `complete` with that host's
   `phase: deferred`, typed `outcome: deferred`, and `deferred_reason` in the
   upgrade response and status, including the measured deficit if capacity
   is still short and default status after completion.
   This is incomplete host acceptance, not a healthy-start claim or a rollout
   failure. The queue cancels only its unused probes; rerun after capacity
   recovers to discharge the retained start-proof debt.

   The existing 15-minute queue-clock service-step budget still detects a
   launcher that was offered work but never proves startup, and unexplained
   or policy-blocked waits. A probe that started
   and failed, changed runtime identity, unhealthy service proof or changed
   maintenance policy still stops advancement, including while deferred.
   An operator-owned drain or disable stops with
   `worker_start_maintenance_blocked`; it is never resumed for a probe.

For the first deployment from a queue that still implements #1591, the release
operator must activate the new queue policy through a planned natural-drain
bootstrap before using normal fleet rollout. Replacing a worker cannot change
an older running queue's checkpoint-stop policy. Once this queue policy is
active, older workers take the natural fallback described above.

Services already on the release are not drained or restarted. A drained or
disabled host without a usable runtime proof is `skipped` and named; rerun once
it is back. Rerunning while the operation runs returns it unchanged; a different
release or urgency is refused until it finishes or stops.

**When a worker refuses preflight**, the queue can continue the rollout after a
local storage, disk space, install validation or signing refusal. It requires
the running worker and queue to match the signed release's start-gate and
attempt protocols. A fresh report after the refusal must show that the worker
is still running its original process and that the installed binary matches it.
If compatibility or the unchanged binary cannot be proved, the rollout stops.
A refusal by the queue service also stops the rollout.

The refused worker stays drained or disabled on its current release. Status
shows `phase: skipped`, `outcome: deferred`, and the typed
`failure_code`. The operation continues to the other hosts. If the refused
worker shares the queue's host, that host's queue update waits for the retry.
After the operation completes, repair the named refusal and rerun
`myce fleet upgrade`. The new operation runs the preflight again, resumes only
its own drains after verification, and leaves current services in place.
Operator-owned maintenance still applies to startup verification. The running
queue must already support preflight deferral for this behavior to take effect.

**When a host is unhealthy**, the operation stops (`state: stopped`) and later
hosts are untouched. An existing drain stays. After start acceptance has resumed
an operation-owned drain, a failure cancels only the probe and restores that drain
if the policy still matches and no newly opened production work prevents it;
otherwise admission stays as current policy requires. Takeover hosts that never
needed a drain remain enabled. Inspect `myce host status HOST` before recovery.
The host's `failure` says why:
a code from the service's updater, a new process running other bytes
(`worker_running_hash_mismatch`, `queue_running_hash_mismatch`), no healthy new
process within 15 minutes (`worker_update_not_verified`,
`queue_update_not_verified`), or a maintenance change by someone else
(`maintenance_changed`, keeping their policy). Look the code up in the
[failure code table](reference/fleet-upgrades.md#failure-codes-and-repairs).
For authorization failures, check `authorization_cause` in fleet status and
`fleet-update.log` under the installed worker's state directory. The private
log retains the latest helper's typed outcome on macOS and Linux.
For a transient storage warning, retain `storage_warning` from the fleet host
status or local helper receipt; service health and rollout continue while runtime
storage admission protects dependent work. For a storage preflight failure, retain
the host's `storage_failure` from
`myce status --json` (root role, operation, errno, duration and stall flag).
Older installed updaters omit this evidence; see the private local receipt.
Nothing rolls back. Fix forward, then rerun `myce fleet upgrade` (with
`--release NEWER` once a fixed release is approved). A rerun is a new operation:
it takes over the drains the stopped operation left, verifies those hosts and
resumes them, and skips services already on the release, except that a worker
whose previous start check failed must prove a new probe even on the same release.
This gate ships in the **queue**; updating only workers cannot enable it.
If the queue itself is
unhealthy, roll it back as in
[queue-only rollback](#queue-only-rollback-to-the-previous-release).

**After.** `myce status` shows the operation `complete`, with each host
`complete`, `skipped`, or `deferred`. Check outstanding
hosts before treating the rollout as accepted across the fleet. Compare
`myce status --history --json` with `before.json`:
every earlier job ID is present, running attempts kept their attempt number, and
the priority policy is unchanged. Confirm `myce status` lists each worker's
release and that the default onboarding approval is the new release
([advance the default](#advance-the-default-after-a-signed-update)).
Then [verify the installed consumer skill](#verify-the-installed-consumer-skill).

**First use.** Storage preflight runs in the installed helper before it downloads
the candidate. Publishing a candidate with advisory NAS checks cannot change an
older helper's fatal checks; use the manual first-use steps below to install the
new helper on an affected host. Each service must run as an installed service on a release with
this path. `myce fleet upgrade` refuses and names every service without a fresh
runtime proof. To bring a service onto such a release, do the same steps by
hand, one host at a time with the queue's host last:

1. Copy the published executable for the host's OS and architecture and check
   its SHA-256 against the signed `release.json`.
2. `myce host drain HOST --wait --timeout 2h` returns once the host is
   quiescent. `--timeout` defaults to 30 seconds; a timeout keeps the drain and
   changes nothing else, so rerun it. With r6.16+ on the queue, production
   submitted during this manual drain waits for the host to return, with its
   relative start window paused for capacity, just as during a fleet upgrade.
   Explicit `start_by` and `give_up_at` still bind. A deliberately disabled
   host still fails new production work promptly. If running work will not finish soon and
   its owner agrees, `myce host disable HOST --stop --wait --timeout 10m` stops it as planned
   maintenance instead (step 3 of the run above).
3. Run the verified binary's `myce install ROLE --config CONFIG` (add
   `--dry-run` first to see the preserved settings). A transient NAS warning
   does not require a manual workaround; inspect the storage receipt and runtime
   root health separately.
4. Check that `myce status` shows the new release and a new session, then run
   `myce host resume HOST`.

Queue shutdown fences new requests, cancels open HTTP observations and long
polls, and lets an already committing SQLite transaction finish; batch attempts
on other hosts reconnect unchanged. The journal reports `event=queue_shutdown`
phases `fenced`, `api_draining`, `api_closed`, `storage_wait` and
`storage_closed`. The ten-second HTTP stop budget closes sockets on expiry; it
does not prove storage closure.

How hosts are chosen, how services verify a release, and every failure code are
in [fleet upgrade internals](reference/fleet-upgrades.md).

### Checkpoint work during a normal upgrade

When `myce status --history --json` shows that the active normal upgrade owns
a host's natural drain, the release operator can request a stop for eligible
attempts on that host. Use the operation ID and host from that status. The CLI
and the running queue must both support this action.

```sh
myce fleet checkpoint --operation OPERATION --host HOST
```

The queue selects started, resumable deadline and experiment work with fresh
worker contact and available checkpoint storage. Production and non-resumable
attempts keep running. The action uses the planned-maintenance stop and
checkpoint grace, then requeues interrupted work under the same job ID with
its saved progress, maintenance resume priority and retry accounting. Keep
waiting on the same job. A repeated request during that drain returns the
original stop receipts without moving the deadline or selecting more work.

In the operation's `stop_requests`, `reason: operator_checkpoint` identifies
each requested attempt and its progress at request time. The receipt records
intent. The queue waits for exact release before allowing the worker update,
even if takeover proof returns while cleanup is pending. With that release
settled, the same operation continues on its signed release and normal urgency.
An operator-owned drain or a changed maintenance policy cannot authorize this
action. If another maintenance action takes ownership during the rollout, the
rollout stops with `maintenance_changed` and keeps that operator's policy.

### Upgrade one worker

Use `myce fleet upgrade --host HOST` to bring one installed worker onto the
approved release without waiting for the next full rollout, for example a host
that a rollout deferred or one whose long-running work kept it behind (#2140).
It is the same operation as a full rollout, restricted to that host's worker
service:

```sh
myce fleet upgrade --host HOST                    # the approved release
myce fleet upgrade --host HOST --release vX.Y.Z   # name it explicitly
```

- **The same path.** Steps 2 to 7 above run for the selected worker only:
  takeover proof, the brief cutover fence, the signed binary swap, the health
  check, the `worker_start` probe and fix forward. Running attempts, including
  production and non-resumable ones, keep their process, attempt and session.
  When takeover can't be proved, the host takes the ordinary natural wait
  (step 3), with the reason in `wait` and `takeover_wait`. The same explicit
  [checkpoint action](#checkpoint-work-during-a-normal-upgrade) applies to a
  scoped operation's natural drain.
- **Nothing else changes.** Every other host, including the queue's, is listed
  as `skipped` with `wait: not selected (--host HOST)`. They get no
  instruction, drain, fence or probe, and keep their processes, releases and
  maintenance policy. The queue service is never replaced, even when HOST is
  the queue's host; only a full `myce fleet upgrade` updates it. A drain or an
  owed start check that an earlier operation left on another host stays
  recorded, so the next full rollout still adopts it.
- **Refusals.** It refuses with `fleet_host_no_worker` when HOST has no
  installed worker. It refuses with the worker's own code
  (`fleet_worker_unmanaged`, `fleet_worker_runtime_unavailable`,
  `fleet_worker_target_incompatible` or `fleet_worker_downgrade_refused`)
  when that worker can't be updated now. The message names the worker and the
  missing proof. Other hosts' proofs don't affect it.
- **One operation at a time.** A scoped operation is an ordinary fleet
  operation: rerunning the same request returns it, and any other request
  (another host, a full rollout, a different release or urgency) is refused
  with `fleet_upgrade_target_conflict` until it completes or stops. `myce
  status` shows it with `host=HOST`.

Check the result as for a full rollout: the host is `complete`, `myce status`
lists the worker on the new release, and its running attempts kept their
attempt numbers.

### Verify the installed consumer skill

After cutover, read the running queue's release from the same authenticated
operator shell used for the rollout after-check. This command requires `jq`.

```sh
queue_status=$(myce status --json) &&
  printf '%s\n' "$queue_status" | jq -er '.queue_release.version | strings | select(length > 0)'
```

On each machine and account that supplies the skill to agents, set
`queue_release` to that exact version and `myce_bin` to the absolute path of the
installed executable from the signed release for that machine. If the executable
needs updating, use the published artifact for that version and verify its
SHA-256 against the signed `release.json`. Run the check as the account whose
agents load the skill. `skill status` reads the default agent homes and shows
each copy's state, installed version and binary version. If agents load the
skill from other directories, pass the complete list of skill directories after
`--json`.

```sh
(
  set -e
  : "${queue_release:?Set this to the running queue release}"
  skill_status=$("$myce_bin" skill status --json)
  printf 'queue release: %s\n%s\n' "$queue_release" "$skill_status"
  printf '%s\n' "$skill_status" | jq -e --arg release "$queue_release" '
    length > 0 and all(.[]; .state == "current" and
      .installed_version == $release and .binary_version == $release)
  ' >/dev/null
)
```

If the check fails, verify the binary version before installing the embedded skill.
Use the same directory arguments, if any, for install and status.

```sh
: "${queue_release:?Set this to the running queue release}" &&
  "$myce_bin" version --expect-version "$queue_release" &&
  "$myce_bin" skill install
```

The ordinary install fills missing folders, repairs malformed skill markers
and advances older, unedited managed copies. Automatic refresh advances by
release version and leaves equal or newer copies in place. Development builds
skip automatic refresh.

For a deliberate rollback, same-release reinstall, or replacement of a symlink,
edited or unmanaged copy, inspect `skill install --replace --dry-run` with the
same verified binary and directories. The account owner or operator can then run
`skill install --replace`. Upgrade or retire executables that predate the
refresh guard because they can still overwrite a newer skill. Rerun the check
after repair. Claim a skill update in the release notes only when the check
passes for every account and directory agents use. Keep the output private
because it includes local paths.

## Production leases

Queued production jobs are protected without a lease, including stages
submitted with `after:` that still wait on their upstream (#1374); that
protection ends when the stage runs, is cancelled or its upstream fails. A
project opens a lease only for production stages it cannot submit ahead, so
maintenance never breaks an in-flight pipeline (#1009):

```sh
myce fleet lease open --project P --key RUN --for 4h --platform cuda --memory-gb 24
myce fleet lease close --project P --key RUN
myce fleet lease list
```

Python: `client.open_production_lease(project, key, "4h", stages)`,
`client.close_production_lease(project, key)`, `client.production_leases()`.
HTTP: `POST /api/production-leases` (`project`, `key`, `ttl`, optional `stages`),
`DELETE /api/production-leases/PROJECT/KEY`, `GET /api/production-leases`.

Each stage carries the placement fields of a job (`needs`, `allowed_machines`,
`excluded_machines`); without stages the lease covers any host the project may
use. Reopening the same key renews it with a new expiry. The lease always ends
on its own; the project picks the duration. It grants no priority and reserves
no capacity. While it is open:

- `myce host drain` of an enabled host refuses with HTTP 409
  `production_work_open` when that host is the last enabled one able to start a
  lease stage or a queued production job (a stage waiting on `after:`
  included). `myce host status HOST` shows the
  same reason as `production_blocker`. `myce host disable` remains the explicit
  out-of-service action and is not refused.
- `myce fleet upgrade` leaves that host pending with admission open, as above.

## Preserve accepted work evidence across a release

Accepted durations and memory peaks remain in the queue's `work_observations`
records. Keep the database and ordinary backup/release checks; restarting a
queue must preserve those records and revalidate worker identity before reuse.
The status wire name `work_curves` remains for adjacent-release compatibility
(MY-42); it contains accepted history rather than fitted predictions. Learning
and memory-invalidation ledger entries remain part of evidence retention.

## Reclaim a live worker's caches

Run on the worker host under the service account. Use the running worker's
state directory, which defaults to `~/.local/share/mycelium/worker/state`
for an installed worker.

```sh
myce worker cache prune --state-dir ~/.local/share/mycelium/worker/state
myce worker cache prune --state-dir ~/.local/share/mycelium/worker/state --apply
```

The first command previews eligible entries and their allocated bytes in JSON.
`reclaimable_bytes` sums the preview's entry estimates. Hard links can make the
sum larger than the space those entries would free.
`--apply` rechecks eligibility and reclaims all entries that pass, even when the
worker has free space and its caches are within budget. The worker keeps running.
Use the command once per worker state directory on hosts with multiple workers.

The pass covers cached file blobs, shared inputs, model snapshots, recoverable
resident models, prepared environments, and the worker-owned Go compiler cache.
It keeps referenced or pinned entries, entries with active readers or builders,
and model and shared-input copies whose recovery source cannot be confirmed.
Package-manager downloads stay under their package managers' own pruning policy.
Control state, checkpoints, attempts, and the queue's file store are outside
the worker cache prune.

Check `warnings` for entries the worker could not inspect or remove.
`reclaimed_bytes` is the observed increase in free space on the affected volumes.
Hard links and concurrent writes can make it differ from the entry estimates.
If the queue is unavailable or too old to answer a reference check, the worker
keeps the affected entry.

## Queue maintenance

All commands use the authenticated queue and run as an ordinary account.
On an enrolled machine they read installed authority and keep its certificate
pin, like `myce status` and `myce cancel`, so no operator token handling is needed.
For owner writes, use the queue-host `--config <installed-queue-config>` route in
[live project policy](#change-live-project-policy). Never source env files or set `MYCE_TOKEN` by hand. Explicit
`--queue`/`--token`, `MYCE_QUEUE`/`MYCE_TOKEN`, `--config` and `--joining-file`
still select the endpoint or authority.
Use the physical host ID shared by all device workers:

```sh
myce host drain HOST --wait --timeout 30s
myce host disable HOST --stop --wait --timeout 30s
myce host status HOST
myce host budget HOST --dry-run
myce host budget HOST --memory-budget-gb GiB
myce host rebase-memory HOST
myce host placement HOST --last-resort=true
myce host placement HOST --last-resort=false
myce host role HOST --role node|services|interactive
myce host resume HOST
```

The role (MY-45) selects how host RAM capacity is measured; see
[host roles](reference/host-capacity.md#host-ram-admission-and-ceilings). It
defaults to `node`, applies while the host stays enabled, and keeps any drain.

Use `myce host budget HOST --dry-run` to see the current room and its
operands on a dedicated host, or the measured-basis preview of a shared-host
allowance. It reads queue status without changing policy or requiring a
drain. A positive `--memory-budget-gb` sets a manual cap on a dedicated host.
Use `--memory-budget-gb 0` while drained or disabled to return to live
admission alone. Shared hosts retain a positive allowance.

After a lasting change to a host's idle RAM footprint, use the
owner-authorized `myce host rebase-memory HOST` while the host is drained or
disabled. Keep the worker checked in and the host drained for an hour of
qualified idle readings. The prior idle margin and RAM owners' hold remain in
force while samples accumulate. Brief delivery delays and worker-session
changes preserve progress. A gap longer than the fleet freshness limit pauses
the count until qualified samples return. Confirmed activity restarts the hour
and retains the highest qualified reading so far. Resuming early cancels the
pending rebase.

Run isolated probes and operator test commands through `myce dev` or
`myce dev -- COMMAND`. While that runtime runs beside the managed worker,
its host RAM readings stay available for live pressure checks and are excluded
from external memory history and idle rebase qualification. Close the dev
runtime before starting a continuous rebase window.

Use `myce host status HOST` to read `external_memory.rebase_progress`
while the request is pending. It reports qualified time and the last reset and
delivery issue, with the worker, receipt and processing times, prior qualified
sample, and gap limit. Settlement clears `external_memory.rebase_requested_at`
and sets `external_memory.rebased_from` to the start of the new baseline.
Then use `myce host resume HOST` to resume admission. The new
window retains the measured idle peak, and an existing RAM owners' hold uses
the peak from the fresh evidence. Any later higher idle reading counts
immediately. A reserve change is already reflected on check-in.

### Set a queued job's host RAM charge and limit

```sh
myce job resize --project NAME --host-memory-gb 11 --by REQUESTER --reason 'measured host RAM use' JOB_ID...
```

Use full job IDs and the owning project. The value in GiB becomes both the
scheduling charge and the hard limit for subsequent attempts. Placement still
requires the charge to fit in live room and within any configured cap. IDs, submission keys, priority and dependencies are
preserved. Submitting the original spec again with its key adopts the resized job.

All IDs are checked and updated in one transaction. An assigned, active or
unreleased attempt returns `job_resize_attempt_live` with its job ID and the
batch is refused. The job ledger records the old and new values, reason and
operator-asserted requester. Use the same installed authority as host maintenance.
Resize already materialized fan-out pieces by their queued child IDs.

### Exclude components with a selector

```sh
myce exclude add 'host=compute-a;devices=0' --reason 'driver investigation'
myce exclude add 'host=compute-a;devices=0,1' --reason 'reserve two cards'
myce exclude add 'host=compute-a;kind=gpu' --reason 'keep CPU capacity available'
myce exclude add 'platform=xpu' --reason 'platform maintenance'
myce exclude add 'platform=cuda' --reason 'reserve CUDA fleet capacity'
myce exclude add 'kind=gpu' --reason 'reserve all accelerators'
myce exclude add 'host=compute-a' --reason 'host maintenance'
myce exclude list
myce exclude remove 'platform=xpu'
```

Quote selectors containing `;`, and remove an exclusion with the durable
selector that `exclude add` or `exclude list` prints. Selector forms, how
exclusions combine with drains and budgets, attribution and the API are in
[exclusion semantics](reference/queue-maintenance.md#exclusion-semantics).

### Set aside one accelerator

```sh
myce host device disable HOST DEVICE --reason "recurring driver faults"
myce host device enable HOST DEVICE
myce host status HOST
myce status
```

`DEVICE` is the displayed inventory ID or its stable `identity` from
`myce host status HOST`; prefer the identity when ordinals may have changed.
Disabling a device preserves started work and needs no worker restart; enabling
it does not resume a drained host. `myce host placement HOST --last-resort=true`
ranks the host after ordinary hosts. Last-resort placement alone remains a
preference. To protect an interactive host from batch, test, CI, rollout and
eval work, enable its measured shared profile (which implies the interactive
role and last-resort placement); see [shared hosts](reference/shared-and-polite-hosts.md#shared-interactive-hosts).
An already profiled host acquires these exclusions on queue upgrade without a
policy change. Confirm with `myce host status HOST`; retain its measured reserve
and budgets. `myce host placement HOST --last-resort=true` is sufficient only
when that profile is already enabled. See
[device maintenance, placement and drain semantics](reference/queue-maintenance.md#device-maintenance-placement-and-drain-semantics),
including what `--wait` requires and how drains treat preparations.

## Check an installed worker's extension

Run locally on the enrolled worker with its queue running:

```sh
myce extension check --gpu xpu --device 0 --digest SHA256 example@1
```

Runtime checks read authority (including the certificate pin), `host_id`,
`state_dir/extensions` and `environment_cache` from the installed worker config.
Use `--config FILE` for a custom installation. An explicit `--host` must match
the installed worker. Explicit `--root` and `--environment-cache` override the
local defaults. Authority flags work as for other installed commands. Select
what to qualify with `--gpu` and, for GPUs, `--device`. For CPU checks use `--gpu cpu` without a device.
A different `--root` warns that the live worker is not qualified by that check.

For local development without installed worker settings, use `myce dev` for
automatic local defaults and omit `--host`. A successful check is evidence only
for the selected extension digest, target and hardware/driver fingerprint.
See [extension authoring](adapter.md#install-and-qualify) and the
[check guidance](adapter.md) for preparation and replay criteria.

Add `--reserve` to withhold unrelated new work on the selected physical device
while the check drains, runs and cleans up:

```sh
myce extension check --reserve --owner validation-agent --reason 'driver qualification' --gpu xpu --device 0 example@1
```

The owner defaults to the local OS username; the reason defaults to `extension
qualification`. Each work-type check acquires its own reservation in the same
transaction as its keyed job submission. A CPU check reserves the whole host.
Existing Started work finishes first. Reservations do not promote checks above
production, grant qualification, bypass independent maintenance or cancel work.
The queue owns release even if the CLI disconnects. Inspect `myce reserve list`
after a caller restart; do not clear the hold merely because the caller exited.
`--max-lifetime` defaults to `2h` and accepts at most `24h`; see [expiry](reference/queue-maintenance.md#validation-reservation-semantics).

### Reserve a host or its devices for an existing validation job

```sh
myce reserve add 'host=compute-a;devices=0' --id driver-check --job JOB_ID --owner validation-agent --reason 'driver qualification' --max-lifetime 2h
myce reserve add 'host=compute-b' --whole-host --id host-check --job OTHER_JOB_ID --owner validation-agent --reason 'host validation requires host-wide isolation'
myce reserve list
myce reserve list --id driver-check
myce reserve release driver-check --if-revision 1 --reason 'validation abandoned; inspect retained execution custody separately'
```

`reserve list` shows unreleased reservations. Use `--id` to verify a specific
reservation's release, or `--history` to include all retained released records.

`reserve add` binds one existing single batch job/check before enabling admission
policy. For a GPU extension check, the CLI narrows a host-only selector to the
check's explicitly selected device. An unselected check requires an explicit
device selector. Use `--whole-host` with a host-only selector only when the check
needs host-wide isolation, and explain why in `--reason`. CPU checks and ordinary
validation jobs retain their authored scope. This CLI default does not edit
existing reservations or change the API's explicit selector contract.
It resolves the same stable physical identities as `exclude`, accepting
one host, its explicit devices, `host=HOST;kind=gpu`, or
`host=HOST;platform=PLATFORM`. The bound job must fit a selected target and is
then restricted to that target. Unknown jobs, dependencies/fan-outs, incompatible
targets, overlapping active reservations, and another reservation for the same
job are rejected.
The reservation admits only the bound job through its own fence; all ordinary
priority, memory, isolation, qualification, maintenance and cleanup gates remain.
Production work already running is never displaced by a validation reservation.

Binding rules, release conditions, `expired` versus released, and the
reservation API are in
[validation reservation semantics](reference/queue-maintenance.md#validation-reservation-semantics).

## Change live project policy

`queue --project-config` (and `dev --project-config`) bootstraps project settings
only before the first policy is stored. After first boot, the persisted SQLite
policy is authoritative. Editing the config and restarting or reinstalling the
queue no longer changes live policy or advances its revision.

`myce policy get` resolves installed worker authority, then queue authority.
From the release containing #1079, policy and model writes use the same
installed-authority resolver and preserve its certificate pin, including when
legacy endpoint/credential environment variables are present.

The supported owner-write route is on the queue host, using the installed queue
configuration. Run as the account allowed to read that configuration and its
credential references. Export the current policy, edit its `projects` mapping,
and import it using the revision printed by the export:

```sh
myce policy get --yaml --config <installed-queue-config> > policy.yaml
# Edit policy.yaml, then replace N with the exported revision.
myce policy set policy.yaml --if-revision N --config <installed-queue-config>
```

The CLI reads the credential reference internally; the operator handles no
credentials. The configured queue endpoint is retained (including a queue's
installed HTTP endpoint); an installed joining authority retains its HTTPS pin.
An HTTPS owner write without provisioned trust refuses with
`owner_authority_unpinned`; missing or unreadable authority refuses with
`owner_authority_unavailable`. Ask the installation owner to restore authority.
Never source env files or set `MYCE_TOKEN` by hand, and never extract a joining
token into environment variables. These are not supported operator workarounds.

Other owner-scoped writes use the same route, for example
`myce host drain HOST --config <installed-queue-config>`. Enrollment still
uses provisional shared authority; this CLI route does not introduce separate
server-side roles or grant authority to an unenrolled machine.

The same file carries the optional `models` mapping (permitted repository
patterns, per-snapshot `max_bytes` and `free_floor_bytes`) for
[declared model snapshots](files.md#declared-model-snapshots-553). Keep the
deployment's values there, not in Git.

Memory sizing is automatic. The priority policy controls tier ordering.
[Memory admission](reference/memory-mechanisms.md) describes sizing and limits.

If the revision is stale, export again and reconcile the newer policy before
retrying. See [owner priority policy](scheduling.md) for the full
import/export contract, including replacing or clearing project settings.

Host production holds use the same export and import. The export's `hosts`
mapping is the live host policy. A hold is device-scoped
([production hold](jobs.md#production-hold-on-a-gpu-host)); the policy API
refuses a hold without `production_hold_scope: device`:

```yaml
hosts:
  example-host:
    production_hold: true
    production_hold_scope: device
```

The change takes effect on the next planning decision. `queue --host-config` only
seeds host policy. A restart with the last accepted startup file keeps the
live policy; a different startup file is refused, so edit host policy with
`myce policy set`, not the file.

## Queue history retention

See [retention](retention.md#job-records) for expiry eligibility, custody, retained summaries and keyed replay.

Deleted SQLite pages are reused. Retention bounds full history by age, not total
bytes: permanent key digests and unresolved custody still accumulate. To reclaim
physical disk space, stop the queue through normal maintenance, take a verified
local backup, and compact the stopped local database using SQLite `VACUUM`.
Never open a NAS copy with SQLite or compact the running queue. Check free space
first: compaction needs room for a second database. Preserve the verified backup
until the compacted database passes `PRAGMA integrity_check` and reopens normally.

## Shared checkpoint purge

Schedule recurring storage-local reclamation of the children of
`.myce-expired-checkpoints` under the shared checkpoint root. Workers place a
job folder there only after the existing [settled expiry](files.md#resumable-jobs)
check passes. Keep the purge directory itself in place and dedicated to Mycelium
handoffs. On a NAS, use the storage server's local filesystem for the purge.
Deleting through the SMB mount sends the files to the share's recycle bin.

The storage operator verifies that the service can create entries there and that
each scheduled purge reclaims storage. If reclamation stops, the purge directory
grows even though the queue reports `checkpoint_expired`. Diagnose a handoff
failure in the worker log or a growing `checkpoint_expiry.waiting` in the
queue's storage status. During a mixed rollout, the updated queue gives expiry
tasks only to workers that support the handoff. Until the queue updates, older
queue and worker pairs can still perform direct mounted-share expiry.

## Queue backup, restore and relocation

Mycelium has one SQLite writer. Queue loss stops submissions, new starts,
acknowledged cancellation and queue-mediated routing. Running commands may
continue, subject to their inputs and external dependencies. Moving the queue
changes its failure domain; it does not provide automatic failover or replicated
availability. Keep the database on a local filesystem, not a network share.

Use the installer, service manager, a verified stopped-state backup and SQLite
integrity checking. There is no `myce backup` or `myce restore` command.
Rehearse on an isolated queue fixture before an authorized cutover. Measure disk
headroom, transfer and verification time, and restore/rejoin time for the actual
roots; derive downtime and recovery expectations from that rehearsal.

### Queue-only rollback to the previous release

Under [MY-42](DECISIONS.md#my-42) only the previous release can read the
current queue database. The current release and r6.10 both persist
`myce-normalized-state-v3`, so rolling the queue back needs no conversion:

1. Stop the queue service and prevent its supervisor from restarting it. Verify
   the queue process is gone. Preserve the complete stopped generation described
   below. Keep worker spools, joining identity, file store and configured roots
   in place; workers can reconnect with their existing sessions and custody.
2. Start the exact previous queue binary with the preserved config and roots,
   using the existing installation's release-replacement procedure. Verify the
   expected job IDs, pending custody and worker reconnection before resuming
   submissions. This is an operator-directed queue rollback; it does not
   downgrade or restart workers. Normal restart grace and attempt fencing apply.

Starting the current release again resumes on the same database. The adjacent
release test (`scripts/upgrade-compat.py`) pins the previous release's source and
exercises both directions. Releases older than the previous one are refused at
startup with `unsupported queue persistence format`; their converters, including
the r6.9-to-r6.8 `myce queue downgrade`, live only in source history (r6.10,
`302620cacaace8a16e7ed424e1183dbb10f46414`). Never restore only an old DB while
leaving a mismatched generation of referenced files.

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
   backup sleep argument is not a bandwidth limit; see [I/O controls](reference/queue-io.md#standard-systemd-policy).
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

Direct-endpoint workers can use the supported saved-config overlay:

```sh
myce install worker --config WORKER_CONFIG --queue NEW_QUEUE_ORIGIN --dry-run
myce install worker --config WORKER_CONFIG --queue NEW_QUEUE_ORIGIN
```

For pinned workers, changing saved `queue` alone is insufficient: their service
uses `--joining-file`. Discovery can locate the preserved identity during a
running worker's reconnect or on restart. Rehearse with discovery unavailable
too: export a mode-0600 private invitation from the preserved identity
using `myce invite --private-file --identity-dir IDENTITY_DIR --queue NEW_TLS_ORIGIN
--out NEW_AUTHORITY`, transfer it privately to a persistent worker-local path,
and verify before installation:

```sh
myce status --joining-file NEW_AUTHORITY --queue NEW_TLS_ORIGIN
myce install worker --config WORKER_CONFIG --joining-file NEW_AUTHORITY --queue NEW_TLS_ORIGIN --dry-run
myce install worker --config WORKER_CONFIG --joining-file NEW_AUTHORITY --queue NEW_TLS_ORIGIN
```

Keep the original authority until recovery is verified. Refresh saved CLI,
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

## Shared queue cutover and rollback

Stage 3 of the [shared queue design](design-queue-beyond-one-host.md#shortest-path-from-today)
([#1176](https://github.com/1kuna/mycelium/issues/1176)) moves queue authority
from the single SQLite queue to the PostgreSQL authority, and back if needed.
Two commands do it. Both reuse the stage 1 row changes: cutover imports one
consistent snapshot as ordinary changes, and rollback replays the committed
changes with the same code every member uses.

```sh
myce queue cutover  --db DB --checkpoints CHECKPOINT_ROOT --file-store FILE_STORE [--verify-only] [--acknowledge DIGEST] AUTHORITY
myce queue rollback --db NEW_DB --checkpoints CHECKPOINT_ROOT --file-store FILE_STORE [--acknowledge DIGEST] AUTHORITY
```

`AUTHORITY` is `--shared-authority DSN --shared-authority-password-file
PASSWORD_FILE`. Both commands and every member use the same pair. Cutover and
rollback also read the DSN from `MYCE_SHARED_QUEUE_PG_DSN`.

- **DSN.** Use `host=DB_HOST port=DB_PORT dbname=DB_NAME user=DB_USER`. The
  host can be a local socket or a LAN address. A DSN that contains a
  password is refused.
- **Password file.** It holds the database password on one line and must be a
  private regular file (`chmod 600`). Write it from the private credential
  store without displaying it. The password never appears in argv, the
  environment, logs or status output, so jobs cannot inherit it.
- **TLS.** With no `sslmode`, the connection uses TLS when the server offers it
  and plaintext when it doesn't. It does not verify the server certificate.
  To require verified TLS, add `sslmode=verify-full sslrootcert=CA_FILE`.
- **Durability.** Members and both commands refuse a server without `fsync` and
  `full_page_writes`. Members also enforce the identity and coordinator-turn
  checks against a remote server.

Live cutover waits for NAS qualification (#1176). Rehearse first on a laptop
with PostgreSQL `initdb` and `pg_ctl` on `PATH`:

```sh
MYCE_GATE_REQUIRE_POSTGRES=1 go test ./internal/myce -count=1 \
  -run 'TestSharedQueueCutoverAndRollbackRehearsal|TestSharedQueueCutoverVerifiesFileBytes|TestSharedQueueMemberServiceRemoteAuthority'
```

`TestSharedQueueMemberServiceRemoteAuthority` runs the installed command
line of two members against a cluster that listens only on the laptop's LAN
address. The cluster uses scram-sha-256, a password file and TLS. Members
wait for cutover, forward over the LAN and take over after the coordinator
is killed. The second member starts as a worker-only fixture. The test
marks its queue state, copies a joining identity, installs the queue with
the shared catalog, then starts the published service command once using a
stubbed service manager. It checks that the dry run reports a missing lock
companion, the first start serves the original pinned identity, and the
member fetches results from the shared file store after takeover. It also
checks that the password never reaches argv, the environment, logs or a job.

The rehearsal cuts over a single queue running a real CPU attempt, kills the
original queue process, then proves submit, assignment, wait, cancel,
checkpoint resume and verified result fetch through two members. It rolls
back and proves the same six operations on the restored single queue. The
same attempt keeps its number, session and start time across both switches.

**Before you start.**

- Upgrade every worker first. A worker switches its control protocol on its
  own when its endpoint starts answering as a shared member, and switches back
  after rollback. It keeps running attempts and needs no restart.
- Create a fresh, empty PostgreSQL database for the authority.
- Use the file store and checkpoint root that every member will mount. If the
  queue's file store is local today, copy it there first with the
  [consistent copy](#consistent-copy-and-restore) procedure. Pass the copy's
  path as `--file-store` to the cutover and to every member's install.
  Each member may mount the share at its own local path. Members resolve
  upload files and checkpoint folders under their own roots. Each one marks the
  output-delivery and checkpoint roots it delivers to with an empty entry under
  `.myce-destinations/`, so a successor still publishes pending NAS deliveries.
  Leave that folder in place: a delivery that no member can match to its root
  fails with `NAS destination configuration missing or changed`.
- [Preserve one complete generation](#preserve-one-complete-generation). The
  commands do not move the joining identity, configuration, model catalog or
  the per-host idle history beside the database.
- [Install the members](#install-the-members) before the cutover. They wait,
  so they can be installed while the single queue still serves.

### Install the members

Run a member on every host that runs a worker, plus any other host that
should be able to coordinate. A member is the ordinary queue service with a
shared authority. It uses the same signed-release upgrade path and keeps its
settings across reinstalls.

1. Upgrade the host to a release with shared members.
2. Write the password file, mode 600.
3. If workers or clients use joining files, copy the original queue's joining
   identity directory privately to the member's identity directory before its
   first start. By default this is the member's `DB.joining`. Every member
   then serves the same pinned TLS identity, so existing invitations verify.
   A member without the copy creates its own identity, and joining clients
   refuse to use it.

   On a host with no queue yet, the copy creates the member's state directory,
   so first mark that directory as current state. Otherwise the install
   refuses it with `legacy_state_present`. The default state directory is
   `~/.local/share/mycelium/queue/state`, which holds `myce.db`:

   ```sh
   mkdir -m 700 STATE_DIR && (umask 077 && printf 'v3\n' > STATE_DIR/.myce-format)
   cp -Rp ORIGINAL_DB.joining STATE_DIR/myce.db.joining
   ```

   Copy the whole directory, including its own `.myce-format`.
4. If the original queue uses an environment catalog, make its complete
   tree available once on the shared mount. If it's already there, use it
   in place. Keep paths relative to the catalog in the same layout, including
   lock files, their companion manifests, and any referenced binaries.
   Absolute references must also resolve on each member. Use the member's
   local mount path in `--environment-config CATALOG_PATH` when installing.
   The installer reads the catalog and its dependencies before activating
   the queue. If the original queue has no environment catalog, omit the
   flag.
5. Install the queue service. `--queue` is this member's own address, which
   the other members use to reach it while it coordinates:

   ```sh
   myce install queue --nas NAS_PATH --listen 0.0.0.0:7331 --queue http://MEMBER_ADDRESS:7331 \
     --file-store FILE_STORE --checkpoints CHECKPOINTS --environment-config CATALOG_PATH \
     --shared-authority 'host=DB_HOST port=DB_PORT dbname=DB_NAME user=DB_USER' \
     --shared-authority-password-file PASSWORD_FILE --dry-run
   ```

   Check that the `Command:` line shows `--file-store FILE_STORE`, the shared
   authority and, when configured, `--environment-config CATALOG_PATH`. Then
   run it again without `--dry-run`. Use the same
   `--nas`, `--checkpoints` and `--file-store` as the cutover. The file store
   path must be absolute. A reinstall without these options keeps them, and
   `--file-store ''` returns to the default beside the database.
   `--shared-authority ''` returns the service to a single queue. The
   catalog path is separate from the worker's environment root.

   On the original queue host, install the member only after the cutover,
   with the same `--db`. The fenced database is that member's copy. On every
   other host, use the default new database.

A member started before cutover waits. It never takes an empty authority,
so the cutover can still import. Until a member coordinates, every request
returns 503.

### Preflight without downtime

1. Make a new private directory marked as current state, then copy the live
   database into it. Without the marker, the next step refuses the directory
   with `legacy_state_present`:

   ```sh
   mkdir -m 700 COPY_DIR && (umask 077 && printf 'v3\n' > COPY_DIR/.myce-format)
   sqlite3 DB ".backup 'COPY_DIR/queue.db'"
   ```
2. Run `myce queue cutover --verify-only --db COPY_DIR/queue.db --checkpoints
   CHECKPOINT_ROOT --file-store FILE_STORE`. It hashes every retained input,
   result, file-store checkpoint, pending delivery and frozen bundle that the
   database references. It skips worker-local custody and the configured model
   catalog, whose bytes are not in the store.

Expected output:

```text
files: checked N references, B bytes, 0 problems
verify-only: nothing changed
```

Time this run. The real cutover repeats the same hashing while writes are
held, so this is the hold estimate. **Abort point:** any `file missing` or
`file mismatch` line. Restore those bytes from backup and run the preflight
again. Never delete a reference or a file to make the report clean.

### Cut over

1. Stop and disable the single queue service so its supervisor cannot restart
   it, and verify the process is gone. This holds writes: running attempts
   continue and workers retry, while submissions and new starts wait.
2. Run `myce queue cutover --db DB --checkpoints CHECKPOINT_ROOT --file-store
   FILE_STORE`. It takes the database lock and refuses with `stop the single
   queue before cutover` while anything else holds it. It opens the queue once,
   as a normal restart would, verifies file references as in the preflight, then
   fences the database and imports it in one PostgreSQL transaction.

   Expected output:

   ```text
   files: checked N references, B bytes, 0 problems
   cutover complete: imported sequence 1..K; the single queue database is fenced; start the shared members
   ```

   **Abort points.**
   - Exit 3 with problem lines and `--acknowledge DIGEST` means nothing changed.
     Restore the bytes and rerun, or restart the single queue. Rerun with
     `--acknowledge DIGEST` only when the listed items are knowingly lost; the
     digest accepts exactly that report.
   - `the PostgreSQL authority already holds queue changes` means the database
     is not fresh.
   - `a shared member holds the coordinator turn` means a member started too
     early. Stop it and use a fresh database.
   - If the command is interrupted, run it again. It finishes the same import,
     or prints `cutover already complete`.
3. The original database is now fenced. Single-queue startup refuses it with
   `this database is a shared queue copy or was cut over to the shared queue`.
   It stays a valid member copy at sequence K. Keep it; do not delete it.
4. The installed members replay changes 1..K. One takes the coordinator turn
   and serves; the others forward to it. Install the original host's member
   now (see [Install the members](#install-the-members)). Check that `myce
   status` through a member shows the expected jobs, and that running jobs
   keep their attempt, session and start time. In the rehearsal, the first
   member listens on the original queue's address.
5. Point each worker at the member on its own host. A worker switches
   protocol by itself but reads its endpoint only at start, so this takes
   one worker restart, done as for an [upgrade](#install-and-upgrade).
   - A worker installed with a fleet environment file: set that host's
     `MYCE_QUEUE=http://127.0.0.1:7331`.
   - A worker installed with a joining file: run `myce install worker --config
     WORKER_CONFIG --queue https://127.0.0.1:JOINING_PORT`. This repair verifies
     the local member against the saved pin. A saved loopback address is tried
     before discovery.
6. On client-only hosts, with no member and no worker, set the fleet
   environment's `MYCE_QUEUE` to the comma-separated member list. A worker
   reads the same setting and needs one endpoint, its local member. For example
   `http://MEMBER_A:7331,http://MEMBER_B:7331`. The installed `myce` and the
   Python `Client.from_installed()` then fail over between members with no
   other change ([client failover](development.md#external-client-failover)).
   A joining-file client keeps one pinned address.

### Prove the queue with the original host offline

Do this before taking the original host down for maintenance.

1. Stop the original host's member, or shut the host down. Within one turn
   lease, about 6 s, another member takes over. Running jobs on other hosts
   keep going.
2. From a host other than the original, prove submit, assignment, wait,
   cancel, checkpoint resume and verified fetch. For example, run `myce run
   --key cutover-proof --out DIR -- ...` for a CPU job and check its output.
   Then submit and cancel a second job, and run a resumable job through one
   yield and resume.
3. Exercise a planned handover by stopping the current coordinator's service.
   Exercise a crash by killing the coordinator process. After each, check that
   `myce status` answers through the remaining members and that running jobs
   keep their attempt and session.
4. **Abort point:** if no member coordinates within a minute, check each
   member's log for `event=shared_queue_promotion_failed reason=...` and
   `event=shared_queue_maintenance_failed reason=...`. To return
   to the single queue, use [Roll back](#roll-back).

Before issuing project-scoped credentials on a shared queue, update every
member to a release that recognizes the credential replication format. The
first issuance activates that format permanently for the shared authority,
including when every credential has been revoked. Older members cannot
rebuild from a snapshot in the new format or take the coordinator turn.
If reverting to an older release after issuance, use the current binary to
restore the single-queue database via the rollback below. Older binaries
can open that database and leave the credential rows intact. Scoped clients
can authenticate again when a supporting binary returns.


### Roll back

1. Run `myce queue rollback --db NEW_DB --checkpoints CHECKPOINT_ROOT
   --file-store FILE_STORE`, where `NEW_DB` does not exist yet. It first takes
   the coordinator turn permanently. Members stay up but refuse every decision,
   and a coordinator mid-write cannot commit. It then replays every committed
   change into a staging copy, verifies file references, and publishes `NEW_DB`
   by an atomic rename.

   Expected output:

   ```text
   files: checked N references, B bytes, 0 problems
   rollback complete: shared writers fenced; restored sequence 1..H into NEW_DB; start the single queue on it
   ```

   **Abort points.**
   - `NEW_DB already exists` means you named an existing database, which may be
     an older one. Choose a new path. The command only restores from the
     authority's latest commit and never reads a backup.
   - Exit 3 with problem lines means the fence holds and nothing was published.
     Fix the bytes or acknowledge the digest, then rerun. A rerun keeps the
     fence and replays again.
2. Stop the members. Start the single queue on `NEW_DB` with the preserved
   identity, configuration, file store and checkpoint root. For an installed
   queue, reinstall with `--shared-authority '' --db NEW_DB`. Workers switch back
   on their own. Verify jobs, running attempts and worker reconnection before
   resuming submissions.
3. **Never start the pre-cutover database or a backup older than the last
   shared commit.** It would lose acknowledged jobs, results, cancellations and
   custody. The pre-cutover database refuses single-queue startup for this
   reason.
4. A fenced authority never serves again. To cut over later, start from a
   fresh PostgreSQL database.

## Monitoring and failures

`myce status`, the HTML page and `GET /api/status` show queue projections with
redacted job specifications. Use [typed status](status.md) for holds,
eligibility and last-reported allowance. Inspect exact jobs/logs separately when
authorized. Status and logs require the privately configured queue credential.
Never put that token in URLs or copy private payloads into reports.

Worker scratch, failed-attempt folders and installer `.Trash` copies follow
[worker scratch retention](reference/worker-caches.md#worker-scratch-retention):
superseded released attempts are collected on the next sweep; recover a failed
or cancelled job's partial outputs from its current attempt's
`job-files/JOB/ATTEMPT` before the configured file-retention deadline (default
`72h` after the job finishes; set `--file-retention`, `0` keeps files until
release) or explicit release. The former fixed 24-hour scratch promise is retired; unknown/unreleased
data stays protected. For a slow queue, capture
[live queue profiles](reference/queue-maintenance.md#opt-in-live-queue-profiling)
and read the [queue timing log lines](reference/queue-maintenance.md#outages-and-control-timing).

### Detached owner startup failures

Installed workers launch detached attempts in an independent manager scope. The CLI validates that exact attempt identity separately from the worker
service allowlist. An exiting service entry point (or its reaped Linux launcher)
can publish `custodian_startup_failed` only before the first custodian snapshot,
which is committed before staging or payload execution. Normal adoption and
completion then acknowledge the exact attempt's refusal and release, including
accepted cancellation. An existing snapshot, even corrupt, retains custody.

A missing snapshot or absent scope alone is not release proof. Preserve the
request and diagnostics, diagnose through the read-only worker journal and
custodian log, and leave recovery to the rollout owner. Restarting an unchanged
worker or deleting its request does not repair a startup refusal. Older failed
launches without a positive refusal receipt remain unresolved custody; upgrading
alone does not prove their release.

On Darwin, read the private `custodian-ID.startup.json` in the worker spool's
sibling custody directory after a startup failure. It correlates the execution
with the launchd bootstrap result, observed registration and exit or signal
when available, snapshot status, and up to 8 KiB of stderr. The
worker collects these before removing the launchd job and retains the receipt
after release cleanup. Missing process status leaves the exit unknown. Keep
the receipt private and remove it after the investigation no longer needs it.

### Recover the legacy pre-entry refusal

`resolve-native` cannot resolve an old detached launch without a finished result.
For the exact Linux pre-entry failure above, the release operator may use a staged
patched binary as the ordinary worker account during an authorized offline window:

```sh
NEW_MYCE resolve-custodian-startup --state-dir WORKER_SPOOL --custodian-id CUSTODIAN_ID
```

Preserve the worker spool and its sibling custody directory first. Stop the worker
through its service manager only when authorized, preserving all other running
work. Select each exact custodian ID from its saved assignment, not a job ID.
The command exclusively locks the offline spool and that owner. It requires one
matching request/assignment, no snapshot (including corrupt or symlink entries),
no attempt staging or execution custody, and exactly the legacy timestamped CLI
refusal in its private log. It verifies that systemd reports the scope not found
with no job/cgroup, no same-account process has the exact owner ID in its arguments,
and no request/log descriptor remains open (`lsof` required). Inspector failures,
extra log output, active launchers and any ambiguity retain custody. Absence now
does not assert a scope never existed: the scope preceded the refused CLI entry.

If account-wide `lsof` reports inaccessible mounts or protected processes,
its refusal means inspection is incomplete, not that a target handle was found.
Do not stop unrelated services or hide its warnings. On Linux the operator can
explicitly use existing non-interactive sudo inspection authority:

```sh
NEW_MYCE resolve-custodian-startup --state-dir WORKER_SPOOL --custodian-id CUSTODIAN_ID --privileged-inspection
```

Recovery remains in the ordinary account with all existing locks and identity,
refusal, scope, launcher and snapshot fences. Only the signed binary's internal
read-only inspector runs through `sudo -n`. It scans kernel descriptor and mapping
metadata across process owners for the exact regular request/log device and inode,
including hard links, renamed/unlinked handles and closed-descriptor mappings.
It reads no configuration or file contents and performs no signal, write or queue
operation. Any matching PID/descriptor/mapping, incomplete inspection, replaced
target, unavailable sudo authority or invalid inspector response retains custody.
The default inspector remains strict; no mount warning is ignored. Have a holder's
owner finish its operation, then repeat the supported command. A diagnostic's
empty inventory alone is not a recovery receipt.

Success publishes the evidenced `custodian_startup_failed` no-execution outcome
for that request. It never changes queue state, progress, checkpoints, cancellation
or maintenance, and never launches/signals work. Restart the patched worker through
the authorized service manager; ordinary exact-attempt completion requeues the
experiment without charging a lost execution, keeps its checkpoint/progress, and
finishes an accepted cancellation. Verify exact old-copy release and the freed
allowance in queue status before claiming recovery. Preserve evidence on refusal;
do not delete custody or substitute operator assertions. Repeated recovery after
success refuses the existing snapshot: inspect it and let normal replay finish.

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

## Leftovers from retired managed Docker
<a id="docker-cleanup-custody"></a>

Managed Docker was retired on 2026-11-12 ([MY-49](DECISIONS.md#my-49)). Workers
no longer start, observe or clean up containers, and `myce resolve-docker` is
gone. The one-release CLI grace period has ended: `--docker-host` and
`--container-retention` are unknown flags. During an authorized upgrade,
reinstall (`myce install worker --config ...`) to remove them from an old
service unit before starting the new worker. An old config with
`docker_endpoint` or `container_retention` still loads; those keys are ignored
at read time and omitted on reinstall. They are no longer installer settings.
Historical Docker jobs remain readable through status and the job API (MY-42).

Containers and networks that earlier releases kept as evidence carry the
`myce.attempt` label. Mycelium no longer removes them. Once no record needs
them, the host operator can list them with
`docker ps -a --filter label=myce.attempt` and
`docker network ls --filter label=myce.attempt`, and remove them. Old private
spool files (`*.docker*.json`, `*.cid`) follow ordinary worker retention.

## Other recovery procedures

- **NAS mount lost or slow:** [worker mount recovery](reference/nas-mounts.md#worker-mount-recovery-linux-and-macos);
  Linux boot ordering and `mount-start-limit-hit`: [CIFS boot recovery](reference/nas-mounts.md#linux-cifs-boot-recovery).
- **Accelerator quarantined after driver faults:** inspect and clear with
  `myce device clear-quarantine` per [driver fault quarantine](reference/accelerator-quarantine.md).
- **Completion notifications stopped or a legacy observer is stuck:**
  [completion observer recovery](reference/completion-observer.md).
- **Fleet upgrade stopped:** [failure codes and repairs](reference/fleet-upgrades.md#failure-codes-and-repairs),
  then [rerun](#rolling-fleet-upgrades).
- **Queue check-ins slow under disk load:** [queue disk I/O](reference/queue-io.md).
- **Shared host under owner pressure:** [pressure response](reference/shared-and-polite-hosts.md#pressure-response).
- **File store full:** [file store reference](reference/file-store.md), including
  [early file release](reference/file-store.md#project-owner-early-file-release-465).

## Moved sections

Older links to these anchors land here; each entry points to the section's current home.

- <a id="opt-in-live-queue-profiling"></a>[Opt-in live queue profiling](reference/queue-maintenance.md#opt-in-live-queue-profiling)
- <a id="stored-job-file-retention"></a>[Stored job file retention](reference/file-store.md#stored-job-file-retention)
- <a id="production-file-store-reserve"></a>[Production file-store reserve](reference/file-store.md#production-file-store-reserve)
- <a id="per-project-file-store-quotas-464"></a>[Per-project file-store quotas (#464)](reference/file-store.md#per-project-file-store-quotas-464)
- <a id="parked-native-storage-integration-564"></a>[Parked native storage integration (#564)](reference/file-store.md#parked-native-storage-integration-564)
- <a id="project-owner-early-file-release-465"></a>[Project-owner early file release (#465)](reference/file-store.md#project-owner-early-file-release-465)
- <a id="worker-scratch-retention"></a>[Worker scratch retention](reference/worker-caches.md#worker-scratch-retention)
- <a id="model-master-folder-worker-cache-and-production-reservations"></a>[Model masters and worker cache](reference/models.md#model-masters-and-worker-cache)
- <a id="general-model-servers-and-joint-measurement"></a>[General model servers and joint measurement](reference/models.md#general-model-servers-and-joint-measurement)
- <a id="host-ram-admission-and-ceilings"></a>[Host RAM admission and ceilings](reference/host-capacity.md#host-ram-admission-and-ceilings)
- <a id="optional-privileged-gpu-telemetry-source"></a>[Optional privileged GPU telemetry source](reference/host-capacity.md#optional-privileged-gpu-telemetry-source)
- <a id="root-owned-broker-and-unprivileged-client"></a>[Root-owned broker and unprivileged client](reference/host-capacity.md#root-owned-broker-and-unprivileged-client)
- <a id="admission-and-enforcement"></a>[Admission and enforcement](reference/host-capacity.md#admission-and-enforcement)
- <a id="native-payload-isolation"></a>[Native payload isolation](reference/native-execution.md#native-payload-isolation)
- <a id="cpu-capacity-and-allowances-r1"></a>[CPU capacity and allowances (R1)](reference/host-capacity.md#cpu-capacity-and-allowances-r1)
- <a id="file-and-shared-input-cache-capacity"></a>[File and shared-input cache capacity](reference/worker-caches.md#file-and-shared-input-cache-capacity)
- <a id="environment-cache-capacity"></a>[Environment cache capacity](reference/worker-caches.md#environment-cache-capacity)
- <a id="accelerator-driver-fault-quarantine"></a>[Accelerator driver fault quarantine](reference/accelerator-quarantine.md#accelerator-driver-fault-quarantine)
- <a id="verify-the-loaded-environment-catalog"></a>[Verify the loaded environment catalog](reference/worker-caches.md#verify-the-loaded-environment-catalog)
- <a id="migrate-storage-guards-to-automatic-admission"></a>[Migrate storage guards to automatic admission](reference/migrations.md#migrate-storage-guards-to-automatic-admission)
- <a id="automatic-joining"></a>[Automatic joining](reference/onboarding.md#automatic-joining)
- <a id="private-file-compatibility-and-foreground-join"></a>[Private file compatibility and foreground join](reference/onboarding.md#private-file-compatibility-and-foreground-join)
- <a id="onboarding-storage-and-tools"></a>[Onboarding storage and tools](reference/onboarding.md#onboarding-storage-and-tools)
- <a id="linux-cifs-boot-recovery"></a>[Linux CIFS boot recovery](reference/nas-mounts.md#linux-cifs-boot-recovery)
- <a id="worker-mount-recovery-linux-and-macos"></a>[Worker mount recovery (Linux and macOS)](reference/nas-mounts.md#worker-mount-recovery-linux-and-macos)
- <a id="address-and-network-behavior"></a>[Address and network behavior](reference/onboarding.md#address-and-network-behavior)
- <a id="capability-profile-v0"></a>[Capability profile v0](reference/onboarding.md#capability-profile-v0)
- <a id="invite-and-upgrade-machines"></a>[Invite and upgrade machines](reference/onboarding.md#invite-and-upgrade-machines)
- <a id="polite-part-time-hyphae"></a>[Polite part-time hyphae](reference/shared-and-polite-hosts.md#polite-part-time-hyphae)
- <a id="os-signals-and-limits"></a>[OS signals and limits](reference/shared-and-polite-hosts.md#os-signals-and-limits)
- <a id="shared-interactive-hosts"></a>[Shared interactive hosts](reference/shared-and-polite-hosts.md#shared-interactive-hosts)
- <a id="supported-work"></a>[Supported work](reference/shared-and-polite-hosts.md#supported-work)
- <a id="measure-the-memory-reserve"></a>[Measure the memory reserve](reference/shared-and-polite-hosts.md#measure-the-memory-reserve)
- <a id="configure-deliberately"></a>[Configure deliberately](reference/shared-and-polite-hosts.md#configure-deliberately)
- <a id="pressure-response"></a>[Pressure response](reference/shared-and-polite-hosts.md#pressure-response)
- <a id="qualification-and-laptop-checks"></a>[Qualification and laptop checks](reference/shared-and-polite-hosts.md#qualification-and-laptop-checks)
- <a id="queue-disk-contention-527"></a>[Queue disk contention (#527)](reference/queue-io.md#queue-disk-contention-527)
- <a id="sqlite-backup-and-commit-limits"></a>[SQLite backup and commit limits](reference/queue-io.md#sqlite-backup-and-commit-limits)
- <a id="standard-systemd-policy"></a>[Standard systemd policy](reference/queue-io.md#standard-systemd-policy)
- <a id="laptop-experiment-and-native-acceptance"></a>[Laptop experiment and native acceptance](reference/queue-io.md#laptop-experiment-and-native-acceptance)
- <a id="completion-observer-upgrade-and-recovery-next-release"></a>[Completion observer upgrade and recovery](reference/completion-observer.md#completion-observer-upgrade-and-recovery-next-release)
- <a id="completion-and-health-delivery-acceptance"></a>[Completion and health delivery acceptance](reference/completion-observer.md#completion-and-health-delivery-acceptance)

### Candidate version diagnostics

`myce version --json` (also `--version` and `-v`) is a read-only probe:
it does not refresh installed agent guides. Fleet helpers parse its stdout only.
The local private `fleet-update.json` receipt retains up to 4 KiB of candidate
stderr as `version_stderr`, on success or failure; arbitrary diagnostic text is
not sent in fleet acknowledgements. Older helpers parse combined output, so
candidates must keep version probes free of startup notices when upgrading them.
