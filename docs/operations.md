# Operate Mycelium

- [Install the queue](#install-and-upgrade)
- [Add each other machine](#4-add-each-other-machine)
- [Upgrade the fleet](#rolling-fleet-upgrades)
- [Day-to-day controls](#day-to-day-controls)
- [Recover](#recover)

Run `myce` as the service's ordinary account. Keep the fleet credential
private. Use installed authority for operator commands.

## Install and upgrade

Installation measures the local OS, architecture, hardware, service manager,
network mounts, GPU access, storage and user-session readiness. The saved
config is the authority for later service starts and upgrades. Use explicit
flags only for values the machine cannot observe, such as a queue address,
NAS mount or hardware selector.

### Install the queue

Build the binary on the queue host, provision the private fleet environment,
and run the installer. The preview runs the same read-only checks as the
activation transaction.

```sh
go build -o myce ./cmd/myce
./myce install queue --listen HUB_ADDRESS:7331 --queue http://HUB_ADDRESS:7331 --nas NAS_PATH --dry-run
./myce install queue --listen HUB_ADDRESS:7331 --queue http://HUB_ADDRESS:7331 --nas NAS_PATH
```

The installer validates storage, effective systemd `ExecStart` including
 drop-ins, service identity, GPU access where applicable, bounded rollback and
post-reload readiness before it publishes the service. On Linux, a missing
user linger capability is reported as an administrator action. Review the
result with `myce status`, whose health findings include the checks formerly
shown by the installation doctor.

<a id="4-add-each-other-machine"></a>

### 4. Add each other machine with one pasted line

From an installed queue or worker, run `myce invite`. It prints one complete,
one-time command. Paste that command on the new machine.

```sh
./myce invite
```

The command downloads the approved release, verifies the pinned authority,
detects the machine, installs or upgrades the managed worker, and waits for
its first health observation. It contains no fleet credential. A worker may
join without a NAS when queue file transport can serve its jobs.

A private invitation file remains supported for recovery when no signed release
is available. The normal path is the one pasted command, and a worker's saved
config is kept across upgrades. Existing explicit settings such as a file-cache
size are read from that config. The installer no longer asks for them again.

### Verify and upgrade

```sh
./myce status
./myce fleet upgrade
```

`fleet upgrade` performs the same managed takeover for each host. It preserves
running attempts, recovers a persisted enrollment drain after interruption,
checks the effective unit identity before publication and after reload, and
uses bounded waits for rollback and readiness. Existing service units that
carry explicit argv remain accepted through the compatibility parser. New
service units carry only `service --config`, which removes the duplicated
settings surface.

Use `myce uninstall` to remove a worker. It closes admission, preserves or
releases work according to the ordinary leave rules, retires the worker, and
moves its local service artifacts to recoverable Trash. Installation health is
part of `myce status`, so there is no separate installed-service doctor.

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

Use `myce fleet upgrade` for managed hosts. The queue processes one host at a
time, with the queue host last. It preserves running attempts through live
takeover when proved and defers worker replacement when takeover cannot be
proved. Check [failure codes and repairs](reference/fleet-upgrades.md#failure-codes-and-repairs)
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
changed it. Rerun deferred hosts after they have fresh runtime proof or
become idle.

Use `--urgency critical` only when an authorized fix requires the interruption
fallback. A critical upgrade first tries live takeover. Restore only operator
maintenance you created.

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
  repaired, clear it on that host with
  `myce device clear-quarantine --state-dir WORKER_STATE --device ID`.
- **Wait interrupted:** use the job ID from the saved receipt to run
  `myce wait JOB_ID` again. Its stdout contains terminal job states by default.
  `--json` streams queue observations, and `myce status JOB_ID --history`
  shows retained detail.
- **Fleet upgrade stopped:** [failure codes and repairs](reference/fleet-upgrades.md#failure-codes-and-repairs),
  then [rerun](#rolling-fleet-upgrades).
- **Queue check-ins slow under disk load:** keep the queue database on its own
  local disk. On Linux, `myce install queue|worker --io-weight N` sets
  `IOWeight` on the service (it needs a cgroup-v2 I/O controller with BFQ or
  io.cost). To cap detached job writes, set
  `IOWriteBandwidthMax` on the worker's jobs slice with
  `systemctl --user set-property --runtime`.
- **Shared host under owner pressure:** expected; see
  [shared interactive hosts](#shared-interactive-hosts).
- **File store full:** see [file store](#file-store).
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
myce host status HOST [--wait]
myce host drain HOST [--wait] [--timeout 30s]     # finish running work, take no more
myce host disable HOST [--stop] [--wait]          # take no more; --stop requeues running work
myce host resume HOST                             # undo drain or disable
myce host budget HOST --cpu-budget-cores N --memory-budget-gb GIB   # --dry-run to preview
myce host placement HOST --last-resort=true|false # use only when nothing else fits
myce host role HOST --role node|services|interactive
myce host device disable HOST DEVICE --reason TEXT
myce host device enable HOST DEVICE
```

Production waits when its eligible hosts are disabled. Explicit start and
give-up deadlines still apply. Resume only maintenance you created. Change a
budget while the host is drained. With `--wait`, host maintenance reports whether the queue has
confirmed that the host is quiescent. A timeout leaves custody as recorded by
the queue.

### Exclusions and reservations

`myce exclude add SELECTOR --reason TEXT` keeps new work off matching
components; `exclude list` and `exclude remove SELECTOR` manage them. A selector
is `host=NAME`, `host=NAME;devices=0,1`, `host=NAME;kind=gpu`, `platform=xpu`
or `kind=gpu`.

To give a validation job exclusive use of a host or devices:

```sh
myce reserve add 'host=NAME;devices=0' --job JOB_ID --owner OWNER --reason TEXT --max-lifetime 2h
myce reserve add 'host=NAME' --whole-host --job JOB_ID --owner OWNER --reason TEXT
myce reserve list [--id ID]
myce reserve release ID --if-revision N --reason TEXT
```

Use the revision from `myce reserve list --id ID` when releasing a reservation.

### Project policy

Project weights, file retention, file-store quotas and production holds live
in the queue's live policy:

```sh
myce policy get --yaml --config QUEUE_CONFIG > policy.yaml
# edit, then use the exported revision
myce policy set policy.yaml --if-revision N --config QUEUE_CONFIG
```

```yaml
projects:
  example:
    weight: 1
    file_retention: 72h                    # finished jobs release files after 3 days
    max_retained_file_bytes: 21474836480   # 20 GiB held at once
    max_added_file_bytes_24h: 2147483648   # 2 GiB added per rolling 24 h
```

To correct a queued job's host RAM charge:
`myce job resize --project NAME --host-memory-gb GIB --by WHO --reason TEXT JOB_ID...`.

### File store

The queue's file store defaults to 100 GiB. Change its size, and protect part
of it for production work, with byte counts:

```sh
myce install queue --config QUEUE_CONFIG --file-store-bytes 214748364800 \
  --file-store-production-reserve 17179869184 --dry-run   # then without --dry-run
```

A project owner can release finished jobs' files early. The plan is read-only;
apply is irreversible for exactly the planned jobs:

```sh
myce file release plan --project NAME JOB_ID... > release-plan.json
myce file release apply --accept-expiry release-plan.json
```

On a worker, `myce worker env prune` lists unused cached environments and
`--apply` removes them.

Use `myce env list` and `myce env get NAME` to inspect the environment
catalog. Inspect checkpoint evidence with `myce status JOB_ID --history`.

Submission resolves the selected entry or profile to a job spec, then archives
its selected source. Use `myce run --class CLASS -- COMMAND` to set a job
class for an inline command. Use
`myce init` for new entries and `myce adapter convert` for existing
profiles. Use `myce dev --workers N` to vary worker count in a disposable queue
with one fake GPU per worker. `myce extension init FOLDER` scaffolds an
version 1 extension for the local OS and architecture. Use `--name` and
`--gpu` to set its name and backend, then edit the command, check and outputs
in `extension.yaml`. Run `myce extension check` on the target worker to
qualify it.

### Shared interactive hosts

A machine people also use can lend spare capacity. Read its external-memory
history in [status](status.md), measure the extra RAM a representative owner
burst needs (there is no default; leave the host drained until you have it),
then:

```sh
myce host drain HOST --wait
myce host budget HOST --cpu-budget-cores LIGHT_CORES --memory-budget-gb ALLOWANCE_GIB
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
`myce invite --queue HTTPS_ORIGIN` or `myce join --queue HTTPS_ORIGIN`, and
start the queue with a fixed `--discovery-listen ADDRESS:PORT` so the saved
address survives restarts. Workers save the last working address. On macOS, a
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
- A local model acquisition root: `myce install worker --config CONFIG --model-root DIR`.
