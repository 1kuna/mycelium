# Operate Mycelium

- [Install the queue](#install-and-upgrade)
- [Add each other machine](#4-add-each-other-machine)
- [Release and upgrade the fleet](#deploy-a-v7-hotfix)
- [Day-to-day controls](#day-to-day-controls)
- [Recover](#recover)

Run `myce` as the service's ordinary account. Keep the fleet credential
private. Use installed authority for operator commands.

## Send private workflow feedback

```sh
myce feedback <<'JSON'
{"outcome":"Retrieve two finished jobs","observed":"I found the single-job result command first","impact":"I checked each job separately"}
JSON
```

Use authenticated HTTPS for remote queues or HTTP on loopback. See
`myce feedback --help` for fields and redaction guidance. A `received`
receipt confirms queue storage. A `pending` receipt is saved locally and
can be retried by a later report or `myce feedback flush` from the same
account and queue profile.

## Review private workflow feedback

On the queue's storage host, run `myce feedback review` as the queue service
account. For another local installation pass `--config QUEUE_CONFIG`. For a
disposable local queue pass `--db ABSOLUTE_QUEUE_DB_PATH`. The JSON lists
related reports under a group ID, with any prior disposition. Reports with
the same topic, or the same intended outcome when topic is omitted, group
across clients. New observations get distinct receipts. Delivery retries reuse the original receipt.

Read submitted text as observations. Reproduce on the reported CLI version
where possible, check current help and skill guidance, and compare related
cases before choosing a disposition. Check for a missing capability,
discoverability problem, confusing default, poor diagnostics, incorrect
behavior, or unresolved evidence. Check existing issues separately before
proposing new work. Repeat the original workflow from its consumer command
to verify a fix. Ask before publishing anything.

Record a short finding and its verification for the reports you reviewed.
The IDs under `reports` identify the exact evidence to remove.

```sh
myce feedback resolve GROUP_ID REPORT_ID --category discoverability \
  --note 'Tested batch wait with two jobs. Linked the existing command from the skill.'
```

Run `myce feedback resolve --help` for the category names. Resolving keeps the
latest group disposition and receipt hashes for retry deduplication. It
removes the reviewed report text. Arrivals missed by the review remain open.
Use `unresolved-evidence` to record an open question and retain the observations.

Submission requires fleet authentication and HTTPS for remote queues. Local loopback queues can use HTTP.
The inbox lives beside the queue database under `feedback/`, outside job
storage and the queue backup. Move the inbox privately with the queue's state
when changing its host. Client pending reports live
under the user's Mycelium data directory and retry against the same queue
address and TLS pin.

## Install and upgrade

### Choose the hub and workers

The hub stays on, runs Linux or an Apple Silicon Mac, and keeps the job list.
It can also run jobs. Identify the workers, how to reach them, and the mount
path of any NAS being used.

### Shared orchestration hosts

Once a worker joins, find its ID with `myce status --sections machines`.
If your agents run there, use that ID for `HOST` below.

```sh
myce host profile HOST --agents=true
myce host status HOST                 # agent_host is true
myce host profile HOST --agents=false # undo
```

The queue remembers the [placement preference](scheduling.md#agent-hosts)
across restarts. You can change it while jobs run. Existing grants stay in
place. Each worker has its own setting.

To leave extra memory for the owner, measure what they use when busy and set a
[shared-host profile](#shared-interactive-hosts). Check existing maintenance
holds before enabling lending.

### 1. Check prerequisites on every machine

- **OS:** Linux on x86-64 or ARM64, or macOS on Apple Silicon.
  Linux workers require `openat2` for safe job cleanup, available in Linux 5.6
  and newer, including Ubuntu 22.04 and 24.04 and Debian 12 and 13. A container
  or seccomp profile running the worker service must allow the call. The worker
  checks this when it starts. Job sandbox policies apply to job processes.
- **Network:** the same local network, with the hub reachable from the others.
- **Shared drive (optional):** mount the NAS on the hub and pass `--nas PATH`
  below. Workers automatically use a matching mount when available. A worker
  without one can still join and take jobs that can run without it. For a worker that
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
- **Hub only:** Git and Go 1.26.7 or newer (`go version`) to build `myce`.
  On macOS, also install the Xcode Command Line Tools (`xcode-select --install`).

### 2. Install the hub

On the hub, from a checkout of this repository:

```sh
go build -o myce ./v7/cmd
```

Add `--nas NAS_PATH` if there is a shared drive. Other machines reach the hub on
TCP port 7332, over TLS:

```sh
./myce install queue --dry-run
./myce install queue
```

A new hub creates its own secret token and keeps it in
`~/.local/share/mycelium/queue/credentials.json`, mode `0600`. Set `MYCE_TOKEN`
first to use a token you already have. Installing again keeps the token.

Both install commands act on the local machine. The dry run checks prerequisites
and prints the installation plan. The worker measures its hardware, chassis and
mounted NAS by itself. Afterwards,
`myce status` lists anything wrong with this machine's services as `health:`
lines. On Linux, install keeps the services running when that user is logged
out. Where that needs an administrator, it prints the command. It does the same
if [systemd-oomd could kill jobs](#keep-systemd-oomd-off-the-workers-jobs).

Install takes only what it can't measure:

| Option | Why it is asked |
| --- | --- |
| `--queue URL` | The queue's address, when it moved or can't be discovered. |
| `--nas PATH` | The fleet NAS, when more than one share is mounted or none matches. |
| `--listen ADDR` (queue) | Where commands on the hub reach the queue, over plain HTTP. Default `127.0.0.1:7331`, which no other machine can reach. |
| `--db` (queue) | The database a shared-queue rollback restored into. |
| `--reserve-host-memory-gb GB` (worker) | Host memory the owner keeps for itself. |
| `--personal` (worker) | The owner's own machine. On a Mac the worker doesn't start at login; the menu bar app's switch starts it, and while it's on, the owner's own use doesn't freeze or move work. Use the [app](#4-add-each-other-machine) instead where it runs. |
| `--native-read-root`, `--native-exec-root` (worker) | Folders native jobs may read or run: a permission. |

Use [the source upgrade steps](#update-a-single-hub-built-from-source) for a
single computer built from source or [rolling fleet upgrades](#rolling-fleet-upgrades)
for signed releases.

### 3. Make the hub a worker too

```sh
./myce install worker --dry-run
./myce install worker
```

It reads the hub's address and token from the queue installed beside it.

### 4. Add each other machine

**Attach it.** On the hub, or any machine that has joined, run:

```sh
./myce attach
```

It prints one line. Paste that into a terminal on the new Mac or Linux machine.
The line downloads `myce` from the hub over a connection that accepts only the
hub's key, and checks its SHA-256. The first terminal then shows which computer is
asking; answer yes. The approval is the trust decision: an attached machine is a
full member with its own credential. The fleet token stays on the hub, unless
[other machines may run the queue](#run-the-queue-on-more-than-one-machine): each
of those has it too. Someone else who gets the line can only ask.

The hub hands out its own program, the programs installed from a
[source bundle](#build-for-a-mix-of-computers), and the programs in its approved
signed release if it has one.
With `myce` already on the new machine, `./myce attach` there finds the hub on the
local network and prints a code to approve with `myce attach CODE`.

Options go at the end of the line: `--storage-gb` sets how much disk the machine
lends, and `--here` lends it only while the command runs. On Linux, jobs that bring
Python packages need [bubblewrap](native-isolation.md). The hub must be reachable
on TCP port 7332. If its address changes, attached machines on the same network
find it again by its key.

To take it back, run `./myce uninstall --role worker` on it. It finishes or moves
its jobs and hands over any file that only it holds. For a machine that is gone or
that you no longer trust, run `myce detach NAME` on the hub: its credential stops
working and its jobs run elsewhere. Without `--now`, both wait until files
only that machine holds have been copied.

**For a script: a ticket.** To add a machine without anyone answering, a hub with
a signed release can print a line with a one-time ticket:

```sh
./myce invite
```

It prints one line. Run that exact line in a terminal on the new machine. It
downloads `myce`, checks its size, checksum and reported version against the
approved signed release, and only then hands it a one-time ticket. It installs
the worker, waits until the hub sees it check in, and prints the machine and
its devices. `myce status` then shows its state. Paste it as printed. A battery or laptop chassis enables personal-machine
mode. On an owner-switched personal machine, the owner's activity leaves lending on. A worker
without a NAS can take regular jobs and use the queue's file store. The line has a one-time ticket that expires after 15 minutes
(`--expires` allows up to 1h), and it never contains the fleet token.

`myce invite` needs an approved signed release
([deploy a v7 hotfix](#deploy-a-v7-hotfix));
without one it refuses with `release_unavailable` rather than hand a ticket to
an unverified binary. It prints the queue address this machine uses. If that is
loopback (a local shared-queue member) or the new machine can't reach it, pass
`--queue HTTPS_JOINING_ORIGIN`. For workers already in the fleet, use
[release approval](#rolling-fleet-upgrades).

**A personal Mac or Windows PC.** The app joins Off, asks for one short code,
and has the switch.

| | Mac (Apple silicon) | Windows 11 (x64) |
| --- | --- | --- |
| 1. Download | `Mycelium-macOS-arm64.zip` from the newest release that has it on the [releases page](https://github.com/1kuna/mycelium/releases) | `Mycelium-Windows-amd64.msi` from the newest release that has it on the [releases page](https://github.com/1kuna/mycelium/releases) |
| 2. Install | Unzip, move Mycelium to Applications, open it | Run it. The MSI is unsigned, so SmartScreen asks: **More info**, **Run anyway**. Then **Finish** opens Mycelium |
| 3. Get a code | `myce invite --app` on any fleet machine | The same |
| 4. Join | Type the code, click **Join**, allow Local Network access | Type the code, click **Join fleet**. A PC without WSL2 also asks for approval and one restart, then carries on by itself |
| 5. Lend | Menu-bar icon, **On** | Tray icon, **Turn On** |

A code such as `K7QM-4XHT-9RWD` works once and lasts 15 minutes (`--expires`
allows up to 1h). The app finds the fleet on the local network. Elsewhere, use
`--queue HOST[:PORT]`, and the code ends in `@HOST:PORT`. Each step shows its
progress, and a failed step says what to do. Once the code is accepted, a retry
or a restart doesn't need another.

The icon comes back at sign-in, always Off. **Off** works even when the fleet is
out of reach: jobs save and stop, and **Stop now** skips the save. On keeps
lending while the owner uses the computer, at lower priority. On
Windows a GPU driver must be installed, and the **Storage drive** list suggests
the fixed NTFS drive with the most free space.

After deploying a fleet release that changes the apps, start
`gh workflow run main-quick.yml --ref main`, which tests the Windows installer.
When it passes, publish both apps as one release with
`python3 scripts/release-personal-apps.py --version RELEASE --notary-profile PROFILE`.

The code never carries the fleet token, pin or ticket. The app proves the code
to the queue over the TLS connection it reaches, and the queue proves it back
before the app trusts that identity. A relay or lookalike queue can't
complete the exchange, and a failed proof voids the code. Discovery only finds
addresses; it grants nothing.

#### Build for a mix of computers

From the source checkout, build the programs the hub offers:

```sh
./scripts/build-hub.sh
```

On Linux the script builds for Linux x86-64 and ARM64. For a group that includes
a Mac, run the script on an Apple Silicon Mac with the Xcode Command Line Tools.
It builds all three programs there. If the hub is Linux, move the entire
`artifacts/myce-hub` directory to it.

From the parent directory of the bundle on the hub, run its own program to
install the queue. For example, on Linux x86-64:

```sh
./myce-hub/myce-linux-amd64 install queue --attach-programs ./myce-hub
```

Use `myce-linux-arm64` on ARM64 Linux or `myce-darwin-arm64` on the Mac.
The hub copies the programs into its local state. Use the matching bundle when
updating a source-built hub. Run `~/.local/bin/myce attach` on the hub and paste
the printed line on each newcomer. If a newcomer already has its own `myce`,
it can also run `./myce attach` and give the hub owner the code it prints.

### 5. Verify

On the hub:

```sh
./myce status
```

The first line counts the machines that joined and how many are available. A
personal machine becomes available when its user steps away. `myce host on HOST`
releases your maintenance hold. See [status fields](status.md).

### 6. Run a first job

```sh
./myce run --portable=false --wait -- echo hello
./myce run --portable=false --wait --gpu cuda -- nvidia-smi
```

The first command runs on any free machine and prints `hello`. The second needs
an Nvidia GPU. Use `--gpu xpu` for Intel or `--gpu metal` for Apple, with a
command that exists there. `--wait` streams the output. Replace `--wait` with
`--detach` to get a job ID, then use `myce wait ID` and `myce logs ID`.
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

## Isolate an extension on one device

Read the current physical identity from `myce status --sections machines`.
Export the full policy with `myce policy get --yaml`. Add a row to
`extension_device_holds` and apply the full document with
`myce policy set policy.yaml --if-revision N`. Each row specifies a
`machine`, its device `identity` (PCI or UUID), and the exact extension
`digest` (64 lowercase hex digits). A normal hold excludes that digest
from new grants on that card. Other extensions can use it.

For an isolated check, first turn the device off with
`myce host off HOST DEVICE --reason qualification` and verify all prior
attempts released it. Set `qualification_only: true` on a row for the
candidate digest. This reserves the card for an exclusive check of that
digest. Remove any conflicting hold for the same digest in that revision.
Verify the policy and physical mapping before turning the device on.
Run `myce extension check --reserve --key WINDOW_ID --host HOST --gpu PLATFORM --device DEVICE --digest DIGEST NAME@VERSION`.
The reserved check requires the same physical identity and ordinal on every retry.
If the mapping changes, cancel the old check and verify the new mapping before
starting another window. Check the actual grant, receipt and release. Use a new window ID for every
qualification and reuse it only to recover an interrupted request. Turn the device off again before removing the
window, even after failure. Restore normal placement only after reviewing
the result. Policy changes preserve attempts already in custody.


## Upgrade shared chat

Deploy the Python agents first. Older agents require fields the new gateway
omits. The v7 hotfix tool updates Go services separately.

1. Keep a private `agent-clients.json` outside the checkout. List every
   managed `mycelium.agent` installation as a JSON array of absolute Python
   executable paths. For a remote environment use a trusted local executable
   that forwards arguments verbatim to that environment's Python. Use `[]`
   only for a gateway with no agent installations. Direct HTTP callers are
   outside this inventory. Protect the file like a service script.
2. Install the gateway from the full release commit in a new virtual
   environment. Don't copy source folders or set `PYTHONPATH`, so the running
   version is always one that shipped.

   ```sh
   python3.12 -m venv "$GATEWAY_ENV"
   "$GATEWAY_ENV/bin/pip" install \
     "mycelium-client[serving,agent] @ git+https://github.com/OWNER/mycelium.git@$RELEASE_SHA#subdirectory=clients/python"
   ```

   While the previous gateway still serves,
   run the following with the full release commit. Each registered interpreter
   needs pip, Git and the agent extra already installed.

   ```sh
   python -m mycelium.agent_clients agent-clients.json --upgrade "$RELEASE_SHA"
   ```

   The command reinstalls the pinned client in each environment and checks
   its model status support. If any step fails, keep the old gateway running,
   correct the installation and repeat. Let existing agent sessions finish
   and relaunch them from upgraded environments.
3. Run `python -m mycelium.agent_clients agent-clients.json` again before
   switching. Pass that same inventory to the [gateway](services.md#chat-gateway)
   with `--agent-clients`. Startup checks each installation in isolation
   before queue recovery or listening. An unreadable inventory, unreachable
   interpreter or incompatible agent blocks startup. Restore the previous
   gateway if the switch fails.
4. Deploy the same release to the queue, then point the gateway service at
   the new environment's Python. An older queue refuses the gateway's new
   load requests. Keep the job files, alias, origin, certificate and state
   file. New relay scripts change the recipe, so the gateway replaces each
   engine. The old one serves until its successor is ready, which needs room
   for both. A [drain](services.md#drain-one-engine) returns HTTP 503 while
   the successor starts. Wait until `replacement` leaves `GET /v1/deployments`
   (it is ready) or shows `failed` (no room before `--startup-timeout`). After
   `failed`, drain the old engine once it is idle. The next request loads the
   new one, up to 30 seconds after the drain.

   The new gateway ignores any hold a caller saved with the old one, so the
   model can load at once. A
   drain that still sends `hold_id` or `hold_until` gets HTTP 400 naming the
   field, so tell those callers before the switch.

## Customer data

Respect each project's processing and storage permissions separately. Permission
to process data temporarily does not authorize retaining files or queue copies.
If no second storage location is allowed, report the gap in redundancy and
keep copies within the approved locations. Production jobs use committed source
and approved machine kinds with matching output.

## Deploy a v7 hotfix

Install only approved signed fleet releases.

On the signing Mac, use a clean checkout of the v7 commit to deploy and run:

```sh
python3 scripts/v7-deploy.py DEPLOY_CONFIG
```

Running attempts keep running. The command performs these steps in order.

1. Builds Linux amd64, Linux arm64 and macOS arm64 in parallel, stamped
   `v7.0.YYYYMMDDHHMMSS-gCOMMIT`.
2. Signs the Mac binary with the Developer ID identity and the identifier
   `io.github.1kuna.mycelium`. It uses `MYCE_DEVELOPER_ID`, or else this Mac's
   Developer ID Application identity in the keychain, and never prints either.
3. Proves the release on the Macs in `spare_macs`, beside their workers. The
   signed binary runs there as its own small fleet, with its own queue, state
   and disk image. That fleet starts on the installed release and upgrades with
   a job running. It then loses its connection, has both processes killed and
   runs out of disk space, each with work in flight. Every job must finish and
   run once. This takes about two minutes, during the checks below. A failure
   stops the deploy, and `prove.log` in the deploy ledger has the output. A Mac
   that is away is passed over if another one passes. `--outage` skips this
   step to restore service.
4. Requires the `main-quick` release jobs for the main push of this exact
   commit. If there is no main push run for the commit, a manual run of the
   same workflow and commit in this repository can satisfy those checks.
   If main skipped the commit, its cancelled push run still takes precedence
   over a passing manual run.
   It doesn't contact the queue, so a fix can ship while the queue is down.
   The deploy itself runs only `v7/probe` and `v7/runtime` on this Mac: hosted
   macOS runners lack Metal and System Integrity Protection, which their tests
   check. The `release` job passes only after every other package's
   native macOS tests, every Linux-only test and the largest supported jobs
   pass. `windows-commands` runs the Windows command tests. The deploy waits up
   to 30 minutes for a run to appear and proceeds once both jobs pass. A
   failed or missing job, or a change of checkout, stops publication. Rerun a
   failed job on GitHub, then rerun the deploy. If a newer commit replaced the
   run, deploy that commit.

   A commit that is not on main, such as a few fixes on top of the live
   version, needs a full run of its own with the same jobs passed. Start it
   with `gh workflow run main-quick.yml --ref BRANCH`. The commit must also
   contain the version that is live, which the deploy checks just before it
   approves the release.
5. Publishes the qualified binaries under the recorded version. The
   publisher signs the manifest with its own key and moves the release into
   place atomically. The driver verifies the signature and checks the returned
   artifact hashes against the original build. Use `--prepare-only` to stop
   here, even while the queue is down. Keep the private deploy ledger and rerun
   the same commit without `--prepare-only` to approve the published target.
6. Approves one signed target. The restarted queue enables worker downloads.
   Workers verify the signature, version and artifact digest, re-execute and
   adopt running attempts. An interrupted transfer resumes from the bytes
   already received. While the publisher is down, a worker keeps its jobs and
   takes new ones on the release it has, then updates once the download works.
7. Reads `myce status --sections machines` every 0.5 s. A fresh report must
   match the version and platform SHA-256 in one snapshot. The receipt in
   `~/.local/state/mycelium/deploys/VERSION/receipt.json` records each
   machine's binary and service separately. Offline machines retain their
   last observation. They make the receipt partial (exit 1) without delaying
   online workers. `--timeout` (default 300 seconds) bounds observation after
   approval. The target stays active. Pending service work can outlast
   binary convergence.

Run the same command from the same clean commit with the same ledger after
a lost reply, a partial receipt or a returning worker. It reuses the version
and published bytes. If approval stops because the queue is down, restore
queue authority first. A signature or digest refusal requires investigating
the publisher and fixing forward. Keep the running service in charge.

### Queue record retention

The queue retires finished records after seven days once releases, receipts
and live references permit it. A pass folds learning before atomically
detaching families. The writer gives foreground traffic preference. While
requests are in flight, retention waits for their progress between
publications. A restart resumes physical cleanup from the committed cursor.
Finished files keep their separate 72-hour lifetime.

`myce health` reports the pass state and the families detached
or deferred.

### Deploy configuration

`DEPLOY_CONFIG` is a private JSON file. Never commit it:

```json
{
  "publisher_sh": "ssh -o BatchMode=yes PUBLISHER_HOST",
  "publisher_dir": "~/PATH/TO/PUBLISHER/releases",
  "publisher_url": "https://PUBLISHER_ADDRESS:PORT",
  "signing_key": "~/PATH/ON/PUBLISHER/signing-key.pem",
  "public_key": "~/PATH/ON/PUBLISHER/signing-public.pem",
  "ca": "~/PATH/ON/PUBLISHER/tls-cert.pem",
  "spare_macs": ["SPARE_MAC_SSH_HOST"]
}
```

`publisher_sh` is the command that runs a shell script on the publisher
(`sh -c` for this machine). The publisher paths are read there. `ca` is the
publisher's TLS certificate when it uses a private CA. The approving `myce`
reads this Mac's installed config. Set `myce_config` to point it at another
queue, for example a shadow queue for a rehearsal.

A machine has one `myce`, at `~/.local/share/mycelium/worker/myce`. Its queue,
its worker and the CLI on its owner's `PATH` all run that file, and a release
replaces it once for all of them. The queue restarts into it. Once the queue
runs it, the worker re-executes and adopts its running jobs, unless its owner
has it Off. A newer build installed on a machine without the queue is taken over
at once. If `myce status` says a machine is `not starting jobs`, its install
stopped halfway: follow the instruction beside it. No machine is sent a release its queue does not run, and a release
never replaces a newer one. The queue refuses a release dated after its own
clock, because every later release would then count as older.

A queue that can't start can't upgrade itself. Publish a release that fixes it
with `--prepare-only`, copy that release's executable to the queue host and run
`./myce install queue` there. The queue comes back on its own database and
keeps the newer build, and the failed release stays with it: other workers and
invited machines get nothing until you deploy the same commit as usual, which
approves it and brings the workers along. This also replaces a damaged `myce`.
On a Mac the new build must then carry the published signing identifier.

### Dedicate a Linux GPU worker

On a joined Ubuntu worker run `myce dedicate` over SSH from its worker
account. Check the services listed before typing its name. Other services
can stay. A configured desktop login, active local seat, encrypted disk or
interactive profile blocks setup.

Setup adds sleep masks and a persistent `kernel.panic=10` (the ten-second
delay tested in a VM). A kernel panic always restarts the machine. The
worker reports consecutive boots without a shutdown in the login history.
It does not change watchdogs or crash dumps.

Ubuntu's unattended upgrades keep their configured origins and cadence.
Setup enables disabled daily checks on standard Ubuntu, excludes kernel,
firmware and GPU driver packages and forbids automatic update restarts.
On a vendor-managed image it preserves the existing schedule. Use the
vendor update procedure when automatic updates are unavailable.

`myce health` flags pending restarts, stale package lists and security
updates held for maintenance. `myce dedicate --status` also shows the
last successful unattended run and hardware watchdog state. The five-minute
check uses the system's APT upgrade timer. A missed scheduled pass makes
updates overdue. A pending restart becomes overdue when it survives another
successful pass. Check the previous journal after an unexpected restart.

For maintenance, leave existing holds alone. Run
`myce host off HOST --wait --reason "system maintenance"` without `--stop`.
If the wait ends early, keep waiting with `myce host status HOST --wait`.
Require a fresh empty report, including production and Intel GPU work.
Move the queue and drain external services separately. Recheck the hold
and work before restarting. Verify SSH, devices and worker check-in before
releasing your own unchanged hold with `myce host on HOST`.

The worker checks settings without root and never repairs them. Rerun
setup after changes or an interruption. Setup replaces and undo removes
`/etc/sysctl.d/99-zz-myce-dedicate.conf` and
`/etc/apt/apt.conf.d/99zz-myce-dedicate`, even after edits. Keep local
changes elsewhere. `myce dedicate --undo` removes only its own sleep links,
leaves existing masks alone and reloads kernel.panic from the remaining
system configuration (zero if absent). Check whether automatic updates
are disabled again.

### Dedicate a Mac

`myce dedicate` gives a Mac to Mycelium: a machine nobody works on, which can
then run with no display, keyboard or typed password. On the new Mac, sign in,
join its Wi-Fi, install the Command Line Tools and run:

```sh
myce dedicate --queue QUEUE --pin PIN --ticket TICKET   # from `myce invite`
```

A Mac that has already joined needs only `myce dedicate`. Approve Mycelium
if macOS asks for Local Network access while joining. Dedication asks for the
computer's name and login password and guides you through any remaining
settings before a restart, if one is needed. Setup runs a local job under a
locked account before redeeming the invite, then waits for the queue to see
the worker connect. If the invite has expired, the local setup stays in place.
Run the same command with a new invite. If the invite was used and the
worker was already installed, retry with `myce dedicate`.
Provision the [locked job account pool](#enable-plain-macos-jobs)
before dedicating a Mac. That one-time administrator step needs access to the
macOS scheduler policy files. An ordinary Mac worker can run jobs without
Full Disk Access. If an older setup granted it to myce or job-helper, remove
those grants in System Settings. Run setup again to apply settings that differ.

Before moving the Mac, save the destination Wi-Fi while the current
connection still works, or arrange for Ethernet at the destination.

After that the root helper checks the Mac at every start, every five minutes
and after each worker update. It keeps:

- automatic login on and the screen lock off;
- the Mac and its display awake, and the Mac starting again after a power cut
  or a freeze;
- the worker's screen saver and the login window's screen saver off, with
  automatic logout on inactivity disabled;
- Remote Login, Screen Sharing and Wi-Fi on;
- macOS from installing updates by itself during a job;
- Spotlight indexing off on the volume that holds the worker's files;
- controllable sound outputs and the startup chime silent. Use the display's
  own controls if macOS reports that it cannot mute an output;
- the worker service and the helper's own release.

It also checks that the worker's NAS share is mounted; the
[remount helper](../deploy/macos-nas-remount.md) mounts it.

`myce dedicate --status` lists each item. `myce status` shows what isn't right
and why, and what a person must do. When a repair needs a restart, the helper
stops new work, waits for Mycelium jobs and any GitHub Actions job to finish,
restarts and lends again. It never replaces a hold somebody else placed.

On Macs that list `autorestartatconnect` in `pmset -g cap`, dedicated mode
sets **Start up when power is connected → Always**. Apple describes this as
starting when power is reconnected, including after an outage. Macs without
that option keep **Start up automatically after a power failure**
(`autorestart`). Before relying on startup after a move, test reconnection
after a clean shutdown on that Mac.
[Apple Energy settings](https://support.apple.com/guide/mac-help/change-energy-settings-mchlp1168/mac)

If the helper changes the startup setting, `myce dedicate --undo` restores the
setting it recorded before the first change. On an existing dedicated Mac
that switches from power-failure recovery to Always, that first reading is
the setting in effect just before the switch.

The login password is stored once, in the root-only file macOS itself uses for
automatic login. Jobs run under other accounts, or under Seatbelt, which can't
start `sudo`, so they can't read it or use the helper. Anyone who can touch the
Mac can use it, and its disk isn't encrypted.

The command refuses laptops, personal machines and shared or services hosts,
and the record it writes works only on that Mac's hardware. To go back,
run `myce dedicate --undo` on the Mac. Undo pauses the worker while it checks
for live jobs and restores settings, then lets the worker serve again. Undo
checks for active GitHub Actions jobs once, so keep new Actions jobs off this
Mac until it finishes. Undo compares the current value
of each setting with the value Mycelium applied. It restores the saved
original only when they match, and reports later changes it left in place.
If the helper reapplies a setting during dedication, undo restores its pre-setup
value, so run undo before making a permanent change.
Undo handles automatic login first, then the screen lock. It removes
Mycelium's saved login password after the screen lock is resolved and that
step is recorded. If undo says it kept the password, turn off automatic
login and restore the screen-lock password requirement in System Settings,
then retry undo before restarting. Setup and undo require the same build
as the installed worker. After updating the worker, wait for a current
check-in before setup. Undo works with the queue offline.

Older setups changed sleep and automatic macOS updates without saving the
original values. Set sleep in System Settings > Energy and Lock Screen, and
updates in General > Software Update. Undo discards the old sound backup
and leaves the older setup's sound settings in place. Older setups also
disabled Spotlight globally. Choose indexing settings on those volumes. If undo reports that
the worker's storage volume is missing, it may still have indexing off.
If it returns, run `sudo mdutil -i on /Volumes/VOLUME` for that volume.
Run undo before dedicating the same Mac under a different account.

### Enable plain macOS jobs

Dedicated Macs use locked accounts. On other Macs, enable them to run jobs
whose tools need to create their own sandbox. Ordinary jobs use Seatbelt
without a pool.
Dedication refreshes the helper after updates on a dedicated Mac. Enabling
the pool requires an administrator session that can access the protected
`cron` and `at` scheduler files, so job accounts cannot submit work that
outlives the job.

On an installed worker with noninteractive administrative access, provision
a fixed pool of locked standard accounts using the verified release binary.
Use one slot per logical CPU on a dedicated host. On a shared worker, round
its configured CPU allowance up to a whole slot. The queue reserves an
account for each concurrent plain attempt in addition to its measured CPU,
memory and device requirements.

```sh
sudo -n v7/machine/macos-job-pool.sh RELEASE_BINARY WORKER_USER SLOT_COUNT
```

Before first-time provisioning, install the pool-capable worker release and
drain with `myce host off --wait HOST`. Existing jobs finish with the Seatbelt
profile they launched under, which may predate lease journal protection.
The installer creates the local job group, installs the root-owned helper,
and publishes the account roster. Keep one-use accounts from earlier workers
outside the roster because retained workspaces may still grant them access.
Use the same verified release for worker and helper.

On an already provisioned worker, drain offers, then refresh the root helper
from an administrator session with access to the macOS scheduler policy files:

```sh
sudo -n v7/machine/macos-job-pool.sh --refresh-helper RELEASE_BINARY
```

The installer denies scheduling for two alternating account names per slot
and any replacement already staged by an older helper. It leaves the roster
and leases in place. The LaunchAgent's helper uses that installed policy
without opening the scheduler files during rotation.

A worker can check in while it retries removal of a released attempt tree.
If the worker account lacks permission to remove slot-owned descendants, the
root helper removes the tree using open directory handles without following
symlinks or descending into another volume. The worker keeps the cleanup
journal until the tree is gone and the queue acknowledges release. Ephemeral
deletion receipts are verified only after the tree is gone. The worker preserves unaccepted
ephemeral data and any tree recovered from a legacy release journal that lacks
deletion authorization. Before using the helper on a held tree, verify the
exact attempt's release and accepted result files.

Keep offers drained until the worker's managed cache contains the migration
stamp `environments/.myce-job-acl-v1` and a fresh entry in `myce status
--sections=machines` reports the provisioned count as `darwin_job_slots`.
The worker applies Seatbelt until the stamp exists. If the job group was
created after worker startup, disk maintenance migrates the cache on its
next hourly pass. Turn offers back on with `myce host on HOST` after both
checks pass. New environments receive the ACL before publication. Personal
workers keep Seatbelt.

The worker proves the attempt's processes have exited, revokes its grant to
the attempt directory, and removes the attempt's temp tree.
The helper tears down the UID's launchd domain and allows up to ten seconds
for known system helpers to exit. Unrecognized processes keep the slot
quarantined. The worker can still collect the attempt's retained outputs.

The helper gives each released slot a fresh locked UID. Its read-only audit
requires the old temp and cache directories to restrict traversal to their
owner. The audit follows searchable directories throughout the per-user
container and checks surviving files, including siblings of the standard
temp and cache roots. Each file must be private or pass a kernel access
check under the replacement UID and job group. The slot stays quarantined
when the helper cannot establish isolation. Maintenance empties only the private
cache and temp folders (`C` and `T`) when neither the retired account's real
nor effective UID has processes. It leaves the folders themselves
and their siblings in place. It checks the recorded container's inode and
ownership and uses the current system volume, since device numbers can
change on reboot.

Retirement removes the job group and keeps the old UID resolvable through a
renamed, locked account. Maintenance keeps the newest 256 records and prunes
older ones after their launchd domains and processes are gone. Busy records
and deletion failures can temporarily raise the count. Each slot still gets
a fresh UID. Uninstall and `myce dedicate --undo` leave the locked job accounts,
including retired accounts, in Directory Service.

To go back, drain the worker and check that `Pending` is null in the retirement
ledger before swapping to the older helper.

Keep the root-owned `job-retirements` ledger with the roster across upgrades
and restore them together. Retired UIDs stay reserved. Machine inventory
reports their count, measured bytes and counts of unreadable files or
subtrees by directory class. Retained data counts against filesystem free
space. Rotation stops at the 50 GB free-space floor. The inventory field
`pending_cleanup` counts cache and temp folders awaiting cleanup. Maintenance
wakes when work first appears and runs about once a minute while work remains.
It visits the largest measured folders first in bounded passes outside the
rotation lock. Busy accounts and unfinished passes retry after two minutes.
Protected residue from a completed pass retries hourly. Empty system-pinned
directories can remain after a folder drops out of cleanup. Measurements of the
audit-only siblings come from retirement. The UID stays reserved even after
cleanup finishes.

Replacement accounts start locked and outside the job group. The helper
checks login, group and secure-token state before publishing the roster.
Membership in the job group activates the new slot. Recovery discards a
partially created staging account and repeats validation.

On a Mac without `myce dedicate`, refresh the verified root helper before
upgrading the worker. The machine daemon on a dedicated Mac updates its helper
after the worker binary changes. The helper's `reset`, `bootout`, and
`maintain` operations use the existing root helper rule in sudoers. The worker
runs the ordinary lease repair at startup and in disk maintenance. Drain
before manually changing the roster.

`darwin_job_repair` gives the next hourly repair time. If the same repair
step fails again for the same withheld accounts, `darwin_job_cleanup`
asks the operator to inspect the local worker log. For deletion failures,
review macOS privacy permissions with the device owner. Shared status
reports the failed operation and account counts. Helper output stays local.

The worker's credential stays in its private installation. Job accounts can
traverse the paths they need and use their attempt files and prepared
environment. Keep credential files owner-only and free of ACLs that expose them
when a job can traverse their parent directories. Set the existing worker's
`service.log` to mode `0600` before enabling plain jobs.

### Run Linux jobs on Macs

A Mac worker can run ARM Linux CPU jobs in a small Linux guest, one per job,
with the tools, prepared environments and system files of an ARM Linux worker
(the donor). It is off until a machine is told to take part. Turn it on for the
donor and for each Mac with `myce install --linux-guests` (`"linux_guests": true`
in its configuration), and off again with `--linux-guests=false`.

Give the donor the guest kernel once, then restart its worker. Follow the
[guest kernel build steps](../deploy/README.md#gpl-files) for Linux 6.12.123,
then install the resulting image:

```sh
install -m 600 arch/arm64/boot/Image STATE_ROOT/follow/kernel-arm64
```

Test another version before using it, with the package tests in `v7/body` on that
kernel. On 7.0 no program started from the donor's files, as the kernel refuses
`security.capability` there without asking Mycelium.

Without the patch, every job that locks a file goes to a real machine, since the
guest can't tell which file it was. `myce status` says so at the donor, and at any
machine that moves its own jobs.

The donor also needs `mkfs.ext4` (e2fsprogs). Macs fetch the kernel from the
donor and find a new donor by themselves. `myce status` shows these jobs like
any others. If a guest fails a PATH probe, the worker retries it. If the
failure persists, check the guest service from the worker account and
keep the queued job ID. Placement can resume after a successful probe.

- Before a job starts, its whole environment is on the Mac, and so is whatever
  jobs of its kind used elsewhere. A first job of a new kind may still fetch a
  few system files while it runs.
- The borrowed lane takes ordinary sandboxed CPU jobs. Production work,
  private work, GPU jobs, sidecars, extensions and unsandboxed jobs use native
  workers.
- A job sees the donor's files as its account there would. Only system folders,
  environments and the folders the donor's policy opens to jobs are lent; the
  contents of anything else, and of files their owner closed, stay there.
- A guest never gives a result the donor itself wouldn't. When a job reaches for
  more than its guest has, its attempt isn't accepted. It starts over on a real
  machine, without counting a failure, and later jobs that run the same program
  go straight to one. `myce status` says why. A guest notices when a job:
  - opens a file that isn't lent, or a socket, pipe or device;
  - leaves a change outside its own folders (Python's `__pycache__` and Go's
    usage counters aside, which change no result), or was told something about the
    donor's files that changed before it ended;
  - sends anything beyond its own machine, looks up a name, or is refused by a
    port of its own where a program listens on the donor;
  - takes a port of its own choice, or listens, where other computers can reach
    it, or one that a program of the donor has already;
  - locks a file that isn't its own, in any of Linux's ways, or uses shared memory
    or message queues others may have made;
  - lists the donor's processes, signals or asks about one by its number, or reads
    the lists of the donor's connections, locks or keys below `/proc`;
  - has files whose names the Mac's disk would merge or can't keep. That disk
    folds case, accents, `ß` and more, so Mycelium makes each name there and
    looks, for inputs, outputs and saves.
  [What a guest doesn't notice](native-isolation.md#jobs-in-a-guest) is short.
- Guests give way to every other program on the Mac and use what is left.
  macOS also lets their timers run late: a wait of 100 ms takes 150 to 200 ms there,
  and one of 10 ms about 25 ms. A job that mostly polls in small steps takes longer.
- A job that still needs a file waits while its donor restarts. When the donor
  stays away longer than the job has run (at least a minute), or has cleaned
  the environment away, the attempt ends with `donor_lost` and runs again.
- A guest that hangs is ended after two minutes without a sign of life, with
  `guest_failed`. The job then runs again, from its last copy if it has one.
- The job's folders are on a scratch disk that disappears with the guest. Only
  declared outputs, `keep_on_failure` files and checkpoints come back.
- `memory_limit_gb` limits the job alone. The guest's own system comes on top,
  and the planner counts 0.5 GB for it.
- A guest takes memory only as its job touches it, and gives it all back at the
  end. It keeps few file contents itself, since macOS caches its disk and can
  drop that cache when the Mac's owner needs the memory. Files fetched from the
  donor count as the worker's cache and are removed with it, oldest first,
  except those a running job has opened.

Build the Linux `myce` with `CGO_ENABLED=0`: it is the whole system of a guest
that has just started. The worker logs it and lends nothing if it was built
otherwise. Sign a Mac build with `deploy/guest.entitlements`, as the deploy
script does, or that Mac runs no Linux jobs.

### Move jobs while they run

An ordinary ARM Linux CPU job can leave its machine without starting over. The
queue has the whole program put away, with its memory and files, and it carries
on where it was on another machine. The program needs no change. It happens when
a machine is told to stop lending with `myce leave --now`, or when the planner
needs its room for work that ranks higher.

It is off until a machine is told to take part, with `myce install --moves-jobs`
(`"moves_jobs": true`) beside `--linux-guests`. Such a machine runs these jobs in
a guest from the start, on Linux too.

Give the donor two more files and restart its worker. Macs fetch the first from
it. Build `criu.cpio` with [this script](../deploy/guest-freezer.sh), and take
`firecracker` 1.19 for ARM Linux from its
[releases](https://github.com/firecracker-microvm/firecracker/releases). The
donor's worker account needs access to `/dev/kvm`.

```sh
install -m 600 criu.cpio STATE_ROOT/follow/criu.cpio
install -m 755 firecracker STATE_ROOT/follow/firecracker
```

- A job stays where it is when it needs more than a guest has (see above), uses
  `io_uring` or a GPU, runs `unsandboxed`, or leaves processes running in the
  background. When putting it away fails, it
  runs on, and `myce status` says why it stays.
- A program only wakes on a processor that has every feature the first one
  showed it. Guests hide the features that only some machines have.
- A save holds the program's memory, its environment variables and the files it
  opened. Production jobs and jobs with `advanced: {worker_data: ephemeral}` are
  never saved this way. Mark private work with one of those.
- A machine with an owner's memory reserve (`myce host profile`) keeps no
  files of its jobs, so they stay there.
- A save that takes more than half as long to send as the job ran there is
  dropped, since starting from the save before is quicker. So a job of a few
  seconds starts over rather than moves.
- The queue keeps only the newest save, and deletes it after the job ends.
- If a save can't be used, the job starts from the beginning. If the machine only
  failed to wake it this time, the save stays and is tried again.
- Turned off again (`myce install --moves-jobs=false`), a machine lets the jobs it
  runs end there. Once none that a job may use is set to move jobs, one that was put
  away starts over, and its log says why. While such a machine isn't ready, it waits.

### Carry on after a machine is lost

A job that may move can also be copied while it runs, so that it carries on
elsewhere when its machine loses power or its connection. Turn it on for a Mac
that has `--moves-jobs` with `myce install --copies-jobs` (`"copies_jobs": true`).
Linux machines take such jobs over, but make no copies themselves yet.

- For a copy the job stands still while its guest saves the memory it wrote since
  the copy before, about half a second for a program of 600 MB. The first copy
  holds all its memory, so a program of 3 GB stands still for about 5 seconds then.
  It runs on while its Mac sends what changed. The next copy waits 50 times as long as that
  pause was, so copies cost about 2% of a job's time, and a lost machine about
  that much work.
- One machine stands by for the job: it fetches each copy as it is made, so little
  is left to fetch when it takes over. The planner picks it by the rules for a real
  start: a machine with room, or else one where lower-ranked work can leave in time.
  It keeps that choice while the machine can still take over, even during a slow
  transfer. Among equally suitable replacements it prefers the one missing the
  fewest bytes. No room is kept free. When work of the same rank fills every machine, the
  job waits its turn like any other.
- Guests hide what only some processors have. Each machine also measures what its
  guests can do, and a copy goes only where the processor has all that its
  program may have found, and where the files come from the same donor. When no
  machine here has that, the job starts over and its log says why.
- Copies are saves like any other. The queue takes them from the machine that has
  the job, keeps the newest, and keeps its files on two machines.
  All of a job's copies go within minutes of its end, also one that was still
  being sent. A machine that never comes back keeps what is on its own disk: its
  running jobs' folders and copies, which hold their memory.
- A worker always has a request waiting at the queue. When it doesn't come back
  with the next one for five seconds, longer on a connection that is often late,
  the queue gives the jobs that were copied within the last 75 seconds to other
  machines. Other jobs wait those 75 seconds as before.
- A job that lost its machine goes before others of its class and doesn't wait
  for a free core: it shares those that work of its own rank or lower uses.
  All jobs that come to a machine this way get at most its number of cores
  together, and none that work which outranks them uses. The rest go to other
  machines or wait, as all do for memory.
- Such a guess may be wrong. If the machine is still there, some work was done
  twice. Only the machine that has the job now can deliver its result, saves and
  output.
- What a copied job prints appears once the copy that holds it is safe, usually
  within half a minute. What it prints after its last copy appears once its result
  is accepted. So a machine that takes over never shows a line again.
- After three copies in a row fail, no more are made. The log says so, and that
  the lines from there on are printed again if the machine is lost.
- When more than half of the machines go quiet at once, the queue's own connection
  is the likelier fault, and nothing is given away early.

### Limit concurrent worker setup

A worker sets up at most one launch or environment for each of its CPU cores,
busy or not, within the CPU slice of an interactive host. RAM pressure or no
headroom on the attempt volume shrinks this automatic window. A launch still
needs the cores its job uses. An environment build needs no idle core: it
shares the processors. On Linux with cgroups it does so at the priority of the
job it is for, and takes a more urgent job's at once. Elsewhere a build for
production runs like any job, and any other in the background band (macOS) or
at the lowest priority (Linux without cgroups); a change applies from the
build's next step. So a waiting job's
environment is built while other jobs keep the machine busy, and `myce status`
says whether it is being built, is next, or what it waits for.

When builds together run short of RAM, the least urgent and newest stop first
and the most urgent goes on. A stopped build tries again with the RAM that is
free now, on any machine that has more than the build was seen to need. It
claims that RAM as a job of its rank does, so nothing less urgent takes it.

A build that runs short twice with no other build beside it, and no job there
starting or ending meanwhile, needs more than it had. Both tries must have held
the same part of that RAM, because another program that takes RAM can stop a
build too. It then waits for jobs there to end, unless another machine can build
it now. That wait lasts as long as those jobs do, and jobs that would still run
when its RAM is due can't start in it. If not even the end of every job there
would give it more, the build is given up on that machine: it keeps no RAM
there, and its job goes to another machine.
`myce status` then names the machine and the RAM the build ran short with. If no
machine can build it, the job waits with the reason `memory_headroom`. The build
is tried again once the machine can give it more: end a service or another
program there, or attach a machine with more RAM. A restarted worker tries it
again too.

Each launch still needs room on the
volumes it uses. Setup already admitted can finish, and canceled installers
hold their permits until the stop returns and process-tree exit is confirmed.
Outstanding grants, staging, foreground installs and prewarm share the
window. A command frees its setup permit when it starts.

If a grant returns with `reservation_superseded`, check the refusal reason
in the attempt or worker log. It distinguishes a missing memory reading,
the RAM reserve, and reservations that no longer fit, and the worker log
records the reading and the room calculated from it. Shared CUDA launches also need enough immediately free RAM.
`cache_not_freed` means the worker had file cache dropped for one and still lacked room.
An installer that is still stopping keeps its RAM reservation through
cleanup. A fresh reading lets the queue reconsider the job.

Set `--setup-permits N` on worker install to use a fixed positive limit
(`setup_permits` in the worker configuration). It caps the launches being
staged. Background environment builds use what those leave, and never keep a
ready job waiting for a permit. Reinstalls preserve the
override. Drain before reducing a fixed limit and restart to apply it.

<a id="share-a-queue-hosts-disk-with-a-worker"></a>

### Share a host's disk and processors with more important work

On Linux, the installed queue and the worker's own unit have a disk weight of
1000. Jobs are in a unit beside the worker's, `myce-worker-jobs.service`, which
the worker starts and nothing restarts, so a worker that crashes, restarts or
upgrades leaves them their limits. Attempts and environment builds get their own shares before
their processes start. A build uses the priority of the job that requested it.
The formatter and FUSE server for a bounded build volume also use the
build's weight, since the server writes the backing image.
Both of the worker's units delegate `io` (`Delegate=memory cpu io`).

The same share, times the cores a job uses, sets its `cpu.weight`, except that
production and interactive work all count as 100 there. Production on every core
of the host gets the kernel's highest weight, 10000, and the rest in proportion. The worker's unit has
the same `cpu.weight` as the unit with all its jobs. A job asked to stop gets the
share of urgent production, since someone waits for its room.

| Work | Urgent | Normal | Low |
| --- | ---: | ---: | ---: |
| Production | 120 | 110 | 100 |
| Interactive | 60 | 40 | 20 |
| Ordinary | 3 | 2 | 1 |

A share divides the disk or processors only while others want them, so
yielding work can still use all of an idle machine.

macOS has no such shares. There, while jobs that outrank others keep whole
cores busy, the others that the fast cores can't hold beside them run in the
background, and return to normal once the cores are free. Jobs that use the
GPU stay as they are. The disk is not divided.

A cap such as `IOWriteBandwidthMax` holds the worker's dirty data in
throttled writeback. On ext4 every journal commit waits for that data, so
each queue fsync waited about a second on Dec 14, every check-in timed out
and the fleet fell silent.

The disk weights use cgroup v2 `io.weight`. On Linux, `io.cost` enforces
that interface per device. Check both the service cgroups' `io.weight` and
the device row in `/sys/fs/cgroup/io.cost.qos`. A weight can be present
even when the device's controller is disabled. Installed Linux workers log
the io.cost status of their state and cache devices at startup, including
missing profiles, disabled controllers and automatic models.

Enabling `io.cost` is a host-level root operation. Measure the device's
read and write throughput and latency on representative work, then choose
coefficients in `io.cost.model` and latency targets and rate bounds in
`io.cost.qos` for that device. The kernel's
[`iocost_coef_gen.py`](https://github.com/torvalds/linux/blob/master/tools/cgroup/iocost_coef_gen.py)
can derive coefficients on a scratch device. Verify a full worker
check-in window under competing writes and measure job throughput when
control I/O is quiet. Compare each cgroup's `io.stat` deltas and use
`iocost:iocost_inuse_transfer` to check redistribution while the queue
and job alternate demand. The device-wide rate appears as `cost.vrate`
in the root `io.stat`. A badly matched model or QoS target can make
both serving latency and disk throughput worse.

Persist a validated profile only for the tested device. To roll back
a live profile, write `MAJ:MIN enable=0` to `io.cost.qos`, restore the
previous model and QoS, and restore or disable its boot rule.

Remove a bandwidth cap left on a worker unit:

```sh
systemctl --user set-property myce-worker.service IOReadBandwidthMax= IOWriteBandwidthMax=
```

A limit set on `myce-worker.service` holds for the worker alone, and `myce
status` says so. One for all of its jobs together goes in a file, since
`systemctl set-property` on `myce-worker-jobs.service` is lost when the worker
makes that unit again:

```sh
mkdir -p ~/.config/systemd/user/myce-worker-jobs.service.d
printf '[Service]\nMemoryMax=48G\n' > ~/.config/systemd/user/myce-worker-jobs.service.d/limits.conf
systemctl --user daemon-reload
```

`myce status` stops saying so once the worker has restarted.

To accept a layout, measure under representative concurrent load: at least
ten minutes and 300 production SQLite syncs, with every sync at or below
100 ms and zero missed fleet check-ins. For a quick probe of the same path,
time 20 synced 4 KiB writes on the queue's volume
(`dd if=/dev/zero of=FILE bs=4k count=20 oflag=dsync`). Healthy is
milliseconds in total.

### Keep systemd-oomd off the worker's jobs

Some Linux distributions let `systemd-oomd` watch every user's services. When
their memory is under pressure for some seconds, it kills whichever group of
processes reclaims most. That can be a production job, or an Intel GPU job in
the middle of its work, although another job caused the shortage. The worker
already makes room by stopping the jobs that outgrew their size.

Installing or attaching a Linux worker prints the command that turns it off,
and `myce health` shows it under each machine whose worker found it on:

```sh
sudo systemctl set-property user@UID.service ManagedOOMMemoryPressure=auto ManagedOOMSwap=auto
```

It takes effect at once, survives a reboot and restarts nothing. The other
services of that user lose the protection too. To go back, set
`ManagedOOMMemoryPressure=kill` the same way. The worker looks once as it
starts, so the line stays until its next start.

### Let the worker drop file cache

Copies, builds and downloads leave their files in RAM. On a Linux machine whose
Nvidia GPU shares that RAM, a second GPU job can start only in RAM that is
wholly free, so that cache can keep it waiting. Dropping it takes an
administrator. Installing or attaching a worker on such a machine prints the
command that lets the worker do it, and a job that waits only for this names it:

```sh
sudo "$(command -v myce)" allow-cache
```

Run it once as the worker's user. It takes effect at once, survives a reboot and
restarts nothing. The worker then has the cache dropped when a waiting job fits
that way and no other. No program loses memory, and a file that a program has
mapped stays. Programs that read files the ordinary way read them from disk
again, so they can be slower for a moment.

The command adds a socket that only that user can open,
`myce-drop-cache-UID.socket`, and a root helper that a connection starts. The
helper runs `echo 1 > /proc/sys/vm/drop_caches` and reads nothing it is sent.
Take both away with `sudo "$(command -v myce)" allow-cache --undo`.

Launches planned together share one drop. The worker log compares what each drop
promised with what it gained. What a drop could not free doesn't count as room
for the next ten minutes. If a drop fails, or its job still can't start, the
worker drops nothing for ten minutes.

### Qualify a fleet storage layout

Use this gate for [fleet storage](design-fleet-storage.md) before co-locating
control, compute and storage. The new writers run only on disposable
`myce dev` roots.
The offline command below checks operator evidence. It grants no live role.

1. Schedule an isolated native replica of the intended layout. Record the
   release, OS and filesystem versions, device ancestry through the physical
   host, control CPU and memory reserves, service budgets, mount options and
   workload in a private manifest. Use existing separate ext4 journals with
   barriers, or a fully allocated direct-I/O control loop with working
   flushes. On APFS reserve the control peak on a separate volume. Include
   WAL and recovery. Keep the file
   store, worker state (attempts, scratch, logs, temporary files) and cache
   (downloads, environments, builds) outside every protected filesystem.
   Constrain the worker and all its descendants to these data roots. Check
   their open files and mounts during each phase, including nested mounts.
   Reject any unaccounted writer, unknown backing or lost flush.
2. For each already-awake machine, prepare a private JSON report like this
   one. Substitute actual absolute directories, physical domain IDs, the
   installed worker inventory, current shared profile reserve in GiB, peak
   control reserve in bytes and manifest digest. Use the APFS container
   UUID as Pool on macOS. Use the outer allocation pool for loop images.
   List all essential host, disk, appliance and gateway dependencies under
   Backing. Add a service root for every critical filesystem. A mounted
   CIFS share needs Role `share` and its absolute `Mount` above `Path`.
   Use `offer` for an owner-selected directory. An inventory consisting
   solely of offers can check a fixed NTFS data drive on Windows.

   ```json
   {
     "Candidate": {
       "Worker": {"role": "node"},
       "InteractiveReserveGB": 0,
       "Reserve": 8589934592,
       "Workload": "MANIFEST_DIGEST",
       "Roots": [
         {"Role":"control","Path":"CONTROL","Pool":"P1","Backing":["DISK"]},
         {"Role":"service","Path":"SERVICE","Pool":"P1","Backing":["DISK"]},
         {"Role":"state","Path":"STATE","Pool":"P2","Backing":["DISK"]},
         {"Role":"cache","Path":"CACHE","Pool":"P2","Backing":["DISK"]},
         {"Role":"store","Path":"STORE","Pool":"P2","Backing":["DISK"]}
       ]
     }
   }
   ```

3. Run `myce queue check-storage --inventory < report.json` and save the
   layout digest. Repeat before each arm and after a restart. Requalify
   on change. In private scratch under each offered root, sync 8 MiB of
   random data and its parent directory. Close, reopen and verify SHA-256.
   Use direct readback and verify server-side stable flush on the NAS.
   Detach the scratch share and require a refusal without local creation.
   Test [the pause file](#pause-copying) with the API unavailable. On a
   missed check-in, service deadline or sync over 100 ms, stop issuing
   bulk I/O within one second. A failed abort rehearsal blocks both arms.
4. Capture ten idle minutes with at least 300 FULL syncs and normal
   check-ins. Trace every SQLite, WAL and directory
   sync with monotonic timestamps. Record expected check-ins per worker
   per window, service request durations, writeback stalls and per-stream
   progress. Stop on a trace gap or any gate failure.
5. Run two fresh arms for at least 1,800 continuous seconds **each**.
   Use identical approved load, request cadence, filesystem, priorities,
   concurrency and starting free space. Run sustained service requests
   and keep workers busy. Repeat cold large locked builds, verified repair
   copies and full checkpoints concurrently.
   From an ordinary job repeatedly write and sync a 64 MiB burst and then
   create 23,000 small files without delays, also exercising the largest
   intended job bursts. Use disposable scratch, recycle each batch and
   preserve the floor. Record completed cycles for every stream. Keep
   arbitrary job writes unpaced throughout. The **Control** arm has no
   kernel cap or application pacing. For **Trial** change only managed
   copy pacing, keeping background priority and the job workload fixed.
   On failure reduce competing work or change layout and repeat both arms.
   If any required workload or telemetry is unavailable, leave the layout
   unqualified.
6. Add top-level `Control` and `Trial` objects to the report. Each needs
   `Layout` (the digest), `Seconds`, `Syncs`, `MaxSyncUS`, `ExpectedCheckins`,
   `Checkins` (on-time windows only), `ServiceRequests`, `MaxServiceUS`,
   `DeadlineUS`, `Builds`, `Bursts`, `Repairs`, `Checkpoints`, `Catchups`,
   `UnpacedJobs`, `Uncapped` and `UnpacedBulk`. Use integer microseconds
   rounded up and the service's predeclared deadline. Repeat for each
   service. Require at least 300 syncs, maximum 100,000 µs, zero missed
   check-ins and every deadline met in both arms. Run
   `myce queue check-storage < report.json` against the same mounted roots.
   Keep the report and traces together privately. Independently review
   before activation. Never wake a worker or inhibit sleep for storage.

### Keep a second copy on a NAS

The queue keeps its database, uploads and newly published files on its local
disk. A Linux queue can also keep a copy of every file in a dedicated
directory on a mounted share. The same copies let it free its local disk when
that runs short. Create the directory on the share and write `file-store.json`
beside the queue database with the private paths:

```json
{
  "root": "/absolute/mount/queue-store",
  "mount": "/absolute/mount",
  "min_free_bytes": 0
}
```

Setting `mount` turns the second copy on. Without it the queue uses local
storage only, in `root` when specified or beside the database. A zero
`min_free_bytes` uses the volume's normal floor. With a mount this setting
applies to the share, and local admission still uses the queue host's volume
floor. A file that would take the share below its floor waits for a later
minute while smaller ones are still copied. Other NAS writers can still
consume free space.

Files are copied in this order: the newest checkpoints of unfinished jobs,
then files as they land, then older files. Project wheels are copied the same
way. Once an hour the queue compares its index with the names and sizes on
both disks, so a copy that disappears is made again.

A file the queue finds on the share counts as a copy only after the queue has
read it back once and its SHA-256 matched. For a new copy it writes, the
queue checks the SHA-256 of the bytes it sends and flushes the final name.
A damaged copy is made again from the local file, and the replacement is
read back before it counts. This
reading comes after all copying, and new files are copied in between. The
results are kept in `file-store.checked` beside the database, so a restart
doesn't read everything again. A copy that fails any later reading loses its
place there before the queue does anything else.

A file that can't be read or written is tried again a minute later, then set
aside until the next hourly comparison or until it is uploaded again. A folder that can't be listed, a record that can't be saved or a
queue disk gone read-only doesn't hold up the other files either. Copying
stops only while the share is gone, `file-store.pause` exists or the queue is
stopping. `myce health` shows `waiting` with a reason until nothing is left
over.

`myce health` reports the state on its `File copies` line, and
`myce health --json` under `file_copies`:

- `one_copy` counts files with at most one copy known to be good. It is the sum of the
  next four. A file kept by two machines without a NAS isn't counted.
- `queue_disk_only` counts files still waiting for their copy. It reaches
  zero when the backlog is done and rises briefly as new files land.
- `nas_only` counts files whose local copy was removed because the queue's
  disk needed the room. They stay at one copy until they expire.
- `unchecked` counts files whose copy on the share was found there and hasn't
  been read back yet, with or without a local copy.
- `worker_only` counts files kept only by one worker.
- `no_copy` counts files the index names that have no good copy anywhere.
- `unreadable` counts files the queue's disk couldn't read back. They are
  skipped, logged and tried again every minute, except those with wrong bytes.
  An upload replaces those.
- `unindexed` counts files on the share that the index doesn't name yet. A
  file whose row the queue refused is tried again every minute.

Beside those, `one_copy_decisions` counts the submissions and results that went
ahead with one copy of a file since the queue started, and
`last_one_copy_decision` says when the last one did. Only a queue with
`"standbys": true` waits for second copies, so only that one counts them.

Copying runs at idle I/O priority on Linux and rests after each MiB for as
long as that MiB took to reach the share's storage, so it slows down when the
disk or share is busy. Only copies that make room for waiting uploads skip the
rests. Set
`nas_copy_bytes_per_second` in the same file for a fixed ceiling as well. One
budget covers these copies and the queue backup. The
queue reads it at startup, and an omitted or zero value sets no ceiling. Use
the [shared disk gates](#share-a-queue-hosts-disk-with-a-worker) to choose it
before the first backlog is copied.

#### Check the settings first

Write a changed `file-store.json` somewhere else and check it with the `myce`
of the release that will read it, before you install the file, restart the
queue or approve a release:

```sh
RELEASE_MYCE queue check-file-store --db /path/to/queue.db --candidate /path/to/new-file-store.json
```

Then install that same file. The check needs neither the database nor access to
the share, so check the share itself too. For SMB, the queue host's CIFS client must send SMB FLUSH and the storage
server must honor it. The supported setup uses Samba `strict sync = yes`,
ext4 with its ordered journal and write barriers, and storage that honors
flushes. Check those settings before allowing reclamation. On ext4 a rename
marks the renamed inode dirty in the journal transaction, and a full file
fsync commits through that transaction. [ext4 rename](https://github.com/torvalds/linux/blob/master/fs/ext4/namei.c) · [ext4 fsync](https://github.com/torvalds/linux/blob/master/fs/ext4/fsync.c)

#### How the queue's disk gets room back

When the queue also runs a worker,
a job ready except for disk space can raise the free-space target on their shared
volume. The planner includes outstanding writes and subtracts what the
worker can free itself. The queue waits for enough verified, aged copies
to cover the gap, then uses the usual paced pass and rechecks free space
before each removal. A storage quota still applies. Check the job's disk
hold and the cold store's health if the share is unavailable or full.
This makes room for queued work. It does not reserve space for a future
process outside the queue.

Between transfers, routine cleanup removes the largest eligible local files
first, regardless of free space. A file qualifies when its NAS copy has been
checked and aged for 30 minutes, nothing holds it, and at least 30 minutes
have passed since it was last named or uploaded. The queue accepts a
checkpoint only once each part is on its own disk. It keeps the previous
generation until the worker uploads every missing local part. When
the queue keeps refusing checkpoint uploads, job status and `myce wait`
show the reason and the age of the last accepted save. If a final
publication stops making progress, the worker releases the attempt
and uses the last accepted save if the job resumes. A visiting queue
follows the owners' storage rules. When local space falls below
100 GB or a quarter of a smaller disk, or a job or upload needs more room,
the pressure pass can also demote held files outside the live saves, or
prepare new copies for later. The queue keeps local files for at least 30 minutes after
making or first finding each NAS copy. Before unlinking, it flushes the cold
file by its final name, reopens it with direct I/O, and checks size and SHA-256
against the queue index. The hash catches damaged bytes even when the file's
identity, size and mtime are unchanged.

Replication and routine cleanup take one-minute turns. They finish the
file they start, then let scans and retries run before the next turn.
Routine cleanup reads with the background pacing above. A fresh upload
or live save can wait for the current routine turn and its last read.
New disk pressure interrupts that read so the pressure pass can take over.
Routine cleanup also yields while a production attempt is preparing or
running on the queue's computer. Copying and pressure cleanup continue.
A queue restart or a lost cold copy restarts the waiting period. A missing or
read-only share defers local removal. The share's free-space floor holds
new copies while already verified copies can still make room locally.
If verification is slow, the local file stays until it completes. Hot reads and
uploads use the local store, while reads of files kept only on the share
retry when it is unavailable. Both copies follow the same default 72-hour retention. Protect
cold-only blobs with your storage backup if the share's underlying volume can
be lost.

#### Keep the share's recycle bin out of it

When setting up or moving the cold store, check the server's recycle policy
for the managed job-file directory. If the server matches individual
directory names, use a dedicated store name unique across the share.
Check that everything beneath it belongs to the job store, including
temporary files and upload staging. Keep backups and recovery databases
outside it. A rule matching every directory named
`blobs` can affect other projects. Test through the queue's mounted share
with disposable files.
Verify that a nested test file under the exclusion bypasses recycling and
that a control elsewhere on the share still reaches the bin. Recheck the
effective rule after the storage server regenerates its configuration.

The queue logs successful cold-tier expiry unlinks and their referenced
bytes on the cold-tier loop, including while demotion is paused. Already
absent blobs contribute zero. A share's recycle bin can keep the removed
bytes allocated. A restart can lose unreported counts.

#### Pause copying

Create `file-store.pause` beside the database to stop copying at its next
read, defer local removal, and fence local reclamation.
The pause can't interrupt an outstanding kernel I/O request. Keep it
present until the release and mount have been verified.
After removing it, confirm the queue logs a verified demotion when local
space needs headroom, and fetch an affected blob by SHA-256.

#### Restore after losing the queue's disk

Have these ready before you start. The configuration files come from your
private inventory:

- `queue-backup.db`, from the backup directory on the independent mount;
- `file-store.json`;
- `queue-backup.json`, so backups continue.

A `queue-backup.bin` belongs to the retired replicated queue, and this release
can't read it.

[Restore and verify the database](#restore-an-independent-queue-backup) in an
empty local store. Install the configuration and mount the share before making
the recovered queue reachable by workers or producers.
Files are served from the share at once. Every copy is read back once, because
the record of earlier checks was on the lost disk, so `unchecked` starts high
and falls. Jobs resume from the checkpoint the backup knows, which can be up
to one backup interval old.

Files stored after the backup are on the share without an index row. The queue
verifies each one, logs it and gives it a row, so it can be read or named again
and ordinary retention removes it after 72 hours. A file whose expiry was
already ordered is left to that removal, and a damaged one is removed and
logged. A file that hadn't been copied when the disk was lost is gone:
if the backup names it, health counts it under `no_copy`.

#### Remove an earlier checkpoint mirror

Earlier versions wrote accepted checkpoints a second time into a
`mycelium-checkpoint-mirror` folder under the worker's `nas_root`. Nothing
reads or cleans that folder any more. Its files can be the last copies: the
store drops a finished job's checkpoint when its retention ends, 72 hours by
default, and `queue_disk_only` counts only files the queue still indexes. Look
up each SHA-256 from the folder's `checkpoint.json` files in the store on the
share. Delete by hand what is there. For the rest, ask the job's owner first.
Delete mirrored checkpoints that older versions
left directly under the checkpoint root only after checking they aren't a
project's own data. `nas_root` still serves shared inputs. If
`tmp/cold-tier.partial` is left in the store's folder on the share, delete it
too: unfinished copies are now kept beside the file they become.

### v7 worker storage reservation

Each worker lends Mycelium one storage reservation, `storage_gb` in its
config (`myce install worker --storage-gb N`).
Its caches, environments, inputs, models and attempt writes all count
against it, and it never takes the volume below the disk floor. Without
`storage_gb`, writes may use the room above the floor and the hourly pass
restores free space to 100 GB or a quarter of the volume, whichever is smaller.
To change it,
edit `storage_gb` in the installed config. The worker applies it at its
next disk pass, at most an hour later. A lowered reservation trims the
store back inside it.

Everything inside is evictable except what is pinned: entries a live
attempt or stage holds, and writes still reserved. A write that needs room
evicts entries nobody uses first, then retained failure files, then
entries only queued work reads; the queue fetches those again when it
places that work. Within each group the entry worth least goes first. Its
value is how often and how recently this machine's attempts read it,
times the seconds a fetch or build of it took, per byte. The worker keeps
that history in `cache-value.json` in its state root.

`storage_gb` sets the size of the reservation. To offer space for
[kept copies](files.md#two-kept-copies-with-or-without-a-nas), add
`--storage-role storage`.
Kept files are pinned until the queue releases them. To lend a spare disk
or a NAS share instead, mount
it, create the folder, and install the worker that mounts it with
`--storage-disk PATH --storage-disk-gb N`. Install marks the folder with an
ID; the worker lends it only while that mark is readable, so an unmounted
share is never written to, and a share lent by two machines counts once.
Check worker copy protection with `myce file holdings` under `copies`.
With a mounted queue file store, `myce health` shows protection on the NAS.

While a job waits, the plan names the machine it is fenced for or most
likely to get. Each check-in names that machine's highest-ranked such job
whose cached inputs it lacks. The worker fetches that job's source, files,
shared inputs and models into its cache, one job at a time. On Linux it
uses the idle I/O class. The fetch stays inside the reservation and may
evict only entries nobody reads; it never takes a running attempt's or
queued work's entries. A fetch ahead of need teaches an entry's cost but
not a read. Ephemeral jobs and machines that keep no data never prefetch. Background passes never take what queued work reads.
At startup and hourly the worker brings the store back inside the
reservation, retries outstanding demand and prunes abandoned staging.
Staging asks the same sweep for room. A build with unresolved process custody
stays in place. If a worker reports `installer_stop_failed`, drain it and
check that the installer processes are gone before clearing the hold. Use
the machine and attempt IDs in the hold to trace the reservation.

An interrupted uv install starts with an empty environment and reuses
the finished package downloads. Public registry pins in `requirements.txt`
also resume unfinished wheels, kept as `SHA256.partial` beside the verified
archives in `public/downloads/public-wheels`. The ready marker is written after the installed
wheel records are checked.

On Linux or macOS, an operator can send `SIGUSR1` to the running v7 worker
to reclaim every eligible idle cache entry on its cache volume. With Linux
systemd, use `systemctl --user kill --kill-whom=main --signal=SIGUSR1 myce-worker.service`
after verifying the running release supports it. The worker applies the same
holder and custody checks and logs completion or deferred removals. Attempt
cleanup and queue result expiry run on their own eligibility rules.

If upload admission hits the disk floor, the queue wakes its file retention
sweep. A worker on the same host and volume also receives the upload's disk
demand at check-in. Queue files keep the configured retention window, 72 hours
by default. A failed unlink stays indexed so the next sweep can retry it.

The checkpoint publisher retries removing superseded generation directories
after acknowledging a newer generation. If the worker loses the exit,
cannot adopt the process tree, or receives no result acknowledgement, it
keeps the attempt files for operator recovery. Its worker state root holds
the path, time and reason in `preserved/ATTEMPT.json`. Check custody and
retrieve any unique files before releasing one of these directories.
If file storage refuses a failed job's report, the job's failure names the
file. A worker whose policy allows retained data saves just the refused
report in `preserved/ATTEMPT.reports/` when it can. A successful re-upload,
a switch to no retained data, or expiry of the job record removes the copy.

### Publisher trust

`myce release approve VERSION` reads the queue's approved release, fetches
`VERSION/release.json` from the directory beside it and verifies it with the
queue's publisher key and CA. On first setup, provision publisher trust
locally on the queue host with `--release-manifest RELEASE_JSON --release-key
PUBLIC_PEM --release-url HTTPS_PUBLISHER_DIRECTORY` (plus `--release-ca
PUBLIC_CA_PEM` for a private CA) on the normal queue command. Keep the
existing queue config and state. The same local route rotates the publisher
key or moves the publisher. After a rotation that kept an older approval,
approve once with the same flags on `myce release approve`. If the queue
reports `release_publisher_key_unavailable`, provision trust first.

## Check queue activation

A deploy proves its own restart: the [receipt](#deploy-a-v7-hotfix) needs a
status snapshot in which the queue and every online worker report the
release. After any other restart, check that the service manager shows a new
start (`systemctl --user show myce-queue.service -p MainPID,InvocationID`,
or a new PID in `launchctl list`), then run
`myce status --sections machines --json`. Confirm `queue_release` is the
expected release and every online worker is `fresh`.

## Update a single hub built from source

If the queue and its only worker were installed from a checkout, update the
source in that checkout and build it:

```sh
go build -o myce ./v7/cmd
```

Find the worker's ID with `myce status --sections machines`. Run
`myce host off HOST --wait --timeout 30m` with that ID. Wait for
`"quiescent": true` before stopping the worker. If the wait times out, check
`myce host status HOST` for `waiting_for`. A quiescent host can still
report `disk_cleanup` for released attempts. The worker keeps retrying,
and `myce health` shows cleanup failures that persist for an hour.

Stop the drained worker with `systemctl --user stop myce-worker.service` on
Linux or `launchctl bootout "gui/$(id -u)/local.mycelium.worker"` on macOS.
Then reinstall both roles:

```sh
./myce install queue
./myce install worker
```

The queue restarts briefly and keeps its jobs and saved settings. Check
`myce status --sections machines` for a fresh worker check-in after the
restart, then run `myce host on HOST` to accept work again.

## Rolling fleet upgrades

[The deploy command](#deploy-a-v7-hotfix) approves the release.
Previously printed invites stay bound to their original release. Generate new
invites after approval.

Approval sets the fleet target and the onboarding default. The queue replaces
its own service first. Once it reports stable health on the target, workers
pick up the release on eligible check-ins. Offline workers catch up when they
return. An online drained worker upgrades and retains its drain. Running
attempts continue through live takeover when the worker proves exact custody.
When custody cannot transfer, the worker upgrades after its obligations clear.
If an urgent repair requires stopping work, use the existing authorized host
maintenance controls.

A GPU host with shared RAM hands a GPU job back while it has no GPU server for
it ([spec](v7/spec.md)). A queue from before that change keeps sending the job
again, so the queue must run the new release before any worker does. The deploy
command keeps this order. If you ship a release without GPU servers later, the
queue also goes first, so these repeats last until that host's worker follows.

A worker without GPU servers doesn't clear one that its predecessor left. After
such a release, look for one on the host as the worker's user:

```sh
find /sys/fs/cgroup -type d -name 'gpu-server-*'
```

Each folder listed holds a spare server that no job uses. End it with
`echo 1 > FOLDER/cgroup.kill`, then `rmdir FOLDER`. Leave other
`nvidia-cuda-mps` processes alone: they belong to running jobs.

Read `machines[].inventory.binary_sha256` and `worker_service` in
`myce status --sections machines`. Check `fresh` and `silent` before treating
a report as current. Older workers have unknown service status until they
report from the new binary.

For a unit that needs a stopped worker, use
`myce install worker --service-only --dry-run` to print the generated unit
and compare it with the installed unit on that machine. Arrange a maintenance
window, use `myce leave`, and wait for the worker and all job trees to exit.
Then run `myce install worker --service-only` to apply the generated unit
and load it. If the command reports `worker_install_busy`, the unit stays
pending. Binary convergence continues independently.

### Verify the installed consumer skill

After the queue and every expected worker reach the release, the deploy
script runs `myce skill install` with the signed CLI it just built. It uses
the release account's default agent folders. Codex uses the shared
`~/.agents/skills` folder, even with a custom `CODEX_HOME`. After a
successful shared install, unedited managed copies in `~/.codex/skills` and
`$CODEX_HOME/skills` move to backups. An edited or unmanaged copy or one
with extra files stays in place, with a reason in the installer output.
Passing a folder to `myce skill install DIR` acts on that folder alone.
A warning and `skill_refresh: failed` in the receipt mean the release still
succeeded. The installer tries every default folder, and reports any that
need attention. The installer stages the complete new bundle before moving
the old folder into the agent's backup directory under
`~/.local/share/mycelium/skill-backups/`, outside the skill search path.
Legacy replacement folders with a valid Mycelium marker move there on
refresh. Retired pages leave the active copy with the backup. Changed or
missing bundled files require an explicit `--replace`. Extra files move
with the old copy to a permanent backup, and the installer prints its path.
Finder's `.DS_Store` files and Python's `__pycache__` directories do not
affect refresh or backup retention. The installer keeps the newest automatic
backup, and backups from explicit replacements stay until you remove them.

Worker updates run under service accounts and leave agent folders alone.
Check other accounts, computers and custom folders separately.

Read the queue's signed release version from `myce status --json`
(`queue_release`). On each account and machine that supplies the skill
to agents, use the verified binary for that release. Run
`myce skill status --json` and confirm each used copy reports `current` and
the binary's version matches the queue. Include custom skill directories when
checking and installing. Keep the output private because it contains paths.

If a managed copy is stale, verify the binary with
`myce version`, run `myce skill install`, then
recheck. For an edited, unmanaged, newer or symlinked copy, inspect
`myce skill install --replace --dry-run` before an authorized replacement.

## Recover

- **Initial install stopped partway.** Fix the cause and rerun the installer.
  Existing installations keep their saved settings.
- [Worker restart and queue reconnect](#foreground-and-service-control)
- [Restore the queue from an independent backup](#restore-an-independent-queue-backup)
- [Recover a damaged standby copy](#recover-a-damaged-standby-copy)
- [Recover an empty installer journal after a Linux reboot](#recover-an-empty-private-installer-journal-after-a-linux-reboot)
- [Other recovery procedures](#other-recovery-procedures)

## Foreground and service control

On a Linux computer without a working systemd user session, use
`myce install queue --foreground` and `myce install worker --foreground` to
write the local settings. Run the printed queue and worker commands in
separate terminals, starting the queue first. To uninstall, stop the worker,
run `myce uninstall` while the queue is still running, then stop the queue
and run `myce uninstall --role queue`.

`myce join` runs a worker with the installed settings, or those in
`--config CONFIG`. Stop through the owning service manager or
foreground interrupt. Ctrl-C drains through a responsive queue. If queue
contact times out during that drain, the foreground worker stops locally and
keeps unpublished attempt custody in its spool for the next worker start.
An unavailable queue cannot authorize a new payload.
`myce host status HOST` reports a worker's GPU inventory.

A worker using a joining file rediscovers the queue after consecutive check-in
connection failures. It keeps its running attempts and verifies the invitation's
certificate pin and credential before switching to a reachable member. The last
successful check-in address stays available alongside discovery at startup and
during reconnects. The original joining address still identifies local attempt
state.

A worker or queue starts by itself after a restart, an update or a crash. While
something it needs is only late or busy, such as a mount, a full disk, a locked
database or a port still in use, it keeps trying and logs
`start: waiting for ...`. A missing or damaged configuration still ends the
start with an error. systemd then starts the service again after a pause that
grows to 15 seconds, and never gives up. That rule is the drop-in
`10-keep-running.conf` beside the unit; each start writes it, so an update
brings it to an existing installation.

An environment setup that can't stop yet, for example one waiting on a stalled
disk, holds only its own folder and memory. The worker takes other work and
clears the folder once the setup has gone. `myce health` shows it as
`Clearing a stopped environment setup`, and marks a worker that stopped
checking in as `DOWN`.

## Remove a worker for good

Run `myce uninstall` on the worker. On macOS, run it from the account that
installed the worker. For a temporary departure, use `myce leave` and rejoin
later.

Uninstall stops new work and waits for the queue to hold nothing from this
machine. Resumable work saves and moves. Other work finishes on the worker, or
`--now` stops it and restarts it elsewhere. `--now` also deletes files that only
this machine holds without waiting for copies. Then uninstall stops the service and
deletes the binary, configuration, credential copy, log and worker state. The
[file cache helper](#let-the-worker-drop-file-cache) goes too, or uninstall
prints the command that removes it where that needs a password.
On a Mac joined through the app, uninstall removes Mycelium's private data
subfolder and leaves the chosen folder and any other files in it. You can
choose the same folder when joining again. If the disk is disconnected or
uninstall cannot verify that the data belongs to this installation, it reports
the path it left behind. Older app installations used the chosen folder
directly, so uninstall leaves its contents and reports their size when
available. NAS data and other external storage stay in place. Keep the queue
reachable until uninstall finishes. On macOS, uninstall stops the worker and
removes its LaunchAgent before deleting worker data. If cleanup stops partway
through, run uninstall again from the same account before rejoining. If
uninstall reports a mounted disk inside worker data, eject that disk or
restart the Mac, then run uninstall again.

`myce uninstall --role queue` stops the local queue and deletes its state,
including its jobs and database. Follow the queue backup procedures first.

Run `myce leave --name MACHINE --now` from any authorized machine to forget
a retired machine. The queue can forget a silent machine with no holds, or
one past the custody deadline whose expired work has all been offered to
peers. If its worker returns, it introduces itself with its inventory.

## Queue backup, restore and relocation

Mycelium has one SQLite writer. Queue loss stops submissions, new starts,
acknowledged cancellation and queue-mediated routing. Running commands may
continue, subject to their inputs and external dependencies. Moving the queue
changes its failure domain; it does not provide automatic failover or replicated
availability. Keep the database on a local filesystem, not a network share.

The database holds project receiver URLs and credential digests. Make every
backup or copy owner-only: run `sqlite3 .backup` and any copy under `umask
077`, check the result is mode `0600` in a `0700` directory.
Rehearse on an isolated queue fixture before an authorized cutover. Measure disk
headroom, transfer and verification time, and restore/rejoin time for the actual
roots; derive downtime and recovery expectations from that rehearsal.

### The planner

The queue uses `pour` for placement, delivery and previews. It logs and ignores
legacy `planner` and `shadow` settings. To roll back, restore the previous
release with its default planner. Running attempts keep their grants.

The queue accepts the old `rebuild_for` and `rebuild_projects` settings for
configuration compatibility. It ignores them. Historical GPU translation
records and proofs remain readable. Keep `"rebuild_for": []` if rolling back to
a release that could start translated jobs. Releases from before translation
support can accept old translated results as inputs to production. Run those
producers again as written before production takes their results on such a
release.

If the planner crashes, nothing new starts, running work goes
on, and `myce health` shows `planner_failed` with the cause. The queue tries
again at every pass. The crash itself is in the queue's log.

### When the queue finds damage

The queue checks each row when it reads it. After a
clean stop it serves at once. After a crash it first checks the structure of
its database, which reads all of it: about two minutes for 20 GiB on a disk that
reads 180 MiB/s, and longer if the disk has other work. The log says so when the
check starts and when it passes. `queue.db.unclean` records the crash until
then, so a start that is stopped during the check leaves it to the next one.
Each backup checks every page
and row of its copy. If that has not happened for a day, or after a crash, the
queue checks its own database in the background once it serves. The empty file
`queue.db.checked` carries the time of the last full check. Background checks
and backups rest at least as long as they work, and end when the queue stops.
If any check fails, the queue stops, logs what is damaged and records it in
`queue.db.damaged`. While that file exists, a start checks the whole database
before serving and refuses to serve if it is still damaged. The service manager
keeps starting the queue, and each start logs the damage, but reads the
database again only if the file has changed or an hour has passed. Restore a
backup as described below. The next start removes the record once the database
passes.

### When the queue's database is mostly waste

If more than half of the database, and at least 1 GiB, is free pages or change
log rows that an earlier release stored whole, the next start after a clean
stop rebuilds it before serving. It copies every other row to
`queue.db.shrink`, compares each with its checksum and the number of rows with
every index, checks the new file and renames it over `queue.db`. The time
depends on the rows kept, not on the waste, and the log gives both sizes.

The old file stays as `queue.db.before-shrink` until everything in the new one
has passed a check. The queue starts that check as soon as it serves, then
removes the old file. If the check finds damage, the queue stops and the old
file stays. It lacks what was committed after the rebuild, so compare it with
the latest backup before you restore either.

The queue starts at its old size, and logs why, whenever a copy might not be
complete: after a crash, while `queue.db.damaged` exists, if a table has no
index to count its rows by, or while another process reads the database. It also
does so without free space for twice the rows kept. Damage found by the rebuild
is handled as described above. An interrupted or failed rebuild leaves the old database
untouched and `queue.db.rebuild-tried` beside it. Starts within the next hour
serve at the old size. A later start after a clean stop tries again; remove
that file to try sooner.

If you made `queue.db` a symlink, all these files are beside the database it
points to. A link to a missing file refuses to start.

### Schedule queue backups

Create a private directory on an independent mount. Add `queue-backup.json`
beside `queue.db`, with the absolute `mount`, the private `directory` on it,
and `interval_seconds` between a finished pass and the next. Copies share the
background allowance set by `nas_copy_bytes_per_second` in `file-store.json`.
`myce health` reports the last backup's age, progress during a copy, and
refusals. The queue's log gives the cause of a refusal.

The queue publishes `queue-backup.db`. Each pass copies
one committed state to a private staging file beside `queue.db`, checks every
page and row there, then copies it to the mount and checks that copy before
replacing the previous backup. Later passes update only changed pages in a
plain database's local staging file. The stage occupies local space for one
complete copy between passes. A restart discards that stage and waits until
the published backup is as old as the interval. Allow space on the mount for
the previous backup and the new one. A pass refuses to replace a
backup of another queue or a newer one. Start a new queue once before adding
`queue-backup.json`: a new queue refuses a directory that already holds other
files.

#### Restore an independent queue backup

To restore, stop the queue, move the damaged `queue.db`, `queue.db-wal` and
`queue.db-shm` aside and run `myce queue restore-backup BACKUP_FILE QUEUE_DIR`
with absolute paths. The command refuses a directory that still holds a
database or a queue member, and publishes the restored one only after checking
it against the digest in the backup. It prints the backup time and event
sequence. A valid older backup can pass every check, so compare the printed
time and sequence with the intended recovery point before bringing the queue
online. Keep a newer candidate and the restored directory separate while
checking them.

Decisions made after the backup are lost. Keep workers and producers away
while comparing acknowledged submissions, cancellations and results with the
restored history. Preserve worker spools and external files before reconnecting.
A finished result can settle an attempt the backup still knows. If the backup
predates the grant, the result may be declared stale and the same job may run
again. Account for effects the command already performed before admitting a
rerun.

The restored queue keeps its ID, but refuses to replace a backup made before
the restore. Move the old `queue-backup.db` aside once the restored queue is
verified, and backups continue.

### Run the queue on more than one machine

`"standbys": true` in the queue's `config.json` turns on
[a queue that survives its own machine](design-queue-failover.md). It's off by
default. Use it on generated data until the remaining build steps are done.

**Turn it on only when every machine that could hold a copy runs a release that
has #4178, and turn it off before you install an earlier one.**
In earlier releases two members can win the same vote, and both then confirm work
that the other never sees. One such member in a group does no harm. Two do.

After a restart, the queue picks up to two other machines and gives each a full
copy. Their workers set that up. Members reach each other on the port above the
one other machines join at. Open both in each member's firewall, which usually
takes an administrator. `queue_holders` in `myce health --json` lists the
members, which of them vote, and how far behind each one is. To keep a machine
out, set a [`queue` rule](scheduling.md). A machine whose clock is more than two
minutes off most others holds no copy.

If the queue was off for over a day, or a clock is wrong, a start finds this
computer's clock far past the last time the queue knew. Nothing is then deleted
for its age by that clock until the queue's home, or most of the computers that
report, show the same time. Until then only the time that passes counts, so
clean-up goes on by itself, later.

**Keep a member fenced after putting its disk back to an earlier image.**
The queue cannot detect a whole-disk rollback. If the restored member forms a
quorum with a lagging voter, it can lose confirmed jobs. Follow the
[disk-image recovery steps](#recover-a-damaged-standby-copy) before reconnecting it.

With three members, any one can die and the queue goes on by itself. With two,
the second machine only holds a copy: the queue stops when its home does, and
carries on when the home is back. The copy then serves if the home's disk is
lost.

**A member that loses its log or its disk counts as off** until the queue has given
it a new copy. If another of the three is off at that moment, the queue stops, and
goes on by itself once that one is back. So don't clear a member's folder or replace its disk while
another one is off.

**If the home is lost with two machines, or two of three members are lost for
good,** start a new queue from a copy that's left:

1. Make sure that the lost machines stay off. Their queue would go on beside the
   new one.
2. On the machine that's left, stop its queue service and run
   `myce queue copy --key KEY_FILE /ABSOLUTE/PATH/new.db`, with the key described
   below. It says if the last decision may be one that was never confirmed.
3. On the machine that will run the queue, put that file into an empty queue
   folder as `queue.db`. It isn't encrypted. Workers follow it if it also has the
   old joining identity, which every member keeps in `joining/identity.json`.
   [A consistent restore](#consistent-copy-and-restore) lists
   the rest.
4. If a lost machine comes back, run `myce uninstall --role queue` on it. It
   won't join the new queue, and members of the old one can't connect to it.

**The copies are encrypted**, each page of them, wherever they are on a member's
disk and on their way to it. That covers names, paths, commands and output, and
what was deleted. The home's own files in `standby/` are the same. Its key is
`queue.key` beside the database at the queue's home, and `queue.key.ID` in the
NAS folder of the queue's files. The database names the ID of the key it needs,
so a damaged or wrong file at home is replaced from the NAS, and the one there is
never overwritten by another. Standbys normally keep the key in memory only. The running
queue grants the key based on fleet API credentials and a claimed current
member ID. A home that cannot run the queue uses the shared joining identity,
the caller's address and the members' voter lists. Without a NAS, save the
home's current `queue.key` in secure storage independent of the home. After all
survivors restart with home gone, use `myce queue copy --db QUEUE_DB --key KEY_FILE NEW_DB`
to recover from a stopped copy. If the surviving group still has quorum, supplying
the saved key as `queue.key` beside one survivor's database also lets the group
serve again. Give only that queue's service account access to the file.

With the setting off, the queue's database is a plain file. Its backup always
is: restoring one needs no key.

**Retiring a machine that held a copy requires replacing the fleet token,
joining identity and database key.** Schedule the rotation as maintenance.

1. Exclude the machine with a [`queue` rule](scheduling.md#machine-and-queue-restrictions), revoke
   its worker credential with `myce detach NAME`, and keep its old queue service
   off or isolated from the fleet.
2. While the survivors still use the old credentials, remove `standbys` at home
   and restart it. Wait until home serves from the plain database and the
   survivors have given up their old copies. Drain and uninstall workers that
   need to reattach while they can still contact the old joining address.
3. Stop home. Set aside the old `queue.key` securely if you need to read historical
   backups, then remove `queue.key` and `joining/identity.json` from the active
   queue folder. Run `myce install queue` with a fresh `MYCE_TOKEN`. Give
   token-based clients the new token and reattach workers using the new joining
   identity.
4. Turn `standbys` back on. Home makes a new database key and the eligible
   survivors get new copies. Check that the old token is rejected, that old
   joining pins fail, and that the expected members hold copies.

A retired machine may still read an old copy with a key it kept. Rotation
protects copies made with the new key.

A machine that leads has to answer as the queue within 30 seconds of its last
progress. If its disk hangs, its port is taken or something else holds it up, it
gives the lead up. For a while it then hands the lead on if it gets it again,
and the queue doesn't move home while the home has no room for it.

Results, saves, submissions and extension registrations then also wait until
their files are on the NAS or kept by another machine. Only the NAS keeps a
second copy of project wheels. A decision goes ahead with one copy of a file if
[no other place can take it or its time is up](design-queue-failover.md#how-it-works),
and `myce health` counts those decisions.

#### Send the queue's commits through a log

For the startup error about damage, see
[recover a damaged standby copy](#recover-a-damaged-standby-copy).

The queue then moves into `standby/`, beside where it was. Each commit is synced
to a log there before any reply leaves. The log writes a copy of the queue,
`copy-*.db`, with a checksum for every page. At each start the queue proves every
page of that copy and makes its working database from it, so the folder needs
room for the database twice, plus the log. Turning the setting on or off makes a
changed copy first and swaps it in whole, which needs room for three. If it's
interrupted, the next start goes on from the one that was whole. Never delete or edit anything there.

To turn it off, remove the setting at the queue's home and restart the queue.
The other machines give up their copies, and the queue goes back to its plain
file, not encrypted. If another machine runs the queue, the home
first gets it back. Do that before you go back to a version from before this feature's file
format, which has `queue.db` in `standby/`: that version stops with a panic on
the new files, and this one refuses its files. Neither harms them.

To look into the queue's data, whether or not this setting is on, use:

```sh
myce queue read 'SELECT count(*) FROM jobs'
myce queue copy /ABSOLUTE/PATH/TO/new.db
```

`read` prints rows as `sqlite3` does, with `|` between columns. `copy` makes a file
that any SQLite program can open, for longer work. It's refused if it would fill
the disk. `read` holds its rows in memory and prints them at the end. While a
query runs, the queue can't reuse its write-ahead log, so use a copy for slow
ones. Both only read. They work
while the queue runs on this computer, and while it's off. When it's off, they say
so, and may show a last decision that was never confirmed. The queue can't start
until such a command ends. On a computer that only
holds a copy of a running queue, they say that the queue runs elsewhere. Run them as the
user the queue runs as. Name a queue that isn't installed with `--db QUEUE_DB`.

Don't open any file in `standby/` with another program. The queue keeps SQLite's
write lock between decisions, so a program that writes to its working database
usually gets "database is locked". One that waits can still get in as a decision
ends, which is likely on a Mac. The queue then ends before it confirms that
decision. The next start is without the change, and works on a new database in
another folder, which that program doesn't have open.

#### Recover a damaged standby copy

If a start says that this machine's copy of the queue is damaged, a file in
`standby/` isn't what the queue left, or `standby.proof` beside it doesn't show that
the log there is whole. A damaged, missing or older file is found, and so is a
missing folder. So there is nothing to delete by hand. The queue won't run on that, and leaves the folder as it
is. Look for a failing disk. What to do next depends on who else holds the queue.
Find out on the other machines, because this one's list of them can be out of date:

- **Another machine does.** Don't restore a backup: it's older than what they
  confirmed. Once this machine reaches the queue that runs there, it discards its
  copy and gets a new one by itself, under a new name. If only one other machine is
  left and it waits for this one's vote,
  [start a new queue from the copy there](#run-the-queue-on-more-than-one-machine).
  If this one keeps saying that its copy is damaged, check that it can reach the
  queue.
- **Nobody does, for certain.** Keep the folder. `myce queue copy` may still get the
  queue out of it, and says if the last decisions could be missing. Otherwise
  [restore a backup](#restore-an-independent-queue-backup) into an empty directory.

**If a member's whole disk or queue folder was restored from an older image,**
its voting state and `standby.proof` were rolled back together. Recover it in
this order.

1. Keep the restored queue service off. Isolate its client and peer ports from
   the fleet before booting the restored image, and keep a separate, untouched
   copy of the entire image.
2. Check from the other machines that the current queue has a serving quorum.
   If only one intact member is left and it cannot get a quorum, keep the old
   group fenced. [Start a new queue in an empty folder](#run-the-queue-on-more-than-one-machine)
   from that intact member's copy.
3. With the restored service still stopped and isolated, record its old ID from
   `standby/id`. Remove `standby.proof` beside `queue.db`, then remove
   `standby/id` from the restored active folder. If interrupted here, keep the
   service stopped and finish removing both files before starting it. Keep the
   other files so the service can find the current group.
4. Allow only traffic needed to reach and join the serving group, then start
   the restored service. It gets a fresh ID and joins as a nonvoter. The serving
   group removes the old membership, sends a new copy and promotes the fresh
   member after catch-up. If interrupted after starting, resume with the fresh
   state. Keep the older image isolated.
5. Compare `standby/id` with the recorded ID and verify the replacement has
   caught up (`behind` is zero or omitted) and is the restored machine's only
   entry in `myce health --json`. Wait for its vote before lifting the remaining
   isolation.

An error about a missing permission, a full disk or a file that is in use isn't
about damage. Fix what it names and start the queue again.

`queue.db` becomes a link that leads nowhere. Offline commands and releases that
don't know the log refuse to open it, because a decision written without the log
would be lost. To go back to such a release, first remove the setting and
restart the queue. That brings the copy up to date, proves it, puts it back as
`queue.db` and removes the folder. Then install the older release.

If the queue refuses to start because `standby/` holds a queue and
`queue.db` doesn't lead there, someone put another file in its place or removed
the link. Move away the one that isn't yours. To put the link back, run
`ln -s standby/needs-a-newer-myce/queue.db queue.db` in the queue's folder.
Restore a backup into an empty directory, as above.

If the disk fills up, the queue ends and starts again until there is room. What
it confirmed is kept.

The setting needs a disk that can hold links, so it doesn't work on Windows
without the right to make them.

### Open a queue from before the plain database

Releases up to the tag `replicated-queue-last` could keep the queue in a
replicated format, in a `member` folder beside `queue.db`. Later releases
can't read it and refuse to start beside such a folder. Build `myce` from that
tag and follow its
[move instructions](https://github.com/1kuna/mycelium/blob/replicated-queue-last/docs/operations.md#move-the-queue-to-a-plain-database).
After the move the old records stay in `member-ended`, with the cluster's
private keys. The queue doesn't use that folder.

### Roll back one v7 release

The supported rollback is to the immediately preceding v7 release on the
plain queue database, when the release instructions confirm compatibility.
Stop the current queue before opening that same database with the previous
binary. Keep its configuration, file stores and worker caches in place.
Workers from either of the two releases can report to the queue during the
change. A saved prefix for a pinned model can be resumed and verified by
the previous worker.

For other release pairs or an incompatible state change, follow the
[v7 hotfix](#deploy-a-v7-hotfix) or restore a complete generation as described
below. The pre-v7 queue format is outside this rollback path. r6.77 cannot
read v7 state, and [finalization](https://github.com/1kuna/mycelium/blob/3d6c3424e3a5e80d8e73accd32b5917a1f1838f9/docs/v7/cutover.md#finalize-the-cutover)
retired its rollback state ([#2962](https://github.com/1kuna/mycelium/issues/2962)).

### Preserve one complete generation

Inventory the active configuration and every referenced root. Preserve privately:

- SQLite DB and any WAL/SHM companions, including job/key/attempt/custody history,
  learned curves, live policy, maintenance and release approvals. Paused jobs,
  their reason/expiry/revision and waiting qualification jobs are live state;
  preserve them with their original submission keys, inputs and queue age.
- Queue file store (`blobs/`, `project-wheels/`, `uploads/` and `tmp/`
  beside the v7 database by default), the configured cold-tier root and
  mount, accepted upload prefixes and state, expiry and restoration
  markers, retained logs and any other referenced roots.
- Joining identity (`DB.joining` by default), certificate/private key, enrollment
  authority and existing credential. An identity change invalidates existing pins.
- Saved config, catalogs, policy/bootstrap files, publisher trust, credential
  references and service metadata. Record effective limits, retention and timeouts;
  persisted live policy must not be replaced with stale bootstrap YAML.

Shared checkpoints/models stay on their existing storage with relative
assignments. Configure destination-local mount roots and preserve worker spools
and identities in place. Never restore an older worker ledger under the same
identity. Across operating systems, preserve configuration meaning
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
   Keep the verified backup. Restore all state before starting a fresh
   installation; never expose an empty DB or newly generated identity. Run
   `myce queue claim` only on the queue that replaces the source, never on a
   rehearsal copy. Use the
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

Point an installed worker at the moved queue. It keeps its other settings:

```sh
myce install worker --queue NEW_QUEUE_ORIGIN --dry-run
myce install worker --queue NEW_QUEUE_ORIGIN
```

A pinned worker repairs its saved joining address with the saved certificate
pin, so pass the new HTTPS joining origin. On the same local network, workers
also find the queue by themselves and save its new address, but only the original:
a copied or restored state folder has the same key, so the queue records which file
on which disk is its own, and a copy is neither announced nor followed. When a copy
replaces the old queue, turn the old one off for good, then run this on the new one:

```sh
myce queue claim
```

It takes effect within seconds, without a restart. Run it once too on a queue
installed before this check, whose log says so; until then its workers keep the
address they have. A clone of the whole disk can't be told from the original, so
never run both. Filesystems without a lasting volume ID, such as a container's own
layer, can't be claimed.

A queue
with a new identity needs each worker removed (`myce uninstall`) and joined
again with a new line. Commands on a worker follow its saved address. Refresh
environment variables and consumer endpoints that name the old one. Do not disable pin checking, hand-edit authority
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

## Recover an empty private installer journal after a Linux reboot

An interrupted installation can leave an empty `.myce-build-step.json`
on older workers. Keep the attempt reserved while investigating. Verify
the previous and current boots in the host journal, the original private
grant, the worker installation and its managed cgroup containment.
Require independent evidence that the installer ran before the reboot,
the attempt never started its payload, and no tree or mount still uses
the directory. Keep custody if any evidence is uncertain.

For that exact grant, a host administrator can publish one JSON object
atomically at `/run/myce-verified-installer-exit`. Use root ownership,
the unprivileged worker's primary group and mode `0640`. Keep this file
in the root-controlled run directory, outside worker storage. Set
`boot_id` to the current kernel boot ID, `granted` to the original
grant timestamp from the worker record, `step` to the absolute empty
journal path and `plan_sha256` to the SHA-256 of the adjacent
`.myce-plan.json`. The worker checks the evidence on its regular
reconciliation pass, including all live installer groups. A running
installer or ambiguous kernel evidence defers recovery. Normal queue
reconciliation controls replay and release. Verify both the attempt
outcome and cleanup receipts before removing the evidence file.

## Other recovery procedures

- **Reimaged v7 host with lost custody:** Use a fresh invite to join the
  reimaged worker. The installer assigns a new machine ID when the local
  custody ledger is gone. After the old ID has expired and peers have been
  offered replacements for its work, forget it with
  `myce leave --name OLD_MACHINE --now`. See the
  [custody model](v7/custody-model.md).
- **NAS mount lost or slow:** see [NAS mounts](#nas-mounts).
- **Accelerator quarantined after driver faults:** a Linux worker reads the
  kernel journal (`journalctl -k`) as its own account and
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
- **Fleet service behind its target:** inspect the worker's service log and
  check convergence in the [deploy receipt](#deploy-a-v7-hotfix).
- **Queue check-ins slow under disk load:** time synced writes on the queue's
  volume and look for gigabytes in `Writeback` in `/proc/meminfo`. Remove any
  worker bandwidth cap and rely on [I/O weight](#share-a-queue-hosts-disk-with-a-worker).
- **Shared host under owner pressure:** expected; see
  [shared interactive hosts](#shared-interactive-hosts).
- **File store full:** a worker on its volume frees the room; see [disk](#disk).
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

### Look up a past placement wait

On the queue host, set `job_id` to the job ID and read its wait transitions.

```sh
journalctl --user -u myce-queue --grep="queue: wait job=$job_id " -o cat
```

Each line's `at` is the planner's decision time. A later line changes its
`code`, machine or kind of refusal. `end=true` closes the last reason. Numeric
readings describe the transition and do not generate further lines on their
own. Read `myce status JOB_ID --history` alongside the journal for attempt
and job state times, including pauses, resumes, cancellations and restarts.
A queue restart starts a new wait timeline for jobs still waiting. A
restart or a pause between planning passes can leave a wait without an
`end=true` line. Journal retention limits how far back you can look.

For a pipeline, look up the resident job ID for the item's pipeline and stage
to see the resident's placement wait. The item's status may show that reason
while the stage waits for a resident to start. Item waits on upstream work,
an available resident or downstream queue room appear in item status.

`route=forecast_deferred` gives the best start-now machine and variant
that placement left open because another route was expected to finish sooner.
CPU events include the worker reading and booked and launching cores. Growth
events report separate allowances for the incoming job, individual running
jobs and the largest late growth shared across settled jobs, in bytes.

### Hosts and devices

```sh
myce host status HOST [--wait] [--history]
myce host off HOST [--wait] [--timeout 30s]       # finish running work, take no more
myce host off HOST --stop [--wait]                # take no more; requeue running work
myce host on HOST                                 # release your hold
myce host profile HOST --shared=true --interactive-reserve-gb BURST_GIB
myce host profile HOST --shared=false
myce host off HOST DEVICE --reason TEXT
myce host on HOST DEVICE
```

Plain `host off` keeps one hold per agent session on the host or device.
`host on` releases that session's hold and shows any remaining owners,
reasons, creation times where known, and commands to lift them. If holds
remain and yours could not be released, the command exits nonzero. Older
clients and shells without an agent session share a separate hold. To lift
one specific hold, use
`myce host on HOST --hold ID`. The queue logs explicit maintenance lifts.

For a **timed hold**, name the exceptions once on the machine.

```sh
myce host off HOST --until 21:00 --only PROJECT,OTHER/eval,'*/interactive' --reason "release test"
myce host status HOST
myce host on HOST --hold ID
```

Use today's future local HH:MM or an RFC3339 timestamp with offset. The
queue stores the absolute end in UTC. For a repeated local hour, give an
explicit offset. Job status shows the end in the reader's local time zone.
Unlike the informational
`--expected-return`, this expires automatically. Without `--only`, all new
non-production work waits or runs elsewhere. Repeat `--only` or separate
exceptions with commas. A project matches all its classes, `PROJECT/CLASS`
matches one and `*/CLASS` matches that class for every project. Names are
exact. Every active hold and the normal policy must allow a job. Plain
`host on` leaves timed holds alone. Running work continues unless you add
`--stop`. Production is exempt unless you give both `--block-production`
and `--yes`, even when this is its only machine.

`myce extension check` submits jobs under the `extension-check` project.
If a release needs to check its packages on a machine held for its project, use
`--only PROJECT,extension-check`. This also allows other projects' package
checks, which are usually short.

Timed holds follow the machine ID across departure and rejoin. Before returning
to a queue release without timed holds, list them with `myce host status HOST`
for each affected machine. **The old queue stops enforcing them.** Wait for
expiry or arrange ordinary maintenance first if the restriction must continue.
The records survive older machine writes. Returning to a supporting release
restores enforcement until the original deadline.

Before rolling back to a queue without per-session maintenance, record
the plain holds and coordinate with their owners. The older queue uses one
reason per host or device. Its next machine write drops the individual records,
and one `host on` can reopen the host for everyone.

Production waits when its eligible hosts are disabled. Explicit start and
give-up deadlines still apply. Host status shows the installed
role and slice, interactive reserve, attempts and holds. With `--wait`, host
maintenance waits for a fresh report proving quiescence. A timeout leaves
custody as recorded by the queue. See [shared interactive hosts](#shared-interactive-hosts)
for the profile sequence.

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
whole host uses `myce extension check --reserve`. It ends with its job; cancel
the job to end it early.

### Project policy

Edit the queue's live policy using the revision you exported.

```sh
myce policy get --yaml --config QUEUE_CONFIG > policy.yaml
# edit, then use the exported revision
myce policy set policy.yaml --if-revision N --config QUEUE_CONFIG
```

Verify a placement rule using entries with the same project and classes as
the intended submissions. In `myce spec check --resolve --entry NAME`,
confirm that the approved machine is eligible and that the alternate machine
is refused by the class rule. Check an experiment entry against that alternate
machine before relying on it for comparisons.

To keep a computer for some kinds of work, whatever the project, list the
classes it takes. A rule per project misses the next project's name.

```yaml
machines:
  MACHINE: {classes: [production]}
```

`MACHINE` is its ID as `myce spec check --resolve` prints it. `myce policy set`
warns when no machine by that name has joined; one that is only offline counts
as joined. Confirm with `myce spec check --resolve` that an experiment is
refused there. Work already running there finishes. To undo it, remove the rule.

A queue from before this setting starts with the rule stored but **ignores it**,
so the machine takes every class again. Setting a policy there drops the rule
for good. After going forward again, check `myce policy get --yaml` and put the
rule back if it is gone.
[Project placement policy](scheduling.md#job-priority-and-owner-policy)

### Disk

Each worker's storage reservation governs its admission (see
[the worker storage reservation](#v7-worker-storage-reservation)). The queue
file store keeps the disk floor (50 GB free) as its limit.

Inspect checkpoint evidence with `myce status JOB_ID --history`.

Submission resolves the selected entry to a job spec, then archives
its selected source. Use `myce run --class CLASS -- COMMAND` to set a job
class for an inline command. Use
`myce init` for new entries. Use `myce dev --workers N` to vary worker count in a disposable queue
with one fake GPU per worker. Run `myce extension check` on the target worker
to qualify an extension.

### Model cache

Model snapshot admission and worker cache trim reclaim entries without job
references. Running and stopping attempts, unreleased attempts, host releases
and preparation plans keep their snapshots, as do local readers, builders and
attempt pins. Queued and paused jobs fetch their snapshots again when placed.
When a snapshot blocks admission, the refusal records its key and referencing
job IDs.

Model snapshots stage against live disk headroom, like every other cache. A
storage refusal records the bytes that admission still needed. The queue charges them on that
host's cache volume and offers the job there again only on a newer disk
reading with room, so the job holds on `disk_headroom` instead of retrying on
a timer.

### Shared interactive hosts

Use the normal queue-first release to install shared-host support. Choose a
positive whole number of GiB for `BURST_GIB` based on the extra memory the owner
needs during a busy period. To enable the shared profile, drain the host first.

```sh
myce host off HOST --wait --timeout 30m
myce host profile HOST --shared=true --interactive-reserve-gb BURST_GIB
myce host status HOST
myce host on HOST
```

Let attempts finish naturally. A timeout leaves maintenance in force.
Resume the wait with `myce host status HOST --wait --timeout 30m`. The queue
requires a fresh, quiescent worker and completed disk cleanup before
switching the retention profile. Check `interactive_reserve_gb` before resuming
lending. To remove the override, use `myce host profile HOST --shared=false`
in the same sequence. The installed role and slice still apply.

To change an existing shared reserve, run the same `myce host profile HOST
--shared=true --interactive-reserve-gb BURST_GIB` command while the worker is
reporting fresh RAM readings. Running attempts keep their grants. A higher
reserve can hold new offers until enough memory is available.

A shared host is the last choice, because jobs there slow down whoever works on
it. A job goes there only when no other host can start it about as soon: within
a few seconds, or a tenth of the job's own run if that is longer, counted from
when it was queued. Production and interactive work still go where they are done
first, and work that fits nowhere else runs there as before. On shared hosts
macOS runs the supervisor and its descendants at background priority, including
installers, extension setup and checks, sidecars and the main command. Build
volume helpers, macOS cache and job permission tools, and Linux overlay
helpers also run in the background. Linux and WSL keep each
job's share, or use nice 19 without cgroups. CPU lending follows the
OS scheduler and any installed slice.

Admission keeps the larger of the installed and interactive reserves free.
The queue subtracts it once from physical RAM, accounts for memory in use and
job commitments, and caps lending at any installed slice. For example, a
4 GiB slice can still lend 4 GiB with a 12 GiB reserve when physical room
permits. A profile that leaves zero capacity
is refused. An owner burst can delay a start.
Shared hosts delete each job's files with it, and keep only
[environments, within a share of the free disk](files.md#environments-on-shared-machines).
To keep none, install the worker with `--storage-role no-retained-data`.
The installed reserve continues to govern memory stops for running attempts.

An isolated installer that takes over two seconds to stop leaves a cleanup
hold. On shared hosts, `myce host status HOST` and `myce status --json --sections machines`
show `build_cleanup` with cause `build_cleanup_pending`, reserved bytes, owner
and deadline, even after the requesting job leaves. After five minutes
the owner changes to `operator`. Follow `next` by draining the host with
`myce host off HOST` and inspecting the worker logs for the stalled installer.
The worker keeps the RAM reserved until both the stop call and the installer
tree finish. Confirm quiescence before switching shared mode or resuming.

### Keep a computer's network quiet for a while

Something on a shared Wi-Fi or a thin link can need steady timing for a few
minutes, such as live video between two devices. On the computer whose uploads
get in its way, run:

```sh
myce quiet 20m               # submissions from this computer share 5 MB/s
myce quiet 20m --rate 0.5    # megabytes a second, from 0.1
myce quiet                   # show it
myce quiet off
```

It slows the files that `myce` and the Python client of this account submit
from this computer. Together they stay within the rate, and running uploads
follow within a tenth of a second. Jobs are still submitted. An upload held up
for more than a second says why and until when on stderr, also with `--id-only`
or `--summary`. Run it again to extend it or change the rate; the latest call
wins. It ends by itself at the time given, at most an hour away, even if the
program that asked has died or the computer restarted.

These are not slowed:

- Results and saves that this computer's worker sends. A finished job would
  hold its cores and memory until they arrive. If that traffic is too much,
  turn the worker off first: `myce host off --wait HOST`.
- Files that only this computer has and another one needs. While it is quiet,
  another computer or the queue sends every file it also has.
- Downloads.
- `myce` and Python clients older than this command.

On Windows each Python process keeps the rate by itself.

### Network and discovery

Workers find the queue by mDNS (`_mycelium._tcp.local.`, UDP 5353) and
authenticate it by the certificate pin in their invitation; the advertisement
carries the computer's name and the pin, and no token. A queue that starts before its
network is announced once it can be. Discovery needs no other software. Where multicast is blocked (other subnets, guest
networks, WSL2 NAT), pass a reachable HTTPS origin with
`myce invite --queue HTTPS_ORIGIN`. The
queue serves joining machines on a fixed port (`myce install queue
--joining-listen`, default `:7332`), so a saved address survives restarts. Workers
save the last working address and [follow the original queue](#preserve-endpoint-authority-and-verify-cutover)
to a new one. Don't disable firewalls to fix discovery.

On macOS, a launch agent needs Mycelium allowed once under System Settings >
Privacy & Security > Local Network; until then every LAN address gives "no
route to host", and the worker log says so. The approval belongs to the
signing identifier `io.github.1kuna.mycelium` at the installed path
(`~/.local/share/mycelium/worker/myce`). After an in-place upgrade, macOS sees
the new binary, finds that approval and re-reads the binary from the path,
with nobody at the Mac, so the installer refuses a binary signed otherwise.
Processes started over SSH aren't subject to it, so test reachability under
launchd.

The same approval applies when setting up a newly dedicated Mac.
An existing dedicated Mac may already have a system-wide network exemption
from an earlier setup. See [Apple's explanation of Local Network privacy](https://developer.apple.com/documentation/technotes/tn3179-understanding-local-network-privacy).

That refresh happens only while no Local Network alert for the identifier
is waiting on the Mac's screen. Never start a copy signed
`io.github.1kuna.mycelium` from another path under launchd (a shadow canary,
a probe): on a headless Mac its alert stays open, and the installed worker
then stays blocked across every upgrade (#2904). Sign test builds with
another identifier. A launch daemon doesn't avoid this: on macOS 27 a daemon
running as the user is blocked the same way, and only root is exempt.

To recover a Mac whose worker gets "no route to host" under launchd while
SSH reaches the queue, first find and remove any second copy with this
identifier, or it will raise the alert again. Then answer the alert on the
Mac's screen, or on a headless Mac drop it by ending the process that shows
it, which macOS starts again when needed:

```sh
killall UserNotificationCenter
```

If check-ins still fail, restart only the worker with
`launchctl kickstart -k gui/$(id -u)/local.mycelium.worker`. It adopts its
running attempts. The Mac doesn't need a restart. The Mac's unified log shows
the refresh as `nehelper` "Local network allowed by preference for myce".
Read it with `/usr/bin/log show`; zsh has its own `log`.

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

- [xe preemption timeout](../deploy/xe-preempt-timeout/README.md).
