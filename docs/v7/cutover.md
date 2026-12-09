# v7 fleet cutover and rollback

This runbook turns the r6.77 fleet into v7 in one planned pause, and back
again if needed ([spec §6](spec.md#6-cutover)). It is driven by
`scripts/v7-cutover.sh` from the operator's Mac. The script reaches each
machine through a shell prefix you give it and never prints the fleet token:
v7's installer reads r6.77's credential and joining files by path, in place.

## What it does

| Phase | Where | What happens |
|---|---|---|
| `build` | operator | Builds v7 `myce` for each machine's OS and architecture (macOS with cgo, so build on a Mac), the import driver (`v7/cutover/cmd`) and r6.77's export (the deployed tag plus `v7/cutover/export_overlay.go.txt`). |
| `preflight` | every machine | Copies the binaries to `~/.local/share/mycelium/.v7-cutover/`; checks that each role is an r6.77 install that's running; records hosts already off, with their mode, reason and expected return; takes an online backup, exports it (with r6.77's own answer to the planned drain of every other host), imports it into a scratch root and prints the report; then, when that import passed, runs v7's install dry run onto it with the carried settings. Exit 3 means a production blocker, and the queue's install dry run waits until a later preflight finds none. |
| `drain` | queue | First asks r6.77's own drain predicate, on a fresh backup, whether it lets every host be turned off in turn: r6.77 refuses a planned drain of the last enabled host able to start open production work (a queued production job with a start deadline, or a production stage waiting on `after:`). A refusal stops the phase before any host is touched. Then `host off` with no new starts on every worker not already off; if r6.77 still refuses one (work submitted since the check), the hosts this drain turned off go back on and the phase stops. It refuses (and turns the hosts back on) if a production attempt is running. Then `host off --stop` on every worker, `host status --wait`, and waits until no attempt is in flight. A host already off gets `--stop` with its own reason and expected return, which r6.77 would otherwise replace. |
| `stop` | every machine | Stops each worker service, then the r6.77 queue. Before stopping a role it creates the role's rollback record, `.v7-cutover/r6.77/ROLE/`, so rollback restarts every role the cutover stopped. |
| `export` | queue | Final SQLite backup of the stopped database, `PRAGMA integrity_check`, r6.77's own export, then an import into the queue role's `v7/` root. Every step's exit status is checked: a database that is missing or empty, a backup SQLite rejects, or a backup holding no committed r6.77 queue state (the export reads its state marker before r6.77 opens it) stops the phase before anything is imported, and an import of no job is refused unless r6.77 itself held none. Every count is checked against r6.77's export summary, blobs are hard-linked, and the list of non-terminal job IDs is saved. The export reads each unfinished job's frozen environment bundle from the live store and r6.77 verifies it by digest; a bundle it cannot read stops the import (exit 1) until the bundle is restored or the job ends. The import then walks from each unfinished job through every job it depends on: its inputs, its extension's files and its checkpoint file and marker; the `after:` producer it still waits on and, through it, that producer's own needs (or, once it has succeeded, the outputs the job takes from it); and a fan-out parent's pieces, unfinished ones with their needs and finished ones with the outputs the parent will settle on. Each file r6.77's store lacks is listed with every record that names or needs it, and each job the walk reaches that the export lacks is listed with the jobs that need it. An unfinished production job that needs a missing file or job, directly or through a job it depends on, stops the import (exit 1) until it is restored or the job ends; for any other unfinished job it is reported, and the job fails in v7 as it would have in r6.77. Only when every count matches, every frozen environment was read, no unfinished production job needs a missing file or job and no production blocker remains is the import sealed, and the seal itself refuses an import with such a job: the seal names the database's bytes and every copied blob, so a rejected import, a changed database or a removed or altered blob never passes the install, which hashes each sealed blob again (about the import's file time again). |
| `install` | queue first, then the rest | Keeps a private copy of r6.77's `config.json`, `myce`, credential or joining file and service unit in the role's rollback record, marked complete with `kept`. Then `myce install ROLE` runs in place, with the personal flag from r6.77's `daily_use`. The installer keeps the host ID, the credential and joining files, the queue's TLS identity, the listeners, NAS root, owner reserve, native roots, the queue's health hook and completion receiver allow-list (`MYCE_HEALTH_NOTIFY` and `MYCE_NOTIFY_ALLOW` from its unit's drop-ins), and the role r6.77's queue held, with an interactive host's measured CPU and RAM allowances as its slice, and keeps every credential file the r6.77 install used hidden from jobs. It replaces the r6.77 queue only onto the import the `export` phase sealed. It writes v7 state to `ROLE/v7` beside r6.77's untouched `state/`, and starts the service. The account's consumer CLI link moves to v7. A rerun skips each role already running the staged v7 build and installs the rest. |
| `verify` | queue | Turns the drained hosts back on (hosts that were off before stay off, with their own reason and expected return), waits until each machine reports fresh, then checks every carried job ID is present. Placement is back on, so a carried job may be in any state: running, saving, paused, or finished in any way. |
| `rollback` | every machine | For every role with a rollback record: stops v7 and ends its attempts with SIGTERM (never SIGKILL: killing XPU work can wedge the driver), puts back r6.77's files and unit where install replaced them, renames `ROLE/v7` to `ROLE/v7.rolledback-TIME`, starts r6.77 on its own database the way r6.77's installer does and waits until its process runs (a loaded unit alone is not enough: launchd needs the running state with a PID, systemd a running main PID). A personal Mac worker's launch agent (`KeepAlive.Crashed`, no `RunAtLoad`) does not start on bootstrap, so rollback kickstarts it, as r6.77's installer did. A role the install never reached is simply started again. The record is retired only after the start, so a rollback that stops partway restarts the remaining roles when run again. Then it turns the hosts back on, and puts a host that was already drained back to drained with its own reason and expected return. |

`all` runs `drain stop export install verify` and prints each phase's time.
The cutover keeps r6.77's role directory and database in place. After
cutover, v7 worker retention removes the r6.77 worker's rebuildable caches
from the old state directory. A rollback rebuilds them as needed and renames
v7's state aside.

## Configuration

A private shell file. Never commit it. Host keys are shell names (letters,
digits, underscores).

```sh
WORK=/private/dir/v7-cutover           # binaries and the ledger, 0700
R677_REF=v3.1.0-rc.20261207.s100r6.77  # the deployed release tag
QUEUE=hub                              # the queue host's key
HOSTS="hub gpu mini1"                  # every machine
SH_hub="ssh -o BatchMode=yes -o StrictHostKeyChecking=yes hub"
ROLES_hub="queue worker"
SH_gpu="ssh -o BatchMode=yes -o StrictHostKeyChecking=yes gpu"
ROLES_gpu="worker"
SH_mini1="env"                         # this machine
ROLES_mini1="worker"
```

Optional: `WINDOW` (default `1h`), how soon a queued production job's start
deadline blocks the cutover; `QUIESCE_TIMEOUT` (default `60m`) for
`host status --wait`; `REASON` (default `v7 cutover`). `SVC_KEY=process` runs a
role as a plain background process instead of launchd or systemd. It exists
for rehearsals only.

`build` signs the Mac binary with `MYCE_DEVELOPER_ID` from the environment,
as a release does, so each Mac's Local Network approval carries over to v7
([operations](../operations.md#network-and-discovery)). Never run the signed
binary from another path under launchd on a Mac before the cutover: the
Local Network alert it raises, left unanswered, blocks the carry-over (#2904).

Each machine needs `python3` and a POSIX shell, and the queue host also
needs `sqlite3`. Linux workers need systemd 254 or newer
(`DelegateSubgroup`).

## Run it

1. Pick a quiet time: no production attempt running, none due within the
   hour, and no queued production job r6.77 refuses to let the drain strand.
   Avoid a production morning by choosing the time, not by holding work.
2. From a clean checkout of the candidate on the operator's Mac:

   ```sh
   scripts/v7-cutover.sh CONFIG build
   scripts/v7-cutover.sh CONFIG preflight
   ```

   Read the report. **Retired format** lines are jobs v7 runs in the current
   format: a non-production one restarts from scratch (accepted), while a
   production one blocks until it finishes. A job whose `after:` input r6.77
   bound to a producer's NAS path, directly or through a stage it waits on,
   is one: v7 stages only digest-backed inputs. **Missing** lines are file
   references r6.77's store already lacked, each with the records that name
   it; an unfinished production job that needs one must have it restored or
   be ended; so must a **missing job** an unfinished production job depends
   on. The timing line measures the backup, export and import on the
   live database, so it predicts the pause. Exit 3 means wait for the named
   production jobs (including any **r6.77 refuses to drain host** line) and
   run it again.
3. Run the cutover:

   ```sh
   scripts/v7-cutover.sh CONFIG all
   ```

   It stops at the first failure with `STOP:` or a message from the machine.
   Every phase can be rerun on its own once the cause is fixed. `install`
   keeps the first copy of r6.77's files, so a rerun never saves a
   half-installed v7 as "r6.77". A rerun after a partial install skips each
   role that already runs the staged v7 build (its binary matches the staged
   one, its config is v7's and its service is running) and installs the
   rest, so after a failed worker install you fix the cause and run
   `scripts/v7-cutover.sh CONFIG install`, then `verify`.
4. Prove it with the live canaries ([spec §7.4](spec.md#74-live-canary-per-machine-kind)),
   and check `myce skill status` on each account that supplies the skill.

## Roll back

```sh
scripts/v7-cutover.sh CONFIG rollback
```

Roll back within the first day, before anyone relies on v7 results. What is
lost:

- Every job submitted to v7 after the cutover, and every result, log and
  checkpoint v7 accepted. Keyed submissions can be repeated safely.
- Progress v7 attempts made since the cutover. Their jobs resume in r6.77
  from r6.77's last accepted checkpoint, or from scratch if not resumable.
- Changes made through v7 (policy, host maintenance, cancellations).

r6.77 resumes exactly the queued, paused and running state it had at the
final backup. The hosts the cutover turned off are turned back on.

## After the rollback window

Remove `ROLE/state` (r6.77's state, including its database), the
`.v7-cutover/` stage and `ROLE/v7.rolledback-*` once nothing uses them, with
the sweep's evidence. Environment caches rebuild once on first demand.

The queue install carries r6.77's health notification: the path the queue
unit's drop-ins give `MYCE_HEALTH_NOTIFY` becomes the v7 config's
`health_hook`, which the queue runs with `--check` at start. A hook that fails
its check stops the queue from starting.

## Known gaps

- A worker drop-in directory beside a unit keeps applying to the v7 unit.
  Check `systemctl --user cat myce-ROLE` on each Linux machine before the
  cutover.
- launchd units were exercised only by linting the generated plist. The
  rehearsal ran the Mac worker as a plain process, because a second
  `local.mycelium.worker` agent would replace the real one. Rollback's
  start and liveness check are tested against disposable agents under their
  own labels with both r6.77 lifetimes.
