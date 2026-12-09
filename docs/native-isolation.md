# Native job isolation

Jobs run as ordinary processes under the worker's account. What they can reach
depends on the isolation mode. None of these is a hostile multi-tenant
boundary: root, kernel exploits and other unsandboxed processes of the same
user are outside it.

## Modes

| Mode | Files | Network |
| --- | --- | --- |
| Unsandboxed (default for plain commands, MY-25) | Everything the worker user can read, except the worker credentials below | Ordinary host network |
| `isolation: sandboxed` | Its own attempt folder, declared inputs, prepared environments and caches; other jobs' files denied | Offline unless `needs.network: true` |
| `isolation: ci` | Sandboxed, plus a private `HOME` (`{work}/.home`), no shared model library, and on macOS no `/Users`, `/Volumes`, network mounts or NAS root | As sandboxed |

New extension registrations default to sandboxed. `isolation: unsandboxed`
stated explicitly needs a public `reason`. A sandboxed stage on a worker that
can't confine it fails to launch; there is no unconfined fallback.

Every job gets a managed working folder, `TMPDIR` and scratch, a filtered
environment without `MYCE_TOKEN`, its assigned devices, and cgroup or RSS
memory enforcement.

### Worker credentials in unsandboxed jobs

Plain and unsandboxed jobs can't read the Mycelium install root
(`~/.local/share/mycelium` or the configured one) beyond their own attempt
files, any installed role's configuration, credential, environment or joining
files, the worker's secret root, or the worker user's credential stores:
`~/.ssh`, `~/.config/gh`, `~/.git-credentials`, `~/.netrc`,
`~/.docker/config.json`, `~/.aws`, `~/.config/gcloud`, `~/.kube` and the macOS
login keychain (`~/Library/Keychains/login.keychain-db`, `login.keychain`).
`nativeCredentialStores` in the code holds this list. Tools that read those
stores (`gh`, git HTTPS credentials, registry logins, cloud CLIs) lose them in
jobs; pass any access a job needs as a declared input.

- **macOS:** a Seatbelt profile denies those paths. Setuid tools (`sudo`,
  `crontab`) and programs that call `sandbox_init` themselves are refused.
- **Linux:** Landlock (ABI 2 or later) denies reads of those paths and implies
  `no_new_privs`. A worker without Landlock logs that it can't withhold them.
  Files created during the job directly in a parent of a denied path (such as
  `~/.gitconfig` rewritten by rename) aren't readable by that job.

Linux workers refuse direct container-runtime commands, including simple
inline shell invocations, with `job_container_escape`. Plain jobs can use
Unix sockets in their workspace. When the worker can access a standard local
container-runtime socket, it uses bubblewrap to hide that endpoint in the job's
mount namespace. If the worker's namespace probe fails, plain jobs run with
their usual credential protection and Unix socket access. The `findings`
field in `myce host status HOST` reports that the runtime socket is reachable
from jobs. An administrator can [grant user namespace access to bubblewrap
through AppArmor](#optional-administrator-action-per-host-apparmor-user-namespaces)
or remove the worker account's access to the runtime socket. The worker caches
the namespace probe for its service lifetime, so restart it after a launcher
or namespace policy change.

### Platform details

- **Linux namespaces:** private user, mount, PID, IPC and network namespaces
  with a read-only host view and Landlock content grants; only reserved
  sidecar loopback ports. Linux does not yet offer outbound network to
  sandboxed jobs, so declare `needs.network: true` only where a host qualifies
  it; otherwise submission is refused with `no_qualified_target`.
- **Linux fallback (Landlock and seccomp):** content limited to granted paths,
  but file metadata (`stat`, `chmod`) is not isolated, and reserved sidecar
  ports are reachable on any address.
- **macOS Seatbelt:** targeted denials of other jobs' files, worker storage and
  credential roots; Metal stays available. `needs.network: true` grants
  outbound access except other loopback services and the queue's port.
- **Windows:** the native lane runs plain CPU commands with a restricted
  medium-integrity token, private attempt directories and Job Object custody.
  The token runs with the account's standard-user access to ordinary Windows
  and toolchain files. Mycelium's ACLs withhold worker credentials, the
  worker process and other attempts. The native lane has ordinary network
  access and accepts default isolation.
  The WSL2 lane uses the Linux sandbox for plain CPU and CUDA commands.
- **ci mode:** git, Go, npm, pip and cargo write caches in the private home.
  `GIT_CEILING_DIRECTORIES` stops at the attempt folder; set
  `GIT_CONFIG_NOSYSTEM=1` if git fails on unreadable system files. Toolchains
  installed under the worker user's home aren't visible: declare an
  environment. Only workers advertising `native_isolation_ci` run ci jobs.
- **macOS memory:** native CPU jobs have no kernel memory ceiling; the worker
  samples RSS and stops an attempt that exceeds its limit or causes sustained
  memory pressure.

`myce host clear-isolation HOST` clears a host's isolation hold after you
repair the job-specific path or grant it named.

## Declaring outbound access

```yaml
needs:
  network: true
```

Declare downloads or external APIs the payload makes at run time. Environment
and input preparation happen outside the payload and keep network access.

## Optional administrator action: per-host AppArmor user namespaces

On a host with `kernel.apparmor_restrict_unprivileged_userns=1`, v7 can
use bubblewrap when the installed `bwrap` binary has a scoped AppArmor
profile. An administrator can add it if the distribution does not supply one.
Use the resolved path of the system-managed `bwrap` executable and keep
the global restriction enabled.

```text
# /etc/apparmor.d/bwrap
abi <abi/4.0>,
include <tunables/global>

profile bwrap /usr/bin/bwrap flags=(unconfined) {
  userns,
  include if exists <local/bwrap>
}
```

Review existing profiles before loading the exception. The following probe
must run as the worker account because root bypasses this restriction.

```sh
sudo apparmor_parser --replace /etc/apparmor.d/bwrap
bwrap --unshare-user --unshare-pid --unshare-net --die-with-parent \
  --ro-bind / / --dev /dev --proc /proc -- /bin/true
```

The worker selects its sandbox when it starts. After the next worker upgrade
or maintenance restart, confirm that its inventory lists `bwrap` and run a
sandboxed job on that worker. The exception permits user namespaces for any
local user who can invoke the profiled `bwrap` executable.

## Linux core routing for ephemeral attempts

[Ephemeral worker data](files.md#ephemeral-worker-data) needs a file
`kernel.core_pattern`, or the Mycelium core router, so a crashing job's memory
never lands in a core file. A pipe to apport or systemd-coredump is refused.
The router is a separate, host-wide, privileged install
(`deploy/myce-core-router`, `deploy/myce-crash-router.service`); it forwards
non-Mycelium crashes to the saved apport handler and discards ephemeral cores.

Withhold the host (`myce host off HOST --wait`) and confirm no pending
ephemeral custody. Then, from the release's checkout on the worker, with the
real unit and state folder:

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

Repeat the config step for every worker service on the host, and keep a
positive `kernel.core_pipe_limit` in an operator-owned sysctl file so it
survives reboots. `sudo /usr/local/libexec/myce-core-router --expire` expires
ordinary cores. The router is installed separately, so a worker upgrade leaves
it in place.

To qualify a host, submit a copy of
[fatal.yaml](../deploy/qualification/fatal.yaml) with a fresh key, restricted to
that worker, and watch it:

```sh
sudo python3 deploy/qualification/observe-fatal.py "$WORKER_STATE" \
  "$JOB_ID" "$ATTEMPT" "$SESSION" --worker-cgroup "$WORKER_CGROUP" --wait 60
```

Require exit 134, a `MYCE_CORE_CAPTURE=suppressed_ephemeral` journal entry
from `myce-core-router` for that PID and attempt, and no new file in the core
store.

To undo: drain, then `sudo systemctl disable --now myce-crash-router.service`
(it restores the saved apport pattern), restore the previous
`kernel.core_pipe_limit`, restore the three `.before-ephemeral` files (or remove
what this procedure installed), and `sudo systemctl daemon-reload`. Workers then
withhold ephemeral capability.
