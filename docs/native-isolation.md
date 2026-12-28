# Native job isolation

Jobs run as ordinary processes. What they can reach depends on the isolation
mode and the worker's platform. None of these is a hostile multi-tenant
boundary: root, kernel exploits and other unsandboxed processes of the same
user are outside it.

## Modes

| Mode | Files | Network |
| --- | --- | --- |
| Default for plain commands, or explicit `isolation: unsandboxed` | Everything the worker user can read, except the worker credentials below | Ordinary host network |
| `isolation: sandboxed` | Its own attempt folder, declared inputs, prepared environments and caches; other jobs' files denied | Offline unless `needs.network: true` |
| `isolation: ci` | Sandboxed, plus a private `HOME` (`{work}/.home`), no shared model library, and on macOS no `/Users`, `/Volumes`, network mounts or NAS root | As sandboxed |

New extension registrations default to sandboxed. `isolation: unsandboxed`
stated explicitly needs a public `reason`. A sandboxed stage on a worker that
can't confine it fails to launch; there is no unconfined fallback.

Every job gets a managed working folder, `TMPDIR` and scratch, a filtered
environment without `MYCE_TOKEN`, its assigned devices, and cgroup or RSS
memory enforcement.

### Supplied toolchains

Ordinary jobs can run supplied compilers from the worker's environment cache.
The cache is read-only to the job, including environments installed while it
runs. Build outputs and the job's own Go build cache are writable.

On Linux without bubblewrap, Landlock ABI 3 or later protects file contents and
directory entries in the managed cache. Earlier Landlock versions cannot
restrict truncation and workers need bubblewrap to run jobs on those kernels.
Landlock does not restrict changes to permissions, owners, timestamps or
extended attributes. Its write allow-list excludes the cache's ancestors.
When the cache is under the worker's home, a plain job cannot create a first
`~/.npm` directory or replace `~/.gitconfig` by renaming a new file into place.
The attempt's own working and scratch directories stay writable.

### Launch monitor guarantee

On macOS, Linux and WSL2, the supervisor starts in `/` and starts the
launch monitor there. Only the payload and its sidecars enter the job's
working directory. Cleanup tools can rely on the root macOS `sudo` monitor
and its monitor children inheriting no tenant working directory, open file
or memory mapping. At exec it receives only three pipes for control, output
and status. Exec discards the previous address space.

Other launchers receive control, output and diagnostics, a separate status
pipe and any prepared Linux environment mounts for that attempt. The
supervisor itself keeps the attempt's exit channel, log, exit record and
environment leases as needed. This guarantee covers inheritance, not files
opened by the job or the monitor's own system resources.

### Worker credentials in unsandboxed jobs

Plain and unsandboxed jobs can't read the Mycelium install root
(`~/.local/share/mycelium` or the configured one) beyond their own attempt
files and worker caches, any installed role's configuration, credential,
environment or joining files, the worker's secret root, or other paths the
worker explicitly hides. Pass any access a job needs as a declared input.

- **macOS:** a configured plain job runs as a separate standard user. macOS
  enforces the worker account's file permissions and ACLs. Workers without
  the job helper keep the Seatbelt profile, which denies those paths and
  refuses setuid tools such as `sudo` and `crontab`.
- **Linux:** bubblewrap masks those paths. On workers using Landlock, the
  kernel denies reads of those paths and enforces `no_new_privs`. A worker
  without either facility refuses the launch.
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

### Shared memory

Files in `/dev/shm` are RAM. On Linux each job has its own, which its command
and sidecars share. It counts towards the job's memory and ends with the job's
last process. A plain job's is as large as the machine's, and a sandboxed job's
is half the RAM. So a job finds nothing there
from an earlier one, and can't share files there with another job or with
programs on the machine. Pass files between jobs as outputs and inputs, and
keep what a resumed job needs in its checkpoint.

Plain jobs use the machine's `/dev/shm` instead where they can't have their own.
What they leave there holds memory until someone deletes it. That is so

- without bubblewrap, for Landlock has no private folders (`myce attach` says so)
- where `/dev/shm` is larger than half the RAM and bubblewrap is older than 0.7
- where the worker keeps its own folders under `/dev/shm`

The worker finds out at each launch. It never costs a machine its sandbox.

### Platform details

- **Linux namespaces:** private user, mount, PID, IPC and network namespaces
  with a read-only host view and Landlock content grants; only reserved
  sidecar loopback ports. Linux does not yet offer outbound network to
  sandboxed jobs, so declare `needs.network: true` only where a host qualifies
  it; otherwise the job waits as `cant_run_anywhere`.
- **Linux fallback (Landlock and seccomp):** content limited to granted paths,
  but file metadata (`stat`, `chmod`) is not isolated, and reserved sidecar
  ports are reachable on any address.
- **macOS Seatbelt:** targeted denials of other jobs' files, worker storage and
  credential roots; Metal stays available. `needs.network: true` grants
  outbound access except other loopback services and the queue's port.
  It applies to sandboxed jobs, extensions, and all jobs on workers without
  the plain job helper. macOS rejects a second profile inside Seatbelt.
- **macOS plain jobs:** on a [configured worker](operations.md#enable-plain-macos-jobs),
  a plain attempt leases one locked standard UID from a host pool. Its
  descendants keep that real UID across process group and session changes.
  The worker uses it to monitor and clean up the whole tree. After the
  processes exit, the worker revokes access to the attempt directory and
  retires the UID. The next attempt uses a fresh UID after the helper verifies
  that old per-user data is private. Files a job writes to other shared
  locations can persist.
  Commands such as `sandbox-exec`, `ps`, and `top` work in this mode. The
  owner's mode bits control the job's access to files it creates. The worker
  inherits read access to collect results and delete-child access on
  directories to clean up the attempt.
- **Windows:** the MSI creates a dedicated local standard user for native CPU
  commands. Each attempt gets its own Windows logon, working directory and
  temporary directory on the selected drive. Mycelium grants that logon access
  to its attempt and keeps worker credentials under the installing user's ACL.
  The Job Object tracks and stops the process tree. The account can use
  standard Windows and machine-installed tools and has ordinary network access.
  Uninstalling the MSI removes the account.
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

### Jobs in a guest

A Mac runs Linux jobs in a small guest, and so does any machine that
[moves jobs](operations.md#move-jobs-while-they-run). The isolation mode stays as
the job set it. What the job needs beyond its guest is noticed, and the job
starts over on a real machine ([how](operations.md#run-linux-jobs-on-macs)).
These things aren't noticed, so a result could differ:

- Facts that differ between any two machines. Example: a job prints the memory
  size, the kernel version, a network card's name or a reading below `/sys`.
  Another is the processor: number libraries pick their code by it, so the last
  digits of a calculation can differ, as between any two kinds of machine. A
  simulation that builds on those digits can then end differently.
- A user that a system service made up for itself while it runs (systemd's
  `DynamicUser`). Example: `id earlyoom` says there is no such user.
- One process looked up by its number below `/proc`. Example: `cat /proc/1234/status`
  for another program's number says there is no such file. And a number that both a
  program of the machine and one of the job's own have means the job's. Listing all
  programs, or signalling or asking about one by its number (`kill -0 1234`), is
  noticed.
- What is mounted where, and the machine's settings and free space. Examples:
  `/proc/mounts`, `sysctl vm.overcommit_memory`, `df`. Go, Java and many number
  libraries read the first at every start to find their own limits, so noticing it
  would send nearly every job away. The job's disk claims 1 TB free, whatever the
  machine has, so a program that sizes a file by the free space makes it too big.
- That a single request for more memory than the machine has is refused. A guest
  grants every request, as only memory that is used takes room. Example: a test that
  expects asking for 1 TB to fail sees it succeed, and fails.
- How much room the job's own files take on the disk. Example: `du` in the job's
  folder. For the machine's files it is the machine's answer.
- A file made and removed again outside the job's folders. Example: a job makes
  `/tmp/lock` for a moment to keep another job out. The other job doesn't see it.
- A port that the kernel picks and that is closed again at once. Example: a job
  opens a server on port 0 of all addresses and ends it before it is looked at.
- A `/proc` of its own that is mounted under another name (`mount -t proc x /mnt/p`).
  Mounted as `proc`, as `unshare --mount-proc` and `bwrap --proc` do, it is noticed.
- A change to the machine's own files after the job read them, when that machine
  is gone by the time the job ends. While it is there, Mycelium checks.

A job that listens on `127.0.0.1` for another job on the same machine waits in
vain, since that job is in a guest of its own. Give the two one job, or use files.

## Launch failures

The runtime reports OS resource failures with operation `launch`, class
`host` and a fixed public reason. During start these are refusals. If a Unix
supervisor already owns the attempt, its exit record carries the finding
across a worker restart.

| Code | What the worker observed |
| --- | --- |
| `disk_headroom` | The disk or its quota was full. |
| `memory_headroom` | The OS could not allocate memory. |
| `launch_busy` | A file was busy or the OS reached a file or process limit. |
| `launch_unavailable` | The worker could not initialize the runtime, enforce isolation or start its trusted launcher. |

The runtime uses OS errors for these findings. A command's output and
exit code cannot select a host failure.

## Declaring outbound access

```yaml
needs:
  network: true
```

Declare downloads or external APIs the payload makes at run time. Environment
and input preparation happen outside the payload and keep network access.

## Optional administrator action: per-host AppArmor user namespaces

Install bubblewrap with the system's package manager first (`sudo apt-get
install bubblewrap` on Debian and Ubuntu). Restart the worker service after
any change here, since it checks once when it starts.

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
