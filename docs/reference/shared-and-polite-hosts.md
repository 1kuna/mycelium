# Personal and shared hosts

A machine someone also uses lends Mycelium what it isn't using. A personal
machine (a laptop or desktop) is detected and configured automatically. A shared
interactive host, such as the agents' workstation, opts into a measured profile
that keeps a small slice for Mycelium while its owner works (MY-45, MY-62).
Dedicated nodes use neither.

## Personal machines

Run `myce invite` on a fleet machine and paste the printed line on the new
machine. A battery or laptop chassis makes it a personal machine; a desktop or
server lends whenever it is awake. Once a session detects a battery, that
classification survives a failed power reading. Mycelium reads aggregate OS
signals only. It records no input and changes no device settings.

**When it lends.** After the owner has been idle for longer than their usual
pause, learned from this machine's own input history, on external power and at
a known safe temperature. Plugging in never overrides owner activity, and an
unknown required signal keeps the worker waiting. The CLI and web status show
the reason, and the status API reports it in `capability_profile.availability`.
While a Mac is plugged in and lending, the worker holds a power assertion so it
doesn't idle-sleep (status `awake_assertion`); closing the lid or unplugging
still wins (MY-65).

**When the owner returns.** Work is frozen, then continues, moves or stays
parked as the [spec](../design-proposal.md#moving-work) describes. The move
starts only after another owner input at least one learned pause after the
freeze, so a single touch never moves work. A parked job holds its memory but no
CPU or GPU time. Under critical macOS memory pressure a parked job that can't
save is stopped and requeued from scratch, and status says so. Intel XPU
attempts have no safe point to freeze, so they move straight away instead.

**Unplugging, heat and unknown signals.** Admission stops locally and through
the queue, and an attempt that isn't frozen takes the ordinary move path. These
signals never thaw a parked attempt. Model loads and
calls also stop, engines stay reserved until cleanup confirms release, and pins
never override owner availability. Fresh eligible signals allow new work
without rejoining.

`myce join --max-jobs N` is the one optional per-machine limit (zero, the
default, is unlimited). It counts simultaneous batch jobs and in-flight model
calls on the physical host and limits concurrency, not watts, noise or GPU
share.

### OS signals and limits

Signals refresh independently of queue connectivity, on a cadence learned from
this host's probe cost and signal changes. Each reading expires at its frozen
horizon, and a gap such as sleep needs fresh awake evidence. See
[adaptive host observations](../host-probes.md).

- **macOS:** CoreGraphics' combined-session event age, IOKit's power-source
  snapshot and Foundation's process thermal state. No event tap, keylogging,
  screen capture or sensor permission. Work is withheld at fair, serious or
  critical thermal state and resumes after nominal has held for the measured
  recovery span. A binary built without cgo reports unknown signals and waits.
  The query covers the worker's login session; other logged-in users are
  unverified.
- **Linux:** logind through `loginctl`, covering every listed user session, with
  idle hints read on logind's monotonic clock. No session, an uncovered session,
  denied access or missing hints means waiting. Power comes from read-only
  `power_supply` attributes, heat from recognized CPU/GPU hwmon sensors with
  valid limits. A max alarm holds work, a critical-only sensor uses critical
  minus 10°C, and recovery needs readings 5°C below the guard for the measured
  span. Unknown heat holds work. The sensor list is small, and these margins
  are not hardware-qualified.
- **WSL2:** owner, power and heat must come from the Windows host, never the
  guest. The Windows bridge was retired (MY-49), so a WSL2 worker reports these
  as unknown and waits.

A detected battery always requires CPU thermal coverage. An existing
personal-mode desktop installation may keep its saved GPU-only thermal policy.
Laptop fixtures prove the policy with a fake clock; real OS signals need
[native qualification](../development.md#native-acceptance-checklist).

## Shared interactive hosts

A shared host keeps orchestration and interactive machines usable for light
native CPU work at low priority. Its owner outranks every Mycelium tier,
production included (MY-45). The queue tries ordinary hosts first and uses a
shared host only when no ordinary host can admit the work. Project
restrictions, priorities, exclusions and maintenance still apply.

### What it admits

- Light native CPU commands, including `test` and `ci` (MY-62), within the
  host's CPU and RAM allowance and its interactive reserve. CPU is charged at
  the larger of the declared cores and the job's measured peak, rounded up;
  quiet samples never erase demonstrated overuse.
- A plain command's locked Pixi or uv environment build, when no ordinary host
  can take the job. The build uses the host's whole CPU allowance and
  background priority.
- Not admitted, even when every ordinary host is full: the `batch`, `rollout`
  and `eval` classes and owner tiers with those names, accelerator work,
  extension execution and preparation, and model loads.

Commands and sidecars start at nice 10 or lower priority. On macOS they also
run under background task policy (`taskpolicy -b`), so CPU, I/O, timer and
network priority drop while worker control keeps its own. Common Go, OpenMP,
BLAS and Rayon thread variables are clamped to each command's declared cores.
On Linux, attempts run in a delegated `shared-execution` cgroup with
`cpu.weight=10` and a quota of the CPU allowance; missing delegation withholds
admission. macOS has no hard CPU-time or RAM ceiling here; status says
`background task policy; declared-core cap; CPU time unenforced`.

### Set it up

1. Read the host's [external-memory history](../status.md#non-mycelium-ram-history):
   physical-minus-reclaimable RAM minus the worker tree's RSS, over
   representative agents, apps and other work.
2. Measure the **additional** RAM a representative owner burst needs beyond
   that peak. This is the interactive reserve. There is no universal default;
   until you have the measurement, leave the host drained.
3. Apply it while the host is drained:

```sh
myce host drain HOST --wait
myce host budget HOST --cpu-budget-cores LIGHT_CORES --memory-budget-gb ALLOWANCE_GIB
myce host profile HOST --shared=true --interactive-reserve-gb BURST_GIB
myce host status HOST
myce host resume HOST   # only when you are authorized to release the drain
```

The profile sets last-resort placement, which stays on while the profile is
active. RAM admission takes the smallest of the configured budget, physical RAM
minus the seven-day external peak and the reserve, and live available RAM minus
the reserve and running attempts' remaining growth. The worker rechecks live
RAM before launch. Missing history, observations or worker acknowledgement
withhold new work, and status `shared_host_reason` says which.
`--shared=false` removes the profile without resuming admission or clearing
last-resort placement. Installation and upgrade never enable a profile.

### Pressure response

Only shared-profile workers sample pressure: the macOS memory-pressure level,
or Linux memory and CPU PSI, plus a foreground scheduling-latency probe and the
existing swap-growth health signal. Each host learns its own healthy band.
Missing, failed or stale samples withhold new work without stopping running
work, and queue contact never renews them.

On measured pressure the queue withholds new work on the host and moves every
running attempt through the [one move path](../design-proposal.md#moving-work)
with reason `shared_host_pressure`. The jobs run again after the measured quiet
recovery span.
An active environment build also stops and waits for recovery. A resource
failure that races the yield stays a resource failure.

The cost is one sampling interval plus the save, and pressure can stop useful
progress. A larger reserve or smaller CPU allowance means less interference and
less work admitted. Status shows the sample, latch reason and actual CPU
enforcement mode. Expected owner-pressure yield doesn't mark the host
unhealthy; missing or stale sensors do. See [status fields](../status.md#shared-interactive-profile).

### Qualification and laptop checks

`python3 scripts/measure-shared-host.py --myce ./myce` compares a foreground
wake probe with and without two CPU-bound background commands, about three
seconds per phase, and reaps its own commands. It is a light canary: it doesn't
qualify saturation, memory pressure or Linux containment. Native acceptance
with representative owner work is tracked in
[#389](https://github.com/1kuna/mycelium/issues/389).

`TestSharedHostDevPressureCheckpointRequeueAndCancel` runs the real `myce dev`
stack with injected pressure: checkpoint, planned requeue, resume on attempt 2,
then cancellation and release. `TestSharedHostDevCommandPriority` checks real
nice values, thread hints, token filtering and unchanged worker-control
priority. `myce dev --gpu cpu --workers 1` accepts the same host commands, with
no GPU or fleet changes.
