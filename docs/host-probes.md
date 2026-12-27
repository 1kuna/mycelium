# Host observations

Workers measure their own machine; placement uses what was measured, never a
fleet-wide constant (MY-34). This page lists what is observed and where it
comes from, for operators reading status.

## Inventory and freshness

Each worker reports its devices, memory and CPU with an observation age,
separately from check-in contact. Pending, failed or stale device discovery
withholds device work while CPU work continues. After a launch refuses because
inventory changed, fresh discovery is needed before that device takes work
again.

## Memory sources

- **Host RAM:** Linux reports `MemAvailable` and measures each attempt through
  its cgroup. macOS reports free pages plus the file cache and measures each
  attempt using process-tree RSS. The native Windows probe uses the smaller
  of available physical memory and remaining commit capacity.
- **NVIDIA:** live dedicated memory from `nvidia-smi`.
- **Intel XPU:** live per-card VRAM regions queried through the Xe render node.
- **Apple and other unified memory:** device memory counts in the host RAM
  pool.

## Owner availability

Personal machines lend when idle, on power and cool. Idle must exceed the
pauses learned from the owner's own sessions; returning input withdraws the
machine at once. Thermal recovery needs normal readings spanning the host's
measured cooling time. A sampling gap or clock change needs fresh evidence
before lending again. No fixed idle or cooling duration is configured.

Shared interactive hosts sample memory pressure and normal-priority timer wake
lateness. macOS yields at 20 ms of wake lateness, beyond a 60 Hz interaction
frame, and recovers at 5 ms or less with normal memory pressure. Linux compares
CPU and memory PSI and wake lateness to the session's learned healthy baseline.
Fresh recovery clears an owner-latency hold. Missing readings withhold new work
without stopping running work ([shared hosts](operations.md#shared-interactive-hosts)).

## Optional xe CCS preemption timeout

The optional [xe preemption template](../deploy/xe-preempt-timeout/README.md)
persists a configured CCS `preempt_timeout_us` across boot and device adds. It
is disabled by default, installed by hand and reversible. Raising 640000 to
1280000 microseconds is a diagnostic trial for GuC preemption timeouts on
Intel Arc with xe, not a validated fix.

## Quarantine health proof

Clearing an XPU quarantine reads `xpu-smi health` (`core_temperature`,
`power_health`, `memory_health`); each must report `OK`. A component that is
undeterminable on both the card and a healthy same-model sibling in the same
batch is excluded and shown as `unsupported_on_device`.
