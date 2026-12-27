# Reducing throwaway worker writes

This note records the public findings for issue 4341. It contains no worker
identifiers or deployment details.

## Attribution

| Source | Evidence | Share in the Dec 25–26 sample | Action |
| --- | --- | ---: | --- |
| Windows guest acceptance overlays | The launcher creates a qcow2 overlay from a sealed read-only baseline, then the guest writes its OS state and test changes into that overlay. The overlay is removed after the attempt. | 1,077 GiB | Opt into `disk.memory_backed_scratch` when the guest has enough declared host memory. |
| Linux CI setup and test files | The payload downloads a pinned Node archive, runs a frozen Python environment sync, installs Chromium for browser tests, and writes test caches and reports into the attempt. | 711 GiB | Reuse a prepared Mycelium environment and a project-owned dependency cache. Keep reports and test outputs durable only when requested. |
| Other job scratch | Per-attempt disk counters show many smaller writes. | 649 GiB from attempts below 8 GiB each | Attribute by command and use the same explicit scratch policy where the bytes are disposable. |
| Preparation, intake, staging and cold movement | The machine total exceeds attempt counters. The missing bytes occur around environment preparation, file intake and retention movement. | About 1 TB/day in the measurement | Add source counters around preparation, intake, staging and cold movement before changing their storage policy. |

The sample contains 2.6 TiB of attributed attempt writes over two days. The
top 100 attempts account for 78 percent. The dirty-page cap changes when data
reaches the drive, but it does not create these writes. It should remain a
latency safeguard while this work is measured.

## Mycelium change

`disk.memory_backed_scratch: true` is an explicit opt-in. Mycelium adds the
declared scratch size to the route's minimum host-memory demand and exposes a
private tmpfs scratch view for a Linux sandboxed launch. The ordinary disk
reservation remains in force. Inputs, results, checkpoints and environment
views are not placed in the tmpfs. A non-empty scratch tree falls back to the
ordinary path, which preserves existing jobs and saved data.

The Windows guest can use this mode after setting the same disk declaration it
already uses for its disposable overlay. The Linux CI payload should not use
this mode for its complete checkout. Its dependency installation and browser
download need a reusable prepared environment instead.

## Ranked expected savings

These are bounds from the measured sample, pending a same-work drive-counter
trial.

1. Reuse the prepared CI environment and browser cache. Expected saving is
   about 0.35–0.70 TB/day for this workload.
2. Put disposable Windows guest overlays in memory-backed scratch. Expected
   saving is about 0.50–1.05 TB/day when the guest concurrency and memory
   reservation fit.
3. Keep small disposable test scratch in memory-backed scratch. Expected
   saving is about 0.10–0.30 TB/day.
4. Attribute preparation and intake copies, then remove any duplicate receive
   and staging copy. Expected saving is unknown until the source counters are
   available, with an upper bound near 1 TB/day.

The first two savings overlap when the same day contains both workloads, so
they must be measured sequentially against the same command set.

## Exact changes for the other projects

For the Windows guest test, add `memory_backed_scratch: true` to the existing
disk declaration and keep the baseline read-only. Continue creating the qcow2
overlay from that baseline and keep all result and checkpoint files outside
the disposable overlay. Do not put the retained baseline, UEFI variables or
TPM state in scratch.

For the Linux CI payload, publish a prepared environment keyed by the frozen
lock files and target platform. Reuse the prepared Node and Python layers and
the pinned Chromium browser cache between attempts. Run the suite with the
cache read-only, copy only the test-specific writable directories into the
attempt, and retain only the requested reports and testmon state. Do not
download or unpack the same Node archive, Python wheels or browser into every
attempt.

## Proof still required

Run the same Windows and Linux CI commands once with the current path and once
with the change. Record the attempt `disk.write_bytes`, the worker device
write counter, peak host memory and result/checkpoint hashes. The change is
ready to release only when the hashes match and the device counter falls by
the predicted amount without an OOM, checkpoint loss or writeback stall.
