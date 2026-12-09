# Arc Pro B70 fault isolation on Linux xe

Research snapshot from 2026-12-09. A normal allocation failure can be handled
inside one job. Xe also has queue-local recovery, but a GT reset can interrupt
multiple jobs on that GT, and a declared device wedge blocks all submissions
to the card. No published fix was identified for the observed B70 sequence
of an engine reset during teardown and a separate TLB invalidation timeout.
The original pre-reboot quarantine lacks a verified reset scope. This was a
read-only check with active work, so there is no local fault-injection result.
[DRM reset semantics](https://docs.kernel.org/gpu/drm-uapi.html#device-reset)
· [B70 fault reports](https://github.com/intel/compute-runtime/issues/948)

## What the driver isolates

- **Kernel behavior.** Xe services GPU page faults against the job's VM. A
  closed VM can produce `-ENOENT`, and a missing VMA can produce `-EINVAL`.
  The resulting `Fault response` line identifies a failed fault service
  operation, without establishing why the mapping was unavailable. The
  `Engine reset` line comes from a GuC **context-reset notification**. The
  handler looks up the GuC ID and triggers cleanup on that execution queue.
  This permits other queues to continue. An engine reset alone leaves their
  health unverified.
  [Page fault processing](https://github.com/torvalds/linux/blob/v7.0/drivers/gpu/drm/xe/xe_pagefault.c)
  · [GuC event dispatch](https://github.com/torvalds/linux/blob/v7.0/drivers/gpu/drm/xe/xe_guc_ct.c)
  · [Queue reset handler](https://github.com/torvalds/linux/blob/v7.0/drivers/gpu/drm/xe/xe_guc_submit.c)
- **Kernel behavior.** Xe can escalate to a GT reset if GuC scheduling or
  recovery fails. `reset started`, `reset done` and `reset failed` are GT
  reset messages. A failed GT reset can declare the whole device wedged.
  Xe blocks IOCTLs with `ECANCELED` on a declared wedge and publishes a DRM
  `WEDGED` event with recovery methods. Rebind or bus reset are defaults in
  the driver. A PCI function reset affects all clients of that function.
  The Level Zero spec requires discarding invalid contexts and creating new
  ones after device recovery.
  [GT reset](https://github.com/torvalds/linux/blob/v7.0/drivers/gpu/drm/xe/xe_gt.c)
  · [Xe wedge behavior](https://docs.kernel.org/gpu/xe/xe_device.html)
  · [Level Zero programming guide](https://oneapi-src.github.io/level-zero-spec/level-zero/latest/core/PROG.html)
- **Tunables.** `xe.wedged_mode=1` is the normal critical-error policy.
  Mode 2 wedges on any hang and suppresses recovery resets for debugging.
  Mode 0 suppresses wedge declaration and does not repair the device.
  `force_execlist` selects an alternative submission path and bypasses
  GuC-based GT reset support. Engine-class `preempt_timeout_us` and
  `job_timeout_ms` govern queue scheduling and timeouts. TLB fences have
  their own timeout path. Leave these settings at their current values for
  this incident.
  [Module parameters](https://github.com/torvalds/linux/blob/v7.0/drivers/gpu/drm/xe/xe_module.c)
  · [Engine sysfs](https://github.com/torvalds/linux/blob/v7.0/drivers/gpu/drm/xe/xe_hw_engine_class_sysfs.c)
  · [TLB fence timeout](https://github.com/torvalds/linux/blob/v7.0/drivers/gpu/drm/xe/xe_tlb_inval.c)

## TLB timeouts and firmware

- **Kernel behavior.** In Linux v7.0, `TLB invalidation fence timeout` means
  the sequence acknowledgement missed its deadline. The timeout handler
  signals the fence with `-ETIME`. That log alone establishes neither a
  GT reset nor a permanently lost acknowledgement. Earlier Xe fixes already
  hold a runtime power reference while invalidations are in flight. In
  v7.4-rc1, late-ack logging and GT devcoredumps add evidence for this exact
  message. Their motivating Arrow Lake report found acknowledgements
  arriving at about 2.3 seconds. The new diagnostics do not change the
  deadline. By v7.4-rc6, there are also separate fixes for a TLB invalidation
  sent during the GT reset's disabled channel window and for outstanding
  fences at GuC submission shutdown observed while removing VFs. These are
  specific paths, with no matching trace from the B70 incident.
  [v7.0 timeout handler](https://github.com/torvalds/linux/blob/v7.0/drivers/gpu/drm/xe/xe_tlb_inval.c)
  · [Runtime PM fix](https://github.com/torvalds/linux/commit/0a382f9bc5dc4744a33970a5ed4df8f9c702ee9e)
  · [Late acknowledgements](https://github.com/torvalds/linux/commit/fc668a6e9c)
  · [GT devcoredump](https://github.com/torvalds/linux/commit/63360b328b)
  · [Intel Xe mailing list](https://lists.freedesktop.org/archives/intel-xe/2026-September/141821.html)
  · [Reset window](https://github.com/torvalds/linux/commit/b865310c41)
  · [Submission shutdown](https://github.com/torvalds/linux/commit/6ba5651b46)
- **External reports.** A dual-B70 report has the same `ccs` and `bcs`
  reset and fault-response strings and sometimes cannot recover in userspace.
  A separate B70 matrix still failed with GuC 70.58.0 and 70.72.1 across two
  card pairs and two runtime stacks. A single B580 reporter stopped seeing
  its reproducible faults after moving from 70.58.0 to 70.65.0. A B60
  reporter still reproduced a different variant on 70.65.0. Another B70
  reporter traced a **different** GT reset path to a GuC fast-request failure
  and measured 0/10 wedges after a local kernel patch, versus 3/3 before.
  That trace included a command-transport error absent from the verified
  local incident window. These are field observations with distinct triggers.
  [B70 tracker](https://github.com/intel/compute-runtime/issues/948)
  · [Firmware matrix](https://github.com/intel/compute-runtime/issues/948#issuecomment-5654037485)
  · [Command-transport workaround](https://github.com/intel/compute-runtime/issues/948#issuecomment-6250916249)
- **Recovery reports.** One B70 operator recovered a card with driver rebind
  and per-function reset after an unclean stop. Another tracker report
  describes possible host page-cache corruption persisting after
  FLR, bus reset and unbind. A B60 report shows that a counter-based SYCL
  event can stay pending after an engine reset, even on GuC 70.83.0. A reset,
  successful VRAM query or alive process alone is insufficient evidence of
  recovery.
  [Rebind report](https://github.com/intel/compute-runtime/issues/948#issuecomment-6896567185)
  · [Data integrity report](https://github.com/intel/compute-runtime/issues/966)
  · [Counter-based event report](https://github.com/intel/compute-runtime/issues/1057)
- **Available stack.** Intel recommends distribution-supplied Linux
  components and identifies Ubuntu 26.04 or later as providing Battlemage
  support out of the box. Ubuntu 24.04 uses its HWE kernel for Battlemage.
  Upstream linux-firmware lists BMG GuC **70.83.0** as recommended and HuC
  **8.2.10**. The published compute-runtime releases 26.40 and 26.44 supply
  updated userspace components, without an identified fix for this incident.
  A distribution-supported firmware/kernel trial is reasonable once a
  baseline is reproducible.
  [Intel Linux guidance](https://dgpu-docs.intel.com/legacy/installation-guides.html#determining-ubuntu-version-compatibility)
  · [Ubuntu 24.04 HWE guidance](https://dgpu-docs.intel.com/legacy/installation-guides/installing-packages-from-the-intel-ppa.html)
  · [B70 specifications](https://www.intel.com/content/www/us/en/products/sku/245797/intel-arc-pro-b70-graphics/specifications.html)
  · [GuC update](https://gitlab.com/api/v4/projects/kernel-firmware%2Flinux-firmware/repository/commits/f51d6d83dbadf2890b7639be6bd6e35803fd02f5)
  · [Firmware inventory](https://gitlab.com/kernel-firmware/linux-firmware/-/blob/main/WHENCE)
  · [26.40 release](https://github.com/intel/compute-runtime/releases/tag/26.40.40196.8)
  · [26.44 release](https://github.com/intel/compute-runtime/releases/tag/26.44.40734.8)

## VRAM exhaustion and first runs

- **Documented behavior.** Level Zero distinguishes device-memory
  exhaustion, host-memory exhaustion and device loss. Xe TTM can evict and
  rebind user buffers. Placement flags govern whether a buffer can be backed
  in system memory for use, and eviction can temporarily leave a buffer
  inaccessible until revalidation. A successful allocation and a free-VRAM
  sample are therefore insufficient to prove the job's working set fits.
  [Level Zero memory model](https://oneapi-src.github.io/level-zero-spec/level-zero/latest/core/PROG.html#memory-and-images)
  · [Xe memory management](https://docs.kernel.org/gpu/xe/xe_mm.html)
- **Confirmed runtime bug.** Intel reproduced large B70 device allocations
  failing with `ENOMEM` at a host RAM plus swap threshold while VRAM was
  still available. With deferred backing disabled, the tested allocations
  succeeded. Intel's process-local diagnostic is
  `NEOReadDebugKeys=1 EnableDeferBacking=0`. Commit `f221b3b9fef6` on
  compute-runtime master falls back to immediate backing under projected
  host-memory pressure. Intel says the fix is absent from 26.44.40734.8.
  This addresses an allocation failure mode. Its effect on engine resets
  and the TLB timeout is unverified. Another B70 report shows deferred
  handles can overcommit VRAM on the installed runtime series.
  [Intel diagnosis and workaround](https://github.com/intel/compute-runtime/issues/998#issuecomment-7479935889)
  · [Runtime fix](https://github.com/intel/compute-runtime/commit/f221b3b9fef672c8e489b8561a294267d7e31622)
  · [Overcommit report](https://github.com/intel/compute-runtime/issues/1047)

## Read-only host check and queue handling

- **Observed on the queue host.** Ubuntu 24.04.3 with kernel
  `7.0.0-44-generic`, two `8086:e223` devices using xe, loaded GuC
  `70.54.0` on both GTs and HuC `8.2.10` on the media GTs.
  The installed Level Zero loader is `1.32.0` and the Intel device
  runtime is `26.35.39758.17`. Readbacks showed `force_execlist=N`,
  `probe_display=Y`, `wedged_mode=1`, `guc_log_level=1` and the default
  640000 µs preemption and 5000 ms job timeouts on both compute and copy
  engine classes. Sources were boot journal, PCI enumeration, package
  metadata and driver sysfs.
- **Observed PCIe anomaly.** Both endpoints reported 2.5 GT/s ×1 in the
  capability and negotiated fields in PCI config space and sysfs. Both
  immediate upstream ports reported the same values, with zero correctable
  AER errors at the time of inspection. Intel specifies PCIe 5.0 ×16 for
  this model, and the incident record describes earlier correctable receive
  errors. The cause of the link report and its role in the GPU faults
  remain open.
  [B70 specifications](https://www.intel.com/content/www/us/en/products/sku/245797/intel-arc-pro-b70-graphics/specifications.html)
  · [Correctable receive errors](https://github.com/1kuna/mycelium/issues/2379)
- **Observed in the current boot.** The kernel journal records a copy-engine
  reset on one card during job teardown, then a TLB timeout on the other
  card about 21 seconds after a forced stop and during a new initialization.
  A later pair of compute/copy engine resets on the first card carried the
  same `0x289` state, whose bits are registered, pending disable, killed and
  banned. The checked incident window contained no corresponding GT reset
  start, completion or failure, nor a driver-declared wedge. The quarantine
  before the reboot has an unknown reset scope. The timing shows association.
  Local allocation pressure, teardown, the new initialization and link
  behavior have not been isolated.
  [Attempt and journal correlation](https://github.com/1kuna/mycelium/issues/2936)
  · [Queue state definitions](https://github.com/torvalds/linux/blob/v7.0/drivers/gpu/drm/xe/xe_guc_submit.c)
- **Queue recommendation.** Retry recognizable allocation exhaustion as a
  job-local outcome after the XPU process tree exits cooperatively. Keep
  device loss, TLB timeouts and queue resets as separate evidence. Never
  escalate an XPU stop to SIGKILL. v7 already stops placement when the card
  memory query becomes unreadable, which also catches a driver-declared
  wedge that rejects IOCTLs. For ambiguous resets, prefer a PCI-scoped,
  bounded journal observer for correlation and qualify any new health check
  against an actual tiny submitted computation. Reserve quarantine for a
  confirmed wedge or failed functional check. Keep recovery operator-owned
  until per-device recovery and both cards' continued operation have been
  shown.
  [Current probe](../../v7/probe/host_linux.go)
  · [Device maintenance](../operations.md#hosts-and-devices)
  · [Recovery tracking](https://github.com/1kuna/mycelium/issues/2379)
- **Test pending.** With both cards idle and isolated from ordinary offers,
  compare a bounded, fully touched allocation past device capacity on stock
  userspace and with deferred backing disabled in that process. Record
  allocation versus first-use results, device and host memory, and kernel
  events. Check a small computation in a separate process on the same card
  and another on the sibling during the trial and afterward. Package,
  firmware or kernel trials require separate approval. Capture the first
  sanitized kernel event and any GT devcoredump before any recovery action.
