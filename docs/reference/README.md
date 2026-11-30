# Operations reference

Use the [runbook](../operations.md) to install, enroll, upgrade or recover. Use these pages for operator commands and troubleshooting.

| Page | Covers |
| --- | --- |
| [Queue maintenance](queue-maintenance.md) | Host maintenance contract, exclusions, device maintenance, last-resort placement, drain semantics, control timing, queue diagnostics and profiling, validation reservations |
| [Fleet upgrades](fleet-upgrades.md) | Upgrade failure codes and repair procedures |
| [Onboarding and joining](onboarding.md) | Automatic joining, invitation files, NAS selection, build tools, discovery and networking, capability profiles, invite-line upgrades |
| [NAS mounts](nas-mounts.md) | Linux CIFS boot integration, worker mount fault detection and recovery |
| [Host RAM and CPU capacity](host-capacity.md) | Host RAM admission and ceilings, privileged GPU telemetry, CPU allowances |
| [Accelerator quarantine](accelerator-quarantine.md) | Driver fault detection, quarantine and clearing |
| [Queue file store](file-store.md) | Job file retention, production reserve, per-project quotas, early release |
| [Worker caches](worker-caches.md) | Worker scratch retention, file and environment caches, environment catalog |
| [Models](models.md) | Model storage, servers, joint measurement, engine interval history |
| [Personal and shared hosts](shared-and-polite-hosts.md) | Personal machines, OS owner signals, shared interactive host profile |
| [Queue disk I/O](queue-io.md) | Disk contention evidence, SQLite limits, systemd I/O weights |
| [Completion observer](completion-observer.md) | Observer supervision, upgrade, legacy recovery, delivery acceptance |


The [release floor](version-floor.md) records the supported adjacent pair and the exact retained contracts.

[Submission identity and cancellation](submission-and-cancellation.md) describes the wire contract.
