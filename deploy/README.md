# Host helpers

Queue and worker services come from the
[generated installation](../docs/operations.md#install-and-upgrade); there are
no hand-written service templates. This folder holds optional host helpers
that an administrator installs separately.

- [Read-only GPU telemetry broker](gpu-telemetry/README.md) runs as a separate
  root system service with an unprivileged client.
- [macOS SMB remount helper](macos-nas-remount.md) restores a lost NAS share.
- [Optional xe preemption timeout](xe-preempt-timeout/README.md) has its own
  authorization, verification and rollback procedure.
- [Ephemeral core routing](../docs/native-isolation.md#linux-core-routing-for-ephemeral-attempts)
  covers the crash router and its custody requirements.
- [Checkpoint mount start limit](checkpoint-mount-start-limit.conf) is the
  drop-in the [NAS mount steps](../docs/operations.md#nas-mounts) add.
