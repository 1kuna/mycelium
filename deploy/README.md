# Host helpers

Queue and worker services come from the
[generated installation](../docs/operations.md#install-and-upgrade); there are
no hand-written service templates. This folder holds optional host helpers
that an administrator installs separately.

- [macOS SMB remount helper](macos-nas-remount.md) restores a lost NAS share.
- [Optional xe preemption timeout](xe-preempt-timeout/README.md) has its own
  authorization, verification and rollback procedure.
- [Checkpoint mount start limit](checkpoint-mount-start-limit.conf) is the
  drop-in the [NAS mount steps](../docs/operations.md#nas-mounts) add.
- [Queue host I/O readback](check-queue-host-io.sh) verifies writer membership and the kernel's
  [aggregate worker budget](../docs/operations.md#share-a-queue-hosts-disk-with-a-worker).
