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

## GPL files

These files change CRIU and Linux, which are under the GPL. They are under
[GPL-2.0-only](GPL-2.0.txt) too, unlike the rest of this repository. Nothing in
`myce` is linked with them or built from them: both programs run as they are,
in the small guest a Linux job gets.

- `guest-freezer-track.c` and the changes in `guest-freezer.sh`: an addition to
  CRIU 4.3.1, which copies and wakes a job inside its guest.
- `guest-kernel.patch` and `guest-kernel.defconfig`: the patch and build
  configuration for Linux 6.12.123, the guest's kernel.

A built `criu.cpio` or `kernel-arm64` may only be passed on with its source, or
with where to get it. For these two that is:

- `criu.cpio`: CRIU at tag `v4.3.1` of https://github.com/checkpoint-restore/criu,
  with the two files above. `guest-freezer.sh` fetches it, applies them and builds
  it; its first lines say how to run it. The archive also holds the Debian 13
  libraries CRIU uses, whose source is at https://sources.debian.org.
- `kernel-arm64`: https://cdn.kernel.org/pub/linux/kernel/v6.x/linux-6.12.123.tar.xz.
  On ARM Linux with Debian GCC 14.2.0-19 and GNU binutils 2.44, run in
  the unpacked kernel source:

  ```sh
  patch -p1 < DEPLOY/guest-kernel.patch
  cp DEPLOY/guest-kernel.defconfig arch/arm64/configs/mycelium_defconfig
  make ARCH=arm64 mycelium_defconfig
  make ARCH=arm64 Image   # arch/arm64/boot/Image
  ```
