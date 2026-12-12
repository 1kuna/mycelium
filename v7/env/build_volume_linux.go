package env

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"golang.org/x/sys/unix"
)

const buildVolumeBacking = "staging.ext4"

func buildVolumeDependencyProblem() string {
	for _, name := range []string{"fuse2fs", "fusermount3", "mke2fs"} {
		if _, err := exec.LookPath(name); err != nil {
			return "bounded staging requires " + name + " on PATH"
		}
	}
	dev, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		return "bounded staging requires read and write access to /dev/fuse"
	}
	if err := dev.Close(); err != nil {
		return "bounded staging could not close /dev/fuse"
	}
	return ""
}

func createBuildVolume(ctx context.Context, stage, work string, bytes uint64) error {
	image := filepath.Join(stage, buildVolumeBacking)
	file, err := os.OpenFile(image, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return buildVolumeError("create backing file", err)
	}
	err = reserveBuildVolume(int(file.Fd()), bytes)
	if err := errors.Join(err, file.Close()); err != nil {
		return buildVolumeError("reserve backing file", err)
	}
	// Discard would punch holes in the already reserved backing file.
	owner := fmt.Sprintf("nodiscard,root_owner=%d:%d", os.Geteuid(), os.Getegid())
	if err := exec.CommandContext(ctx, "mke2fs", "-q", "-t", "ext4", "-F", "-m", "0", "-O", "^has_journal", "-E", owner, image).Run(); err != nil {
		return buildVolumeError("format backing file", err)
	}
	// fuse2fs checks the new inode's mode while opening a file it just
	// created. Git creates pack files read-only while writing through the
	// creating descriptor. Let the kernel enforce normal open permissions
	// on this private mount, and keep device nodes and set-ID disabled.
	if err := exec.CommandContext(ctx, "fuse2fs", "-o", "fakeroot,default_permissions,nodev,nosuid", image, work).Run(); err != nil {
		return buildVolumeError("mount backing file", err)
	}
	return nil
}

func reserveBuildVolume(fd int, bytes uint64) error {
	var st unix.Statfs_t
	if err := unix.Fstatfs(fd, &st); err != nil {
		return err
	}
	if st.Type == unix.BTRFS_SUPER_MAGIC {
		// Rewrite the reserved extents in place while the backing file is
		// private. Set this before allocating any extents.
		const noCopyOnWrite = 0x00800000 // FS_NOCOW_FL
		flags, err := unix.IoctlGetInt(fd, unix.FS_IOC_GETFLAGS)
		if err != nil {
			return err
		}
		if err := unix.IoctlSetPointerInt(fd, unix.FS_IOC_SETFLAGS, flags|noCopyOnWrite); err != nil {
			return err
		}
	}
	return unix.Fallocate(fd, 0, 0, int64(bytes))
}

func unmountBuildVolume(ctx context.Context, work string) error {
	if err := exec.CommandContext(ctx, "fusermount3", "-u", work).Run(); err != nil {
		return buildVolumeError("detach backing file", err)
	}
	return nil
}
