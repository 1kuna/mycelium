package env

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	"mycelium/v7/procenv"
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

func createBuildVolume(ctx context.Context, stage, work string, bytes uint64, hold contract.DiskReservation, run func(*exec.Cmd) error) error {
	image := filepath.Join(stage, buildVolumeBacking)
	// Linux charges a file's writeback to the cgroup that first dirtied it.
	// Created here, the image would carry the build's writes at the worker's
	// own disk weight, ahead of every running job.
	if err := run(procenv.CommandContext(ctx, "touch", image)); err != nil {
		return buildVolumeError("create backing file", err)
	}
	if err := allocateBuildBacking(hold, image, bytes, func() (bool, error) {
		file, err := os.OpenFile(image, os.O_RDWR, 0)
		if err != nil {
			return false, err
		}
		preallocated, err := localfs.Preallocate(file, int64(bytes))
		return preallocated, errors.Join(err, file.Close())
	}); err != nil {
		return err
	}
	// Discard would punch holes in the already reserved backing file.
	owner := fmt.Sprintf("nodiscard,root_owner=%d:%d", os.Geteuid(), os.Getegid())
	if err := run(procenv.CommandContext(ctx, "mke2fs", "-q", "-t", "ext4", "-F", "-m", "0", "-O", "^has_journal", "-E", owner, image)); err != nil {
		return buildVolumeError("format backing file", err)
	}
	// fuse2fs checks the new inode's mode while opening a file it just
	// created. Git creates pack files read-only while writing through the
	// creating descriptor. Let the kernel enforce normal open permissions
	// on this private mount, and keep device nodes and set-ID disabled.
	if err := run(procenv.CommandContext(ctx, "fuse2fs", "-o", "fakeroot,default_permissions,nodev,nosuid", image, work)); err != nil {
		return buildVolumeError("mount backing file", err)
	}
	return nil
}

func unmountBuildVolume(ctx context.Context, work string) error {
	if err := procenv.CommandContext(ctx, "fusermount3", "-u", work).Run(); err != nil {
		return buildVolumeError("detach backing file", err)
	}
	return nil
}

// abortBuildVolume fails every call on stage's volume at once. A call waiting
// on a stalled fuse2fs ignores even SIGKILL, and so holds the process that made
// it: an installer, or this worker as it is replaced. It never looks at the
// mount itself, which could block the same way.
func abortBuildVolume(stage string) error {
	stage, err := filepath.EvalSymlinks(stage)
	if err != nil {
		return err
	}
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	point := strings.NewReplacer(`\`, `\134`, " ", `\040`, "\t", `\011`, "\n", `\012`).Replace(filepath.Join(stage, "work"))
	for line := range strings.Lines(string(mounts)) {
		mount, kind, _ := strings.Cut(line, " - ")
		f := strings.Fields(mount)
		if len(f) < 5 || f[4] != point || !strings.HasPrefix(kind, "fuse") {
			continue
		}
		device, ok := strings.CutPrefix(f[2], "0:")
		if !ok {
			continue
		}
		if err := os.WriteFile(filepath.Join("/sys/fs/fuse/connections", device, "abort"), []byte("1"), 0); err != nil {
			return buildVolumeError("abort stalled volume", err)
		}
	}
	return nil
}
