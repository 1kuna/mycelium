package env

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"

	"mycelium/v7/localfs"
	"mycelium/v7/procenv"
)

const buildVolumeBacking = "staging.ext4"

// Truncating an ext4 file releases its tail, so one file is enough. Stay
// below the filesystem's 16 TiB file size.
const ballastChunk = 8 << 40
const ballastSplits = true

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

func (v *buildVolume) create(ctx context.Context, capacity uint64) error {
	// Linux charges a file's writeback to the cgroup that first dirtied it.
	// Created here, the image would carry the build's writes at the worker's
	// own disk weight, ahead of every running job.
	if err := v.run(procenv.CommandContext(ctx, "touch", v.image)); err != nil {
		return buildVolumeError("create backing file", err)
	}
	if err := os.Truncate(v.image, int64(capacity)); err != nil {
		return buildVolumeError("create backing file", err)
	}
	// fuse2fs rewrites every block group's bitmaps when a file closes. Large
	// blocks make few groups, and a volume that never outlives its build needs
	// no metadata checksums, only the marks (uninit_bg) for groups that are
	// still empty. fuse2fs reads the volume itself, so the kernel's
	// own block size limit doesn't apply.
	owner := fmt.Sprintf("nodiscard,root_owner=%d:%d", os.Geteuid(), os.Getegid())
	if err := v.run(procenv.CommandContext(ctx, "mke2fs", "-q", "-t", "ext4", "-F", "-b", "16384", "-m", "0", "-O", "^has_journal,^metadata_csum,uninit_bg", "-E", owner, v.image)); err != nil {
		return buildVolumeError("format backing file", err)
	}
	// fuse2fs checks the new inode's mode while opening a file it just
	// created. Git creates pack files read-only while writing through the
	// creating descriptor. Let the kernel enforce normal open permissions
	// on this private mount, and keep device nodes and set-ID disabled.
	if err := v.run(procenv.CommandContext(ctx, "fuse2fs", "-o", "fakeroot,default_permissions,nodev,nosuid", v.image, v.work)); err != nil {
		return buildVolumeError("mount backing file", err)
	}
	return nil
}

func allocatedBytes(path string) (uint64, error) {
	var st syscall.Stat_t
	if err := syscall.Stat(path, &st); err != nil {
		return 0, err
	}
	return uint64(st.Blocks) * 512, nil
}

func allocateBallast(path string, bytes uint64) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	allocated, err := localfs.Preallocate(file, int64(bytes))
	if err == nil && !allocated {
		err = syscall.ENOTSUP
	}
	return nil, errors.Join(err, file.Close())
}

func unmountBuildVolume(ctx context.Context, work string) error {
	out, err := procenv.CommandContext(ctx, "fusermount3", "-u", work).CombinedOutput()
	if err == nil {
		return nil
	}
	if strings.Contains(strings.ToLower(string(out)), syscall.EBUSY.Error()) {
		err = syscall.EBUSY
	} else {
		err = fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	return buildVolumeError("detach backing file", err)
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

func DetachStoppedMacBuildVolumes(context.Context, string) error { return nil }
