package env

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/localfs"
	"mycelium/v7/procenv"
)

const buildVolumeBacking = "staging.ext4"

func buildVolumeDependencyProblem() string {
	for _, name := range []string{"fuse2fs", "fusermount3", "mke2fs", "e2fsck", "resize2fs"} {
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

func (v *buildVolume) create(ctx context.Context) error {
	image, run := v.image, v.run
	// Linux charges a file's writeback to the cgroup that first dirtied it.
	// Created here, the image would carry the build's writes at the worker's
	// own disk weight, ahead of every running job.
	if err := run(procenv.CommandContext(ctx, "touch", image)); err != nil {
		return buildVolumeError("create backing file", err)
	}
	if err := allocateBuildBacking(v.hold, image, v.bytes, func() (bool, error) { return preallocate(image, v.bytes) }); err != nil {
		return err
	}
	// Discard would punch holes in the already reserved backing file.
	owner := fmt.Sprintf("nodiscard,root_owner=%d:%d", os.Geteuid(), os.Getegid())
	if err := run(procenv.CommandContext(ctx, "mke2fs", "-q", "-t", "ext4", "-F", "-m", "0", "-O", "^has_journal", "-E", owner, image)); err != nil {
		return buildVolumeError("format backing file", err)
	}
	return nil
}

func preallocate(image string, bytes uint64) (bool, error) {
	file, err := os.OpenFile(image, os.O_RDWR, 0)
	if err != nil {
		return false, err
	}
	preallocated, err := localfs.Preallocate(file, int64(bytes))
	return preallocated, errors.Join(err, file.Close())
}

func (v *buildVolume) mount(ctx context.Context) error {
	served, serving, err := os.Pipe()
	if err != nil {
		return err
	}
	defer serving.Close()
	// fuse2fs checks the new inode's mode while opening a file it just
	// created. Git creates pack files read-only while writing through the
	// creating descriptor. Let the kernel enforce normal open permissions
	// on this private mount, and keep device nodes and set-ID disabled.
	cmd := procenv.CommandContext(ctx, "fuse2fs", "-o", "fakeroot,default_permissions,nodev,nosuid", v.image, v.work)
	cmd.ExtraFiles = append(cmd.ExtraFiles, serving)
	if err := v.run(cmd); err != nil {
		return errors.Join(buildVolumeError("mount backing file", err), served.Close())
	}
	v.served = served
	return nil
}

// settle waits for the FUSE server to finish. An unmount returns before the
// server has written its last blocks to the backing file.
func (v *buildVolume) settle() error {
	defer v.served.Close()
	if err := v.served.SetReadDeadline(time.Now().Add(time.Minute)); err != nil {
		return err
	}
	if _, err := v.served.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		return buildVolumeError("wait for the detached volume", err)
	}
	return nil
}

func (v *buildVolume) extend(ctx context.Context, bytes uint64) (bool, error) {
	if ok, err := preallocate(v.image, bytes); err != nil || !ok {
		return ok, err
	}
	// resize2fs insists on a check. Exit status 1 means it fixed something.
	var exit *exec.ExitError
	if err := v.run(procenv.CommandContext(ctx, "e2fsck", "-fp", v.image)); err != nil && !(errors.As(err, &exit) && exit.ExitCode() == 1) {
		return false, err
	}
	return true, v.run(procenv.CommandContext(ctx, "resize2fs", v.image))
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
