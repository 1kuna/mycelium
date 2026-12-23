package env

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"mycelium/v7/procenv"
)

const hdiutil = "/usr/bin/hdiutil"
const buildVolumeBacking = "staging.sparseimage"

// APFS writes zeros through a file's length, so ballast is space preallocated
// past the end of empty files. APFS takes it back when the kernel recycles a
// closed file, so the files stay open. Only removing a whole file releases it.
const ballastChunk = 64 << 20
const ballastSplits = false

// runHdiutil keeps the tool's own message, because unrelated failures all exit 1.
func runHdiutil(ctx context.Context, args ...string) error {
	out, err := procenv.CommandContext(ctx, hdiutil, args...).CombinedOutput()
	if text := strings.TrimSpace(string(out)); err != nil && text != "" {
		return fmt.Errorf("%w: %s", err, text)
	}
	return err
}

func buildVolumeDependencyProblem() string { return "" }

// A volume on a sparse image reports no more room than the disk under it has
// free. Ballast could not bound a larger one once that disk gained room.
func volumeCapacity(room, _ uint64) uint64 { return room }

func (v *buildVolume) create(ctx context.Context, capacity uint64) error {
	if err := runHdiutil(ctx, "create", "-sectors", strconv.FormatUint(capacity/512, 10), "-type", "SPARSE",
		"-nospotlight", "-fs", "Case-sensitive APFS", "-volname", "Mycelium environment build", v.image); err != nil {
		return buildVolumeError("create backing file", err)
	}
	if err := runHdiutil(ctx, "attach", "-nobrowse", "-owners", "on", "-mountpoint", v.work, v.image); err != nil {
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
	store := unix.Fstore_t{Flags: unix.F_ALLOCATEALL, Posmode: unix.F_PEOFPOSMODE, Length: int64(bytes)}
	if err := unix.FcntlFstore(file.Fd(), unix.F_PREALLOCATE, &store); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}

func unmountBuildVolume(ctx context.Context, work string) error {
	if err := runHdiutil(ctx, "detach", work); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == int(syscall.EBUSY) {
			err = syscall.EBUSY
		}
		return buildVolumeError("detach backing file", err)
	}
	return nil
}

// The kernel serves a disk image itself, with no helper to stall.
func abortBuildVolume(string) error { return nil }
