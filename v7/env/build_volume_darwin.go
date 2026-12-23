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

	"mycelium/v7/localfs"
	"mycelium/v7/procenv"
)

const hdiutil = "/usr/bin/hdiutil"
const buildVolumeBacking = "staging.dmg"

// runHdiutil keeps the tool's own message, because unrelated failures all exit 1.
func runHdiutil(ctx context.Context, args ...string) error {
	out, err := procenv.CommandContext(ctx, hdiutil, args...).CombinedOutput()
	if text := strings.TrimSpace(string(out)); err != nil && text != "" {
		return fmt.Errorf("%w: %s", err, text)
	}
	return err
}

func buildVolumeDependencyProblem() string { return "" }

func (v *buildVolume) create(ctx context.Context) error {
	image, bytes := v.image, v.bytes
	args := []string{"create", "-sectors", strconv.FormatUint(bytes/512, 10), "-type", "UDIF",
		"-nospotlight", "-fs", "Case-sensitive APFS", "-volname", "Mycelium environment build", image}
	return allocateBuildBacking(v.hold, image, bytes, func() (bool, error) {
		if err := runHdiutil(ctx, args...); err != nil {
			return false, err
		}
		info, err := os.Stat(image)
		if err != nil {
			return false, err
		}
		if uint64(info.Size()) != bytes || uint64(info.Sys().(*syscall.Stat_t).Blocks)*512 < bytes {
			return false, syscall.ENOSPC
		}
		return true, nil
	})
}

func (v *buildVolume) mount(ctx context.Context) error {
	if err := runHdiutil(ctx, "attach", "-nobrowse", "-owners", "on", "-mountpoint", v.work, v.image); err != nil {
		return buildVolumeError("mount backing file", err)
	}
	return nil
}

func (v *buildVolume) settle() error { return nil } // a detached image is complete

func (v *buildVolume) extend(ctx context.Context, bytes uint64) (bool, error) {
	// The partition map takes a little more than the size asked for.
	const partitions = 1 << 20
	if err := runHdiutil(ctx, "resize", "-sectors", strconv.FormatUint((bytes-partitions)/512, 10), v.image); err != nil {
		return false, err
	}
	file, err := os.OpenFile(v.image, os.O_RDWR, 0)
	if err != nil {
		return false, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return false, err
	}
	if uint64(info.Size()) > bytes {
		return false, errors.New("grown build volume exceeds its disk budget")
	}
	// The resize leaves the new part unallocated.
	return localfs.Preallocate(file, info.Size())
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
