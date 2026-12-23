package env

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"mycelium/v7/contract"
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

func createBuildVolume(ctx context.Context, stage, work string, bytes uint64, hold contract.DiskReservation, _ func(*exec.Cmd) error) error {
	image := filepath.Join(stage, buildVolumeBacking)
	args := []string{"create", "-sectors", strconv.FormatUint(bytes/512, 10), "-type", "UDIF",
		"-nospotlight", "-fs", "Case-sensitive APFS", "-volname", "Mycelium environment build", image}
	if err := allocateBuildBacking(hold, image, bytes, func() (bool, error) {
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
	}); err != nil {
		return err
	}
	if err := runHdiutil(ctx, "attach", "-nobrowse", "-owners", "on", "-mountpoint", work, image); err != nil {
		return buildVolumeError("mount backing file", err)
	}
	return nil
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
