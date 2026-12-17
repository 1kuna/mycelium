package env

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"

	"mycelium/v7/contract"
	"mycelium/v7/procenv"
)

const hdiutil = "/usr/bin/hdiutil"
const buildVolumeBacking = "staging.dmg"

func buildVolumeDependencyProblem() string { return "" }

func createBuildVolume(ctx context.Context, stage, work string, bytes uint64, hold contract.DiskReservation, _ func(*exec.Cmd) error) error {
	image := filepath.Join(stage, buildVolumeBacking)
	args := []string{"create", "-quiet", "-sectors", strconv.FormatUint(bytes/512, 10), "-type", "UDIF",
		"-nospotlight", "-fs", "Case-sensitive APFS", "-volname", "Mycelium environment build", image}
	if err := allocateBuildBacking(hold, image, bytes, func() (bool, error) {
		if err := procenv.CommandContext(ctx, hdiutil, args...).Run(); err != nil {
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
	if err := procenv.CommandContext(ctx, hdiutil, "attach", "-quiet", "-nobrowse", "-owners", "on", "-mountpoint", work, image).Run(); err != nil {
		return buildVolumeError("mount backing file", err)
	}
	return nil
}

func unmountBuildVolume(ctx context.Context, work string) error {
	if err := procenv.CommandContext(ctx, hdiutil, "detach", "-quiet", work).Run(); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == int(syscall.EBUSY) {
			err = syscall.EBUSY
		}
		return buildVolumeError("detach backing file", err)
	}
	return nil
}
