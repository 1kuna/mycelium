package env

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
)

const hdiutil = "/usr/bin/hdiutil"
const buildVolumeBacking = "staging.dmg"

func buildVolumeDependencyProblem() string { return "" }

func createBuildVolume(ctx context.Context, stage, work string, bytes uint64, allocated func()) error {
	image := filepath.Join(stage, buildVolumeBacking)
	args := []string{"create", "-quiet", "-sectors", strconv.FormatUint(bytes/512, 10), "-type", "UDIF",
		"-nospotlight", "-fs", "Case-sensitive APFS", "-volname", "Mycelium environment build", image}
	if err := exec.CommandContext(ctx, hdiutil, args...).Run(); err != nil {
		return buildVolumeError("create backing file", err)
	}
	info, err := os.Stat(image)
	if err != nil {
		return err
	}
	if uint64(info.Size()) != bytes || uint64(info.Sys().(*syscall.Stat_t).Blocks)*512 < bytes {
		return buildVolumeError("reserve backing file", syscall.ENOSPC)
	}
	if allocated != nil {
		allocated()
	}
	if err := exec.CommandContext(ctx, hdiutil, "attach", "-quiet", "-nobrowse", "-owners", "on", "-mountpoint", work, image).Run(); err != nil {
		return buildVolumeError("mount backing file", err)
	}
	return nil
}

func unmountBuildVolume(ctx context.Context, work string) error {
	if err := exec.CommandContext(ctx, hdiutil, "detach", "-quiet", work).Run(); err != nil {
		return buildVolumeError("detach backing file", err)
	}
	return nil
}
