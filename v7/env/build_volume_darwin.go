package env

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
)

const hdiutil = "/usr/bin/hdiutil"

func checkBuildVolumeDependencies() error { return nil }

func createBuildVolume(ctx context.Context, stage, work string, bytes uint64) error {
	image := filepath.Join(stage, "staging.dmg")
	args := []string{"create", "-quiet", "-sectors", strconv.FormatUint(bytes/512, 10), "-type", "UDIF",
		"-nospotlight", "-fs", "Case-sensitive APFS", "-volname", "Mycelium environment build", image}
	if err := runBuildVolumeTool(ctx, hdiutil, args...); err != nil {
		return buildVolumeError("create backing file", err)
	}
	info, err := os.Stat(image)
	if err != nil {
		return err
	}
	if uint64(info.Size()) != bytes || uint64(info.Sys().(*syscall.Stat_t).Blocks)*512 < bytes {
		return buildVolumeError("reserve backing file", syscall.ENOSPC)
	}
	if err := runBuildVolumeTool(ctx, hdiutil, "attach", "-quiet", "-nobrowse", "-owners", "on", "-mountpoint", work, image); err != nil {
		return buildVolumeError("mount backing file", err)
	}
	return nil
}

func unmountBuildVolume(ctx context.Context, work string) error {
	if err := runBuildVolumeTool(ctx, hdiutil, "detach", "-quiet", work); err != nil {
		return buildVolumeError("detach backing file", err)
	}
	return nil
}
