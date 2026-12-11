package env

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

// The installer may write only on the bounded volume. Account for the
// backing file before mounting it so installer writes cannot consume new
// space on the worker volume between disk samples.
func mountBuildVolume(ctx context.Context, stage string, bytes uint64) (string, error) {
	work := filepath.Join(stage, "work")
	if err := os.MkdirAll(work, 0700); err != nil {
		return "", err
	}
	if err := createBuildVolume(ctx, stage, work, bytes); err != nil {
		return "", err
	}
	mounted, err := mountedBuildVolume(stage, work)
	if err != nil {
		return "", err
	}
	if !mounted {
		return "", errors.New("isolated environment build volume did not mount")
	}
	_, total, err := localfs.Usage(work)
	if err != nil {
		return "", err
	}
	if total == 0 || total > bytes {
		return "", errors.New("isolated environment build volume exceeds its disk budget")
	}
	return work, nil
}

func mountedBuildVolume(stage, work string) (bool, error) {
	dev, err := localfs.Device(work)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	parent, err := localfs.Device(stage)
	return dev != parent, err
}

// The supervisor must have released the installer before cleanup. Leave
// the stage in place if the mount could not be detached.
func removeBuildStage(stage string) error {
	if err := detachBuildVolume(stage); err != nil {
		return err
	}
	return os.RemoveAll(stage)
}

func detachBuildVolume(stage string) error {
	work := filepath.Join(stage, "work")
	mounted, err := mountedBuildVolume(stage, work)
	if err != nil {
		return err
	}
	if mounted {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := unmountBuildVolume(ctx, work); err != nil {
			return err
		}
	}
	return nil
}

// Exercise the installed runner and the mounted writable tree together.
// Use the normal recovery directory so restarts also clean probe mounts.
func (c *Cache) probeBuildVolume(ctx context.Context) (err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := os.MkdirAll(c.project.root, 0700); err != nil {
		return err
	}
	stage := filepath.Join(c.project.root, publicBuilds, hash("isolated environment volume probe"))
	if err := c.project.cleanPublicBuild(ctx, stage); err != nil {
		return err
	}
	const probeBytes = 96 << 20
	// Inventory is proved before the queue sends its protected keys. A
	// startup probe has no authority to reclaim space from the cache.
	free, total, err := localfs.Usage(c.project.root)
	if err != nil {
		return err
	}
	if free < files.Floor(total)+probeBytes {
		return buildVolumeError("probe disk headroom", syscall.ENOSPC)
	}
	defer func() {
		if cleanup := removeBuildStage(stage); cleanup != nil {
			err = errors.Join(err, isolationSetupFailure(contract.BuildDiagnosticStaging, cleanup))
		}
	}()
	volume, err := mountBuildVolume(ctx, stage, probeBytes)
	if err != nil {
		return err
	}
	tool, work := filepath.Join(volume, "probe"), filepath.Join(volume, "build")
	const marker = "myce-build-probe"
	if err := writeIsolatedBuildTool(ctx, tool, strings.NewReader("#!/bin/sh\nprintf '%s' '"+marker+"' > .probe\n")); err != nil {
		return err
	}
	req := contract.EnvRequest{BackgroundRAM: 128 << 20, OOMScoreAdj: 1000}
	if _, err := c.runIsolatedBuildStep(ctx, stage, work, []string{tool}, buildEnv(work, work), req); err != nil {
		return fmt.Errorf("isolated build probe: %w", err)
	}
	data, err := os.ReadFile(filepath.Join(work, ".probe"))
	if err != nil {
		return err
	}
	if string(data) != marker {
		return errors.New("isolated build probe did not write to the mounted stage")
	}
	return nil
}

func buildVolumeError(op string, err error) error {
	return fmt.Errorf("isolated environment staging %s: %w", op, err)
}
