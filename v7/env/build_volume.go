package env

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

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

// Prove that the storage and mount tools work for this worker account.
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
	defer func() { err = errors.Join(err, removeBuildStage(stage)) }()
	_, err = mountBuildVolume(ctx, stage, probeBytes)
	return err
}

func buildVolumeError(op string, err error) error {
	return fmt.Errorf("isolated environment staging %s: %w", op, err)
}

func runBuildVolumeTool(ctx context.Context, name string, args ...string) error {
	var output installerOutput
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s: %w", buildDiagnostic(name, output.String()), err)
	}
	return nil
}
