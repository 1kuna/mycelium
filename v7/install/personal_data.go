//go:build darwin || linux

package install

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"mycelium/v7/files"
	"mycelium/v7/worker"
)

const personalDataMarker = ".mycelium-personal-data"

func dataDestination(l Layout, path string) (string, error) {
	if l.OS != "darwin" || !filepath.IsAbs(path) {
		return "", errors.New("choose an absolute Mac worker data directory")
	}
	path = filepath.Clean(path)
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	dst := filepath.Join(parent, filepath.Base(path))
	if dst == l.base() || strings.HasPrefix(dst, l.base()+"/") || strings.HasPrefix(l.base(), dst+"/") {
		return "", errors.New("choose a directory outside the worker installation")
	}
	return dst, nil
}

func linkPersonalData(l Layout, path string) error {
	dst, err := dataDestination(l, path)
	if err != nil {
		return err
	}
	if linked, err := os.Readlink(l.State()); err == nil && linked == dst {
		_, err := os.Stat(filepath.Join(dst, personalDataMarker))
		return err
	}
	if _, err := os.Lstat(l.State()); !errors.Is(err, os.ErrNotExist) {
		return errors.New("worker data already exists here")
	}
	if err := os.MkdirAll(l.base(), 0o700); err != nil {
		return err
	}
	if err := os.Mkdir(dst, 0o700); err != nil {
		return fmt.Errorf("choose a new worker data directory: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dst, personalDataMarker), []byte("Mycelium personal worker data\n"), 0o600); err != nil {
		_ = os.Remove(dst)
		return err
	}
	if err := os.Symlink(dst, l.State()); err != nil {
		_ = os.Remove(filepath.Join(dst, personalDataMarker))
		_ = os.Remove(dst)
		return err
	}
	return nil
}

func movePersonalData(ctx context.Context, l Layout, path string) error {
	dst, err := dataDestination(l, path)
	if err != nil {
		return err
	}
	if l.Root == "" {
		out, err := exec.CommandContext(ctx, "/bin/launchctl", "list", "local.mycelium.worker").Output()
		if err != nil || strings.Contains(string(out), `"PID"`) {
			return errors.New("wait for the worker to finish switching Off before moving data")
		}
	}
	if err := worker.CheckStorageIdle(l.State()); err != nil {
		return err
	}
	old, err := os.Readlink(l.State())
	if err != nil {
		return errors.New("worker data could not be located")
	}
	if dst == old {
		return nil
	}
	if strings.HasPrefix(dst, old+"/") || strings.HasPrefix(old, dst+"/") {
		return errors.New("choose a location outside the current worker data directory")
	}
	oldDir, err := os.Lstat(old)
	if err != nil || !oldDir.IsDir() {
		return errors.New("the current worker data drive is unavailable")
	}
	if _, err := os.Stat(filepath.Join(old, personalDataMarker)); err != nil {
		return errors.New("the current location has no Mycelium data marker")
	}
	if err := checkMoveSpace(old, filepath.Dir(dst)); err != nil {
		return err
	}
	if err := os.Mkdir(dst, 0o700); err != nil {
		return fmt.Errorf("choose a new worker data directory: %w", err)
	}
	// The original stays in place until the copy and checksum comparison
	// succeed. The worker continues to use the same logical state path.
	copied := false
	defer func() {
		if !copied {
			_ = os.RemoveAll(dst)
		}
	}()
	if err := exec.CommandContext(ctx, "/usr/bin/ditto", old, dst).Run(); err != nil {
		return fmt.Errorf("copy worker data: %w", err)
	}
	diff, err := exec.CommandContext(ctx, "/usr/bin/rsync", "-nrlc", "--delete", "--itemize-changes", old+"/", dst+"/").Output()
	if err != nil || len(diff) != 0 {
		return errors.New("the new location did not verify against the original data")
	}
	next := l.State() + ".move-" + strconv.Itoa(os.Getpid())
	if err := os.Symlink(dst, next); err != nil {
		return err
	}
	defer os.Remove(next)
	if err := os.Rename(next, l.State()); err != nil {
		return err
	}
	copied = true
	if current, err := os.Lstat(old); err != nil || !os.SameFile(oldDir, current) {
		return errors.New("worker data moved; the original location changed during the copy")
	}
	if err := os.RemoveAll(old); err != nil {
		return fmt.Errorf("worker data moved; the old copy could not be removed: %w", err)
	}
	return nil
}

func checkMoveSpace(src, dst string) error {
	var size uint64
	if err := filepath.WalkDir(src, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			size += uint64(info.Size())
		}
		return nil
	}); err != nil {
		return err
	}
	var volume unix.Statfs_t
	if err := unix.Statfs(dst, &volume); err != nil {
		return err
	}
	free, total := volume.Bavail*uint64(volume.Bsize), volume.Blocks*uint64(volume.Bsize)
	if floor := files.Floor(total); free <= floor || size > free-floor {
		return errors.New("the destination cannot hold the worker data without crossing its free-space floor")
	}
	return nil
}
