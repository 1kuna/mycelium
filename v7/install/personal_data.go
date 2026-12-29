//go:build darwin || linux

package install

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"mycelium/v7/files"
	"mycelium/v7/localfs"
	"mycelium/v7/worker"
)

const (
	personalDataPrefix = ".mycelium-worker-"
	personalDataMarker = ".mycelium-personal-data"
)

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
	if linked, err := os.Readlink(l.State()); err == nil {
		records, err := readPersonalData(l)
		if err != nil {
			return err
		}
		if id, recorded := records[linked]; recorded && filepath.Dir(linked) == dst {
			folder, err := openPersonalData(linked, id)
			if err != nil {
				return err
			}
			folder.Close()
			return nil
		}
		if linked == dst && hasLegacyPersonalData(linked) {
			return nil // A join started with an older installer.
		}
	}
	if _, err := os.Lstat(l.State()); !errors.Is(err, os.ErrNotExist) {
		return errors.New("worker data already exists here")
	}
	dst, err = newPersonalData(dst)
	if err != nil {
		return err
	}
	if err := l.recordPersonalData(dst, ""); err != nil {
		_ = os.Remove(dst)
		return err
	}
	if err := os.Symlink(dst, l.State()); err != nil {
		_ = os.Remove(dst)
		return err
	}
	return nil
}

// The selected folder can also contain the owner's files or data left by
// an older installation. Only the private folder created here is ours.
func newPersonalData(parent string) (string, error) {
	if err := os.Mkdir(parent, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return "", err
	}
	info, err := os.Lstat(parent)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("choose a worker data folder, not a link or file: %s", parent)
	}
	return os.MkdirTemp(parent, personalDataPrefix)
}

func hasLegacyPersonalData(path string) bool {
	folder, err := openPersonalFolder(path)
	if err != nil {
		return false
	}
	defer folder.Close()
	return hasLegacyPersonalMarker(folder.root)
}

func hasLegacyPersonalMarker(root *os.Root) bool {
	marker, err := root.Lstat(personalDataMarker)
	return err == nil && marker.Mode().IsRegular()
}

func movePersonalData(ctx context.Context, l Layout, path string, stderr io.Writer) error {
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
	records, err := readPersonalData(l)
	if err != nil {
		return err
	}
	id, recorded := records[old]
	if dst == old || recorded && dst == filepath.Dir(old) {
		return nil
	}
	if strings.HasPrefix(dst, old+"/") || strings.HasPrefix(old, dst+"/") {
		return errors.New("choose a location outside the current worker data directory")
	}
	if recorded {
		folder, err := openPersonalData(old, id)
		if err != nil {
			return err
		}
		folder.Close()
	} else if !hasLegacyPersonalData(old) {
		return errors.New("the current location has no Mycelium data marker")
	}
	if err := checkMoveSpace(old, filepath.Dir(dst)); err != nil {
		return err
	}
	dst, err = newPersonalData(dst)
	if err != nil {
		return err
	}
	created, err := os.Lstat(dst)
	if err != nil {
		return err
	}
	// The original stays in place until the copy and checksum comparison
	// succeed. The worker continues to use the same logical state path.
	copied := false
	defer func() {
		if !copied {
			// Only clean up the new private directory if it is still the
			// same directory with which we started.
			folder, err := openPersonalFolder(dst)
			if err == nil {
				defer folder.Close()
				if os.SameFile(created, folder.info) {
					if err := folder.remove(context.WithoutCancel(ctx)); err == nil {
						_ = l.forgetPersonalData(dst)
					}
				}
			}
		}
	}()
	if err := l.recordPersonalData(dst, old); err != nil {
		return err
	}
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
	if err := localfs.SyncParent(l.State()); err != nil {
		return fmt.Errorf("could not persist the new worker data link; the old copy stays in place: %w", err)
	}
	removed, err := cleanPersonalData(ctx, old, id, stderr)
	if err != nil {
		return fmt.Errorf("worker data moved; the old copy could not be removed: %w", err)
	}
	if removed {
		return l.forgetPersonalData(old)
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
