//go:build darwin || linux

package install

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/localfs"
)

func (l Layout) personalDataRecord() string {
	return filepath.Join(l.base(), "personal-data.json")
}

func readPersonalData(l Layout) (map[string]string, error) {
	records := make(map[string]string)
	raw, err := os.ReadFile(l.personalDataRecord())
	if errors.Is(err, os.ErrNotExist) {
		return records, nil
	}
	if err == nil {
		err = json.Unmarshal(raw, &records)
	}
	if records == nil {
		return nil, errors.New("invalid personal data record")
	}
	return records, err
}

// Record the volume and directory identity outside the chosen folder. The
// record survives a partially deleted tree. Keep both identities during a move
// so a crash before switching the link leaves its old target verifiable.
func (l Layout) recordPersonalData(path, previous string) error {
	folder, err := openPersonalFolder(path)
	if err != nil {
		return err
	}
	defer folder.Close()
	id, err := memberfs.DirectoryID(folder.root)
	if err != nil && !errors.Is(err, memberfs.ErrVolumeID) &&
		!errors.Is(err, memberfs.ErrInode) && !errors.Is(err, memberfs.ErrBirthTime) {
		return fmt.Errorf("identify the private worker data folder: %w", err)
	}
	// Some external filesystems can't provide a persistent identity. They
	// can still hold worker data, but uninstall must leave it in place.
	records, err := readPersonalData(l)
	if err != nil {
		return err
	}
	if previous != "" {
		if _, known := records[previous]; !known {
			records[previous] = "" // Report an unverified legacy copy.
		}
	}
	records[path] = id
	return l.writePersonalDataRecord(records)
}

func (l Layout) writePersonalDataRecord(records map[string]string) error {
	data, err := json.Marshal(records)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(l.base(), 0o700); err != nil {
		return err
	}
	return localfs.WriteDurable(l.personalDataRecord(), data)
}

func (l Layout) forgetPersonalData(path string) error {
	records, err := readPersonalData(l)
	if err != nil {
		return err
	}
	delete(records, path)
	return l.writePersonalDataRecord(records)
}

type personalFolder struct {
	parent, root *os.Root
	name         string
	info         os.FileInfo
}

func openPersonalFolder(path string) (*personalFolder, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
		return nil, errors.New("invalid worker data path")
	}
	parentPath, name := filepath.Dir(path), filepath.Base(path)
	real, err := filepath.EvalSymlinks(parentPath)
	if err != nil {
		return nil, err
	}
	if real != parentPath {
		return nil, errors.New("the worker data path now contains a symbolic link")
	}
	parent, err := os.OpenRoot(parentPath)
	if err != nil {
		return nil, err
	}
	root, info, err := openPersonalChild(parent, name)
	if err != nil {
		parent.Close()
		return nil, err
	}
	return &personalFolder{parent: parent, root: root, name: name, info: info}, nil
}

// Pin the directory while inspecting or removing its contents. OpenRoot can
// follow a link within its root, so check the entry and the opened object.
func openPersonalChild(parent *os.Root, name string) (*os.Root, os.FileInfo, error) {
	info, err := parent.Lstat(name)
	if err != nil {
		return nil, nil, err
	}
	if !info.IsDir() {
		return nil, nil, errors.New("the worker data path is not a directory")
	}
	root, err := parent.OpenRoot(name)
	if err != nil {
		return nil, nil, err
	}
	opened, err := root.Stat(".")
	if err != nil || !os.SameFile(info, opened) {
		root.Close()
		return nil, nil, errors.New("the worker data directory changed while opening it")
	}
	return root, info, nil
}

func openPersonalData(path, id string) (*personalFolder, error) {
	if !strings.HasPrefix(filepath.Base(path), personalDataPrefix) {
		return nil, errors.New("no matching record of Mycelium ownership")
	}
	folder, err := openPersonalFolder(path)
	if err != nil {
		return nil, err
	}
	if id == "" {
		return folder, nil
	}
	got, err := memberfs.DirectoryID(folder.root)
	if err != nil || got != id {
		folder.Close()
		return nil, errors.New("the private worker folder or its disk has changed")
	}
	return folder, nil
}

func (f *personalFolder) Close() {
	f.root.Close()
	f.parent.Close()
}

// Once idle, retire the custody directory in one rename before deleting job
// plans. A retry still checks for live processes, and it never tries to
// interpret custody records whose plans may already have been removed.
func retireMacCustody(root *os.Root) error {
	if err := root.Rename("custody", ".uninstall-custody-"+rand.Text()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("retire the stopped worker's custody records: %w", err)
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func removeMacWorkerState(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.IsDir() {
		parent, err := os.OpenRoot(filepath.Dir(path))
		if err != nil {
			return err
		}
		defer parent.Close()
		root, opened, err := openPersonalChild(parent, filepath.Base(path))
		if err != nil {
			return err
		}
		defer root.Close()
		if !os.SameFile(info, opened) {
			return errors.New("the worker data directory changed while opening it")
		}
		return (&personalFolder{parent: parent, root: root, name: filepath.Base(path), info: opened}).remove(context.Background())
	}
	return os.Remove(path)
}

func (f *personalFolder) remove(ctx context.Context) error {
	parent, err := f.parent.Stat(".")
	if err != nil {
		return err
	}
	dev := f.info.Sys().(*syscall.Stat_t).Dev
	if parent.Sys().(*syscall.Stat_t).Dev != dev {
		return &localfs.MountBoundaryError{Path: f.root.Name()}
	}
	if err := retireMacCustody(f.root); err != nil {
		return err
	}
	if err := emptyPersonalFolder(ctx, f.root, uint64(dev)); err != nil {
		return err
	}
	dir, err := f.parent.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return removePersonalChild(f.parent, dir, f.name, f.info)
}

func removePersonalChild(parent *os.Root, dir *os.File, name string, expected os.FileInfo) error {
	current, err := parent.Lstat(name)
	if err != nil {
		return err
	}
	if !os.SameFile(current, expected) {
		return errors.New("the worker data directory changed during cleanup")
	}
	return unix.Unlinkat(int(dir.Fd()), name, unix.AT_REMOVEDIR)
}

// Try the installed permissions first: a worker may have access through an
// ACL even when it lacks the owner bits and cannot chmod the directory.
func withPrivateDirWrite(dir *os.File, change func() error) error {
	err := change()
	if !errors.Is(err, os.ErrPermission) {
		return err
	}
	info, statErr := dir.Stat()
	if statErr != nil {
		return errors.Join(err, statErr)
	}
	mode := info.Mode().Perm()
	if mode&0o700 == 0o700 {
		return err
	}
	if chmodErr := dir.Chmod(mode | 0o700); chmodErr != nil {
		return errors.Join(err, chmodErr)
	}
	return change()
}

// A directory with no read access cannot be opened for descriptor-based
// chmod on macOS. Move it to a new name in the verified worker folder
// and check its identity again before trying to restore owner access.
func preparePrivateChild(root *os.Root, dir *os.File, name string, info os.FileInfo) (string, error) {
	mode := info.Mode().Perm()
	if mode&0o500 == 0o500 {
		return name, nil
	}
	parentFD := int(dir.Fd())
	fd, err := unix.Openat(parentFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err == nil {
		child := os.NewFile(uintptr(fd), name)
		defer child.Close()
		opened, err := child.Stat()
		if err != nil || !os.SameFile(info, opened) {
			return "", errors.New("the worker data directory changed while opening it")
		}
		// An inherited ACL may already grant search and deletion without
		// permission to chmod. Let traversal and deletion test that access.
		_ = child.Chmod(mode | 0o700)
		return name, nil
	}
	if !errors.Is(err, os.ErrPermission) {
		return "", err
	}
	moved := ".uninstall-dir-" + rand.Text()
	if err := withPrivateDirWrite(dir, func() error {
		return root.Rename(name, moved)
	}); err != nil {
		return "", err
	}
	current, err := root.Lstat(moved)
	if err == nil && current.Sys().(*syscall.Stat_t).Dev != info.Sys().(*syscall.Stat_t).Dev {
		return "", &localfs.MountBoundaryError{Path: filepath.Join(root.Name(), moved)}
	}
	if err != nil || !os.SameFile(info, current) {
		return "", errors.New("the worker data directory changed during cleanup")
	}
	return moved, unix.Fchmodat(parentFD, moved, uint32(mode|0o700), unix.AT_SYMLINK_NOFOLLOW)
}

// Keep personal cleanup's permission recovery for owner-owned directories
// that cannot be opened even for descriptor-based chmod on macOS.
func emptyPersonalFolder(ctx context.Context, root *os.Root, dev uint64) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := entry.Name()
		if !entry.IsDir() {
			if err := withPrivateDirWrite(dir, func() error {
				return unix.Unlinkat(int(dir.Fd()), name, 0)
			}); err != nil {
				return err
			}
			continue
		}
		info, err := root.Lstat(name)
		if err != nil {
			return err
		}
		if uint64(info.Sys().(*syscall.Stat_t).Dev) != dev {
			return &localfs.MountBoundaryError{Path: filepath.Join(root.Name(), name)}
		}
		if !info.IsDir() {
			return fmt.Errorf("worker data directory %q changed during cleanup", filepath.Join(root.Name(), name))
		}
		name, err = preparePrivateChild(root, dir, name, info)
		if err != nil {
			return err
		}
		child, opened, err := openPersonalChild(root, name)
		if err != nil {
			return err
		}
		if !os.SameFile(info, opened) {
			child.Close()
			return errors.New("the worker data directory changed while opening it")
		}
		err = emptyPersonalFolder(ctx, child, dev)
		child.Close()
		if err != nil {
			return err
		}
		if err := withPrivateDirWrite(dir, func() error {
			return removePersonalChild(root, dir, name, info)
		}); err != nil {
			return err
		}
	}
	return nil
}

func cleanPersonalData(ctx context.Context, path, id string, stderr io.Writer) (removed bool, err error) {
	if id == "" {
		reportLegacyPersonalData(ctx, path, stderr)
		return false, nil
	}
	folder, err := openPersonalData(path, id)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			fmt.Fprintf(stderr, "Worker data path %q is missing or its disk is unavailable.\n", path)
		} else {
			fmt.Fprintf(stderr, "Left worker data at %q: %v.\n", path, err)
		}
		return false, nil
	}
	defer folder.Close()
	if err := folder.remove(ctx); err != nil {
		return false, fmt.Errorf("could not finish cleaning worker data at %q: %w", path, err)
	}
	fmt.Fprintf(stderr, "Removed private worker data at %q. Other files in %q were left in place.\n", path, filepath.Dir(path))
	return true, nil
}

func reportLegacyPersonalData(ctx context.Context, path string, stderr io.Writer) {
	folder, err := openPersonalFolder(path)
	if errors.Is(err, os.ErrNotExist) {
		fmt.Fprintf(stderr, "Worker data path %q is missing or its disk is unavailable.\n", path)
		return
	}
	if err != nil {
		fmt.Fprintf(stderr, "Left worker data at %q: %v.\n", path, err)
		return
	}
	defer folder.Close()
	if !hasLegacyPersonalMarker(folder.root) {
		fmt.Fprintf(stderr, "Left worker data at %q: ownership could not be verified.\n", path)
		return
	}
	var bytes int64
	dev := folder.info.Sys().(*syscall.Stat_t).Dev
	err = fs.WalkDir(folder.root.FS(), ".", func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		st := info.Sys().(*syscall.Stat_t)
		if st.Dev != dev {
			return fs.SkipDir
		}
		bytes += st.Blocks * 512
		return nil
	})
	if err != nil {
		fmt.Fprintf(stderr, "Left worker data at %q (size unavailable): ownership could not be verified.\n", path)
	} else {
		fmt.Fprintf(stderr, "Left worker data at %q (%d bytes on disk): ownership could not be verified.\n", path, bytes)
	}
}

func (l Layout) uninstallPersonalData(ctx context.Context, cfg contract.NodeConfig, stderr io.Writer) error {
	if l.OS != "darwin" || l.Role != "worker" || !cfg.PersonalApp {
		return nil
	}
	path, err := os.Readlink(l.State())
	if err != nil || cfg.StateRoot != l.State() {
		if cfg.StateRoot != "" {
			fmt.Fprintf(stderr, "Left worker data at %q: the installed storage link could not be verified.\n", cfg.StateRoot)
		}
		return nil
	}
	records, err := readPersonalData(l)
	if err != nil {
		fmt.Fprintf(stderr, "Left worker data at %q: could not read the ownership record: %v.\n", path, err)
		return nil
	}
	id := records[path]
	if !filepath.IsAbs(path) {
		path = filepath.Join(l.base(), path)
	}
	if _, err := cleanPersonalData(ctx, path, id, stderr); err != nil {
		return err
	}
	// An interrupted move can leave a second private copy after switching
	// the link. Check the other recorded locations before deleting the record.
	for _, other := range slices.Sorted(maps.Keys(records)) {
		if other == path {
			continue
		}
		if _, err := cleanPersonalData(ctx, other, records[other], stderr); err != nil {
			return err
		}
	}
	return nil
}
