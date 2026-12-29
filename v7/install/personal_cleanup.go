//go:build darwin || linux

package install

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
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
func (l Layout) recordPersonalData(path string) error {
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
	records[path] = id
	return writeJSON(l.personalDataRecord(), records)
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

func (f *personalFolder) remove(ctx context.Context) error {
	dev := f.info.Sys().(*syscall.Stat_t).Dev
	if err := emptyPersonalFolder(ctx, f.root, uint64(dev)); err != nil {
		return err
	}
	return removePersonalChild(f.parent, f.name, f.info)
}

func removePersonalChild(parent *os.Root, name string, expected os.FileInfo) error {
	current, err := parent.Lstat(name)
	if err != nil {
		return err
	}
	if !os.SameFile(current, expected) {
		return errors.New("the worker data directory changed during cleanup")
	}
	dir, err := parent.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return unix.Unlinkat(int(dir.Fd()), name, unix.AT_REMOVEDIR)
}

// Walk only the private tree. Remove links as entries and stop at mount
// points so even a mounted directory inside worker storage stays intact.
func emptyPersonalFolder(ctx context.Context, root *os.Root, dev uint64) error {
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
			if err := root.Remove(name); err != nil {
				return err
			}
			continue
		}
		child, info, err := openPersonalChild(root, name)
		if err != nil {
			return err
		}
		if uint64(info.Sys().(*syscall.Stat_t).Dev) != dev {
			child.Close()
			return fmt.Errorf("mounted folder %q inside worker data", name)
		}
		err = emptyPersonalFolder(ctx, child, dev)
		child.Close()
		if err != nil {
			return err
		}
		if err := removePersonalChild(root, name, info); err != nil {
			return err
		}
	}
	return nil
}

func cleanPersonalData(ctx context.Context, path, id string, stderr io.Writer) error {
	if id == "" {
		reportLegacyPersonalData(ctx, path, stderr)
		return nil
	}
	folder, err := openPersonalData(path, id)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			fmt.Fprintf(stderr, "Worker data path %q is unavailable. If the disk was disconnected, its data stays there.\n", path)
		} else {
			fmt.Fprintf(stderr, "Left worker data at %q: %v.\n", path, err)
		}
		return nil
	}
	defer folder.Close()
	if err := folder.remove(ctx); err != nil {
		return fmt.Errorf("could not finish cleaning worker data at %q: %w", path, err)
	}
	fmt.Fprintf(stderr, "Removed private worker data at %q. Other files in %q were left in place.\n", path, filepath.Dir(path))
	return nil
}

func reportLegacyPersonalData(ctx context.Context, path string, stderr io.Writer) {
	folder, err := openPersonalFolder(path)
	if errors.Is(err, os.ErrNotExist) {
		fmt.Fprintf(stderr, "Worker data path %q is unavailable. If the disk was disconnected, its data stays there.\n", path)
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
	return cleanPersonalData(ctx, path, id, stderr)
}
