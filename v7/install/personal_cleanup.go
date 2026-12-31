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

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/localfs"
	"mycelium/v7/worker"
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
	if err := localfs.CheckRemoveMounts(f.root.Name()); err != nil {
		return err
	}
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
	dir, err := f.parent.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return localfs.RemoveTreeAt(ctx, dir, f.name, f.root.Name(), f.info, worker.CustodyLockName)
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
	lock, err := folder.root.OpenFile(worker.CustodyLockName, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return false, err
	}
	defer lock.Close()
	if err := localfs.TryLock(lock); err != nil {
		if localfs.LockBusy(err) {
			return false, errWorkerBusy
		}
		return false, err
	}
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
