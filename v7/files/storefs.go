package files

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// pin opens the destination first, then checks the volume of that open
// directory. All writes use the returned root, even if the mount disappears
// after the check. A detached mount cannot redirect them to the local disk.
func (s *Store) pin(write bool) (*os.Root, error) {
	root, err := os.OpenRoot(s.root)
	if err != nil {
		if s.mount != "" {
			return nil, unavailable()
		}
		return nil, err
	}
	if s.mount != "" {
		if err := s.checkMount(root, write); err != nil {
			root.Close()
			return nil, err
		}
	}
	if write {
		if err := s.cleanTmp(root); err != nil {
			root.Close()
			return nil, err
		}
	}
	return root, nil
}

func (s *Store) mounted(root *os.Root, write bool) error {
	mountDevice, err := localfs.Device(s.mount)
	if err != nil || mountDevice == s.parentDevice {
		return unavailable()
	}
	dir, err := root.Open(".")
	if err != nil {
		return unavailable()
	}
	defer dir.Close()
	device, err := localfs.HandleDevice(dir)
	if err != nil || device != mountDevice {
		return unavailable()
	}
	if write {
		readOnly, err := localfs.HandleReadOnly(dir)
		if err != nil || readOnly {
			return unavailable()
		}
	}
	return nil
}

func blobName(sha string) string { return filepath.Join("blobs", sha[:2], sha) }
func temporaryName(name string) bool {
	return strings.HasPrefix(name, ".myce-") && strings.HasSuffix(name, ".tmp")
}

func pendingName(sha string) string { return blobName(sha) + ".pending" }
func goneName(sha string) string    { return blobName(sha) + ".expired" }
func uploadName(sha string) string  { return filepath.Join("uploads", sha) }
func stateName(sha string) string   { return uploadName(sha) + ".state" }

func rootedExists(root *os.Root, name string) (bool, error) {
	_, err := root.Lstat(name)
	if missing(err) {
		return false, nil
	}
	return err == nil, err
}

func rootedUnlink(root *os.Root, name string) error {
	err := root.Remove(name)
	if missing(err) {
		return nil
	}
	return err
}

func rootedDir(root *os.Root, name string) ([]fs.DirEntry, error) {
	return fs.ReadDir(root.FS(), filepath.ToSlash(name))
}

func rootedTemp(root *os.Root, dir string) (*os.File, string, error) {
	name := filepath.Join(dir, ".myce-"+randomName()+".tmp")
	f, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	return f, name, err
}

func rootedSyncFile(root *os.Root, name string) error {
	f, err := root.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func rootedWrite(root *os.Root, name string, data []byte) error {
	f, tmp, err := rootedTemp(root, filepath.Dir(name))
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return localfs.RenameInRoot(root, tmp, name)
}

// cleanTmp runs on the first writable open, including a start with the
// share offline. Other writers wait until the abandoned files are gone.
func (s *Store) cleanTmp(root *os.Root) error {
	s.cleanupMu.Lock()
	defer s.cleanupMu.Unlock()
	if s.cleaned {
		return nil
	}
	for _, dir := range []string{"tmp", "uploads", "blobs"} {
		entries, err := rootedDir(root, dir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if !entry.IsDir() && (dir == "tmp" || temporaryName(entry.Name())) {
				if err := rootedUnlink(root, filepath.Join(dir, entry.Name())); err != nil {
					return err
				}
			}
		}
		// Blob tombstones and publication markers are atomically written
		// alongside their blob, so their abandoned temporary names live here.
		if dir == "blobs" {
			for _, shard := range entries {
				if !shard.IsDir() || len(shard.Name()) != 2 {
					continue
				}
				name := filepath.Join(dir, shard.Name())
				files, err := rootedDir(root, name)
				if err != nil {
					return err
				}
				for _, entry := range files {
					if temporaryName(entry.Name()) {
						if err := rootedUnlink(root, filepath.Join(name, entry.Name())); err != nil {
							return err
						}
					}
				}
			}
		}
	}
	s.cleaned = true
	return nil
}

// flush runs on the storage server. A successful client directory sync on
// CIFS does not establish durability of the directory entry on the server.
func (s *Store) flush(ctx context.Context, root *os.Root) error {
	if s.mount == "" {
		return nil
	}
	if s.durableSync == nil {
		return unavailable()
	}
	if err := s.checkMount(root, true); err != nil {
		return err
	}
	if err := s.durableSync(ctx); err != nil {
		return err
	}
	return s.checkMount(root, true)
}

func (s *Store) confirmPublished(ctx context.Context, root *os.Root, ref contract.FileRef) error {
	name := blobName(ref.SHA256)
	if err := rootedSyncFile(root, name); err != nil {
		return err
	}
	if err := s.flush(ctx, root); err != nil {
		return err
	}
	// Reopen the final name after the barrier. Syncing the temp file, or
	// reusing its handle, cannot tell whether the rename survived.
	ok, err := matchesBlob(ctx, root, name, ref)
	if err != nil {
		return err
	}
	if !ok {
		return ErrIntegrity
	}
	return nil
}

func (s *Store) flushTombstone(ctx context.Context, root *os.Root, sha string) error {
	if err := rootedSyncFile(root, goneName(sha)); err != nil {
		return err
	}
	if err := s.flush(ctx, root); err != nil {
		return err
	}
	_, err := root.Stat(goneName(sha))
	return err
}

func (s *Store) copyBlob(root *os.Root, src io.Reader, ref contract.FileRef) (string, error) {
	f, name, err := rootedTemp(root, "tmp")
	if err != nil {
		return "", err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), io.LimitReader(src, ref.SizeBytes+1))
	if err == nil && (n != ref.SizeBytes || hex.EncodeToString(h.Sum(nil)) != ref.SHA256) {
		err = ErrIntegrity
	}
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		root.Remove(name)
		return "", err
	}
	return name, nil
}
