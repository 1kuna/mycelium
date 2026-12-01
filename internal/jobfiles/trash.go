package jobfiles

import (
	"context"
	"crypto/rand"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

type TrashEntry struct {
	Name string
	Ref  Ref
}

// Collection uses unique trash names on both local and shared stores. The
// claim fences this digest through move, custody recheck, and retirement.
type Collection struct {
	Store
	Claim      func(context.Context, Ref) (recheck func(context.Context, os.FileInfo) (bool, error), release func(), err error)
	BeforeMove func(string)
	Retired    func(Ref)
}

func (c Collection) Retire(ctx context.Context, ref Ref) (uint64, error) {
	return c.retire(ctx, TrashEntry{Ref: ref})
}

func (c Collection) Finish(ctx context.Context, entry TrashEntry) (uint64, error) {
	if !relativeName(entry.Name) || !strings.HasPrefix(entry.Name, entry.Ref.SHA256+".") || filepath.Base(entry.Name) != entry.Name {
		return 0, errors.New("invalid trash identity")
	}
	return c.retire(ctx, entry)
}

func (c Collection) retire(ctx context.Context, entry TrashEntry) (uint64, error) {
	if err := entry.Ref.Validate(); err != nil {
		return 0, err
	}
	check, release, err := c.Claim(ctx, entry.Ref)
	if release != nil {
		defer release()
	}
	if err != nil || check == nil {
		return 0, err
	}
	root, err := os.OpenRoot(c.Dir)
	if err != nil {
		return 0, err
	}
	defer root.Close()
	blob := filepath.Join("blobs", entry.Ref.SHA256)
	if entry.Name == "" {
		info, err := root.Lstat(blob)
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		if info.Size() != entry.Ref.SizeBytes {
			return 0, ErrIntegrity
		}
		ok, err := check(ctx, info)
		if err != nil || !ok {
			return 0, err
		}
		entry.Name = entry.Ref.SHA256 + "." + rand.Text()
		dest := filepath.Join("trash", entry.Name)
		if c.BeforeMove != nil {
			c.BeforeMove(filepath.Join(c.Dir, dest))
		}
		if err := root.Rename(blob, dest); err != nil {
			return 0, err
		}
		if err := errors.Join(syncDir(root, "trash"), syncDir(root, "blobs")); err != nil {
			return 0, err
		}
	}
	path := filepath.Join("trash", entry.Name)
	info, err := root.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if info.Size() != entry.Ref.SizeBytes {
		return 0, ErrIntegrity
	}
	ok, err := check(ctx, info)
	if err != nil {
		return 0, err // The unchanged trash name remains recoverable.
	}
	if !ok {
		if err := c.restoreTrash(ctx, root, path, entry.Ref); err != nil {
			return 0, err
		}
	}
	if err := root.Remove(path); err != nil {
		return 0, err
	}
	if err := syncDir(root, "trash"); err != nil {
		return 0, err
	}
	if !ok {
		return 0, nil
	}
	if c.Retired != nil {
		c.Retired(entry.Ref)
	}
	if !info.Mode().IsRegular() {
		return 0, nil
	}
	return uint64(info.Size()), nil
}

func (s Store) restoreTrash(ctx context.Context, root *os.Root, name string, ref Ref) error {
	existing, err := s.Open(ctx, ref)
	if err == nil {
		return existing.Close()
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := OpenRegular(root, name)
	if err != nil {
		return err
	}
	defer f.Close()
	restored, err := s.blobs().Import(ctx, ref, f, func() (func(), error) {
		return func() {}, nil
	})
	if err != nil {
		return err
	}
	return restored.Close()
}

// TrashEntries indexes unique recovery names by path, without opening blobs.
func (s Store) TrashEntries() (map[string]string, error) {
	dir := filepath.Join(s.Dir, "trash")
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, entry := range entries {
		hash, _, ok := strings.Cut(entry.Name(), ".")
		if ok && (Ref{SHA256: hash}).Validate() == nil {
			out[filepath.Join(dir, entry.Name())] = hash
		}
	}
	return out, nil
}

// Restore recovers a predecessor or interrupted sweep's unique trash entry
// without moving it back. A purge of that entry cannot remove the new blob.
func (s Store) Restore(ctx context.Context, hash string) error {
	if err := (Ref{SHA256: hash}).Validate(); err != nil {
		return err
	}
	root, err := os.OpenRoot(s.Dir)
	if err != nil {
		return err
	}
	defer root.Close()
	if _, err := root.Lstat(filepath.Join("blobs", hash)); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	entries, err := fs.Glob(root.FS(), filepath.Join("trash", hash+".*"))
	if err != nil {
		return err
	}
	for _, name := range entries {
		info, statErr := root.Lstat(name)
		if statErr == nil {
			err = s.restoreTrash(ctx, root, name, Ref{SHA256: hash, SizeBytes: info.Size()})
			if err == nil {
				return nil
			}
		} else {
			err = statErr
		}
	}
	if err == nil {
		err = os.ErrNotExist
	}
	return err
}
