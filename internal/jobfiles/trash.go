package jobfiles

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"mycelium/internal/filestore"
)

type TrashEntry struct {
	Name string
	Ref  Ref
}

// LocalCollection only operates on a disk the caller proves is local. The
// claim fences this digest through move, custody recheck, and retirement.
type LocalCollection struct {
	Store
	Local   func(string) (bool, error)
	Claim   func(context.Context, Ref) (recheck func(context.Context, os.FileInfo) (bool, error), release func(), err error)
	Reserve func(context.Context, uint64) (func(), error)
	Retired func(Ref)
}

func (c LocalCollection) Retire(ctx context.Context, ref Ref) (uint64, error) {
	return c.retire(ctx, TrashEntry{Ref: ref})
}

func (c LocalCollection) Finish(ctx context.Context, entry TrashEntry) (uint64, error) {
	if !relativeName(entry.Name) || !strings.HasPrefix(entry.Name, entry.Ref.SHA256+".") || filepath.Base(entry.Name) != entry.Name {
		return 0, errors.New("invalid trash identity")
	}
	return c.retire(ctx, entry)
}

func (c LocalCollection) retire(ctx context.Context, entry TrashEntry) (uint64, error) {
	if err := entry.Ref.Validate(); err != nil {
		return 0, err
	}
	for _, dir := range []string{"blobs", "trash"} {
		local, err := c.Local(filepath.Join(c.Dir, dir))
		if err != nil || !local {
			return 0, err
		}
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
		if !info.Mode().IsRegular() || info.Size() != entry.Ref.SizeBytes {
			return 0, filestore.ErrIntegrity
		}
		ok, err := check(ctx, info)
		if err != nil || !ok {
			return 0, err
		}
		entry.Name = entry.Ref.SHA256 + "." + rand.Text()
		if err := root.Rename(blob, filepath.Join("trash", entry.Name)); err != nil {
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
	if !info.Mode().IsRegular() || info.Size() != entry.Ref.SizeBytes {
		return 0, filestore.ErrIntegrity
	}
	ok, err := check(ctx, info)
	if err != nil {
		return 0, err // The unchanged trash name remains recoverable.
	}
	if !ok {
		if err := c.restore(ctx, root, path, entry.Ref); err != nil {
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
	return uint64(info.Size()), nil
}

func (c LocalCollection) restore(ctx context.Context, root *os.Root, name string, ref Ref) error {
	existing, err := c.Store.Open(ctx, ref)
	if err == nil {
		return existing.Close()
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := filestore.OpenRegular(root, name)
	if err != nil {
		return err
	}
	defer f.Close()
	restored, err := c.blobs().Import(ctx, ref, f, func() (func(), error) {
		return c.Reserve(ctx, uint64(ref.SizeBytes))
	})
	if err != nil {
		return err
	}
	return restored.Close()
}
