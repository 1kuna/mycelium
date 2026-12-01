package jobfiles

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"mycelium/internal/filestore"
)

// Cache owns disposable worker copies. Destination files are private to the
// attempt. Different identities never wait for each other's download or copy.
type Cache struct {
	Dir      string
	LockDir  string
	LockKey  string
	Now      func() time.Time
	Verify   func(context.Context, Ref) error
	Download func(context.Context, Ref, string) error
	Reserve  func(context.Context, string, int64) (func(), error)
	Budget   func(used int64) (limit, free int64, err error)
	Measure  func(context.Context, string) func(error)
	Count    func(context.Context, string)
}

func (c Cache) measure(ctx context.Context, name string) func(error) {
	if c.Measure != nil {
		return c.Measure(ctx, name)
	}
	return func(error) {}
}

func (c Cache) count(ctx context.Context, name string) {
	if c.Count != nil {
		c.Count(ctx, name)
	}
}

func (c Cache) Stage(ctx context.Context, ref Ref, dest string) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	if err := os.MkdirAll(c.Dir, 0700); err != nil {
		return err
	}
	if err := os.MkdirAll(c.LockDir, 0700); err != nil {
		return err
	}
	finish := c.measure(ctx, "disk_budget")
	releaseCopy, err := c.Reserve(ctx, filepath.Dir(dest), ref.SizeBytes)
	finish(err)
	if err != nil {
		return err
	}
	defer releaseCopy()
	cache := filestore.Store{Dir: c.Dir}
	materialize := func() (bool, error) {
		finish := c.measure(ctx, "placement")
		found, err := cache.Materialize(ctx, ref, dest, func(r io.Reader) io.Reader {
			return contextReader{ctx, r}
		})
		finish(err)
		return found, err
	}

	// During takeover old custodians and collectors use the exclusive form
	// of this fence. New staging shares it and serializes only the same digest.
	finish = c.measure(ctx, "collection_lock")
	legacy, err := c.lock(ctx, c.LockKey, syscall.LOCK_SH, true)
	finish(err)
	if err != nil {
		return err
	}
	defer legacy.Close()
	finish = c.measure(ctx, "cache_lock")
	entry, err := c.lock(ctx, c.entryKey(ref.SHA256), syscall.LOCK_EX, true)
	finish(err)
	if err != nil {
		return err
	}
	defer entry.Close()
	finish = c.measure(ctx, "cache_lookup")
	found, err := materialize()
	finish(err)
	if err != nil {
		return err
	}
	if found {
		c.count(ctx, "hit")
		return c.used(ref, true)
	}
	c.count(ctx, "miss")
	if err := c.Verify(ctx, ref); err != nil {
		return err
	}
	finish = c.measure(ctx, "disk_budget")
	releaseDownload, err := c.Reserve(ctx, c.Dir, ref.SizeBytes)
	finish(err)
	if err != nil {
		return err
	}
	defer releaseDownload()
	finish = c.measure(ctx, "cache_eviction")
	err = c.withAdmission(ctx, func() error { return c.admit(ctx, ref) })
	finish(err)
	if err != nil {
		return err
	}
	partial := filepath.Join(c.Dir, ref.SHA256+".partial")
	downloadErr := c.download(ctx, ref, partial)
	finish = c.measure(ctx, "cache_publish")
	publishErr := c.withAdmission(context.WithoutCancel(ctx), func() error {
		var err error
		if downloadErr == nil {
			err = ctx.Err()
			if err == nil {
				err = os.Rename(partial, filepath.Join(c.Dir, ref.SHA256))
			}
		}
		reservation := c.reservation(ref.SHA256)
		removed := os.Remove(reservation)
		if errors.Is(removed, os.ErrNotExist) {
			removed = nil
		}
		return errors.Join(err, removed)
	})
	if err := errors.Join(downloadErr, publishErr); err != nil {
		finish(err)
		return err
	}
	dir, err := os.Open(c.Dir)
	if err == nil {
		err = errors.Join(dir.Sync(), dir.Close())
	}
	finish(err)
	if err != nil {
		return err
	}
	found, err = materialize()
	if err == nil && !found {
		err = filestore.ErrIntegrity
	}
	return errors.Join(err, c.used(ref, found))
}

func (c Cache) download(ctx context.Context, ref Ref, partial string) (result error) {
	if err := c.Download(ctx, ref, partial); err != nil {
		return err
	}
	finish := c.measure(ctx, "verify")
	defer func() { finish(result) }()
	root, err := os.OpenRoot(c.Dir)
	if err != nil {
		return err
	}
	defer root.Close()
	// Download is a transport, so verify its bytes before installing the
	// canonical cache name. The opened partial survives any subsequent rename.
	f, err := filestore.OpenRegular(root, filepath.Base(partial))
	if err != nil {
		return err
	}
	actual, verifyErr := filestore.Copy(ctx, io.Discard, f, ref.SizeBytes)
	if err := errors.Join(verifyErr, f.Sync(), f.Close()); err != nil {
		return err
	}
	if actual != ref {
		return filestore.ErrIntegrity
	}
	return ctx.Err()
}

func (c Cache) used(ref Ref, found bool) error {
	if !found {
		return nil
	}
	now := c.Now()
	err := os.Chtimes(filepath.Join(c.Dir, ref.SHA256), now, now)
	if errors.Is(err, os.ErrNotExist) {
		return nil // The private copy already owns its bytes.
	}
	return err
}
