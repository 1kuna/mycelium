package bytestore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Cache keeps disposable worker copies of queue blobs as Dir/<sha256>.
// Attempts get private copies; different digests never wait for each other.
type Cache struct {
	Dir     string
	LockDir string
	LockKey string // Shared with predecessor custodians, which take it exclusively.
	Now     func() time.Time
	// Verify confirms the queue has the bytes before a miss downloads them.
	Verify   func(context.Context, Ref) error
	Download func(context.Context, Ref, string) error
	Reserve  func(ctx context.Context, path string, bytes int64) (func(), error)
	Budget   func(used int64) (limit, free int64, err error)
	Measure  func(context.Context, string) func(error)
	Count    func(context.Context, string)
}

type CacheCapacityError struct {
	Required, Available, Limit int64
}

func (e *CacheCapacityError) Error() string {
	return fmt.Sprintf("file cache requires %d bytes; %d available (limit %d)", e.Required, e.Available, e.Limit)
}

func (c Cache) measure(ctx context.Context, phase string) func(error) {
	if c.Measure == nil {
		return func(error) {}
	}
	return c.Measure(ctx, phase)
}

func (c Cache) count(ctx context.Context, what string) {
	if c.Count != nil {
		c.Count(ctx, what)
	}
}

// timed runs one measured phase.
func (c Cache) timed(ctx context.Context, phase string, f func() error) error {
	done := c.measure(ctx, phase)
	err := f()
	done(err)
	return err
}

// Stage copies ref to the private path dest, downloading it into the cache
// first on a miss.
func (c Cache) Stage(ctx context.Context, ref Ref, dest string) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	if err := errors.Join(os.MkdirAll(c.Dir, 0700), os.MkdirAll(c.LockDir, 0700)); err != nil {
		return err
	}
	var release func()
	if err := c.timed(ctx, "disk_budget", func() (err error) {
		release, err = c.Reserve(ctx, filepath.Dir(dest), ref.SizeBytes)
		return err
	}); err != nil {
		return err
	}
	defer release()
	var held []*os.File
	defer func() {
		for _, f := range held {
			f.Close()
		}
	}()
	for _, l := range []struct{ phase, key string }{{"collection_lock", c.LockKey}, {"cache_lock", c.entryKey(ref.SHA256)}} {
		mode := syscall.LOCK_SH
		if l.phase == "cache_lock" {
			mode = syscall.LOCK_EX
		}
		if err := c.timed(ctx, l.phase, func() error {
			f, err := c.lock(ctx, l.key, mode, true)
			held = append(held, f)
			return err
		}); err != nil {
			return err
		}
	}
	blobs := Blobs{c.Dir}
	var found bool
	materialize := func() (err error) {
		found, err = blobs.Materialize(ctx, ref, dest)
		return err
	}
	if err := c.timed(ctx, "cache_lookup", func() error { return c.timed(ctx, "placement", materialize) }); err != nil {
		return err
	}
	if found {
		c.count(ctx, "hit")
		return c.used(ref)
	}
	c.count(ctx, "miss")
	if err := c.Verify(ctx, ref); err != nil {
		return err
	}
	if err := c.timed(ctx, "disk_budget", func() (err error) {
		release, err = c.Reserve(ctx, c.Dir, ref.SizeBytes)
		return err
	}); err != nil {
		return err
	}
	defer release()
	if err := c.timed(ctx, "cache_eviction", func() error {
		return c.withLock(ctx, c.LockKey+".admission", func() error { return c.admit(ctx, ref) })
	}); err != nil {
		return err
	}
	partial := filepath.Join(c.Dir, ref.SHA256+".partial")
	downloadErr := c.download(ctx, ref, partial)
	if err := c.timed(ctx, "cache_publish", func() error {
		err := c.withLock(context.WithoutCancel(ctx), c.LockKey+".admission", func() error {
			err := cmp.Or(downloadErr, ctx.Err())
			if err == nil {
				err = os.Rename(partial, filepath.Join(c.Dir, ref.SHA256))
			}
			if removed := os.Remove(c.reservation(ref.SHA256)); !errors.Is(removed, os.ErrNotExist) {
				err = errors.Join(err, removed)
			}
			return err
		})
		return errors.Join(err, SyncDir(c.Dir))
	}); err != nil {
		return err
	}
	if err := c.timed(ctx, "placement", materialize); err != nil {
		return err
	}
	if !found {
		return ErrIntegrity
	}
	return c.used(ref)
}

// download fetches into partial and verifies the bytes before the cache
// name can hold them: Download is only a transport.
func (c Cache) download(ctx context.Context, ref Ref, partial string) error {
	if err := c.Download(ctx, ref, partial); err != nil {
		return err
	}
	return c.timed(ctx, "verify", func() error {
		root, err := os.OpenRoot(c.Dir)
		if err != nil {
			return err
		}
		defer root.Close()
		f, err := OpenRegular(root, filepath.Base(partial))
		if err != nil {
			return err
		}
		return errors.Join(verifyOpen(ctx, f, ref), f.Sync(), f.Close(), ctx.Err())
	})
}

// used restarts a cached blob's age; a private copy already owns its bytes.
func (c Cache) used(ref Ref) error {
	now := c.Now()
	if err := os.Chtimes(filepath.Join(c.Dir, ref.SHA256), now, now); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (c Cache) entryKey(hash string) string { return c.LockKey + "-" + hash }

func (c Cache) reservation(hash string) string {
	return filepath.Join(c.LockDir, c.entryKey(hash)+".reservation")
}

func (c Cache) withLock(ctx context.Context, key string, f func() error) error {
	lock, err := c.lock(ctx, key, syscall.LOCK_EX, true)
	if err != nil {
		return err
	}
	defer lock.Close()
	return f()
}

// lock takes a file lock under LockDir. Without wait it returns nil, nil
// when someone else holds the lock.
func (c Cache) lock(ctx context.Context, name string, mode int, wait bool) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(c.LockDir, name), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	for {
		err := syscall.Flock(int(f.Fd()), mode|syscall.LOCK_NB)
		switch {
		case err == nil:
			return f, nil
		case err != syscall.EWOULDBLOCK && err != syscall.EAGAIN:
			return nil, errors.Join(err, f.Close())
		case !wait:
			return nil, f.Close()
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(ctx.Err(), f.Close())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

type cacheEntry struct {
	name, hash string
	size       int64
	used       time.Time
}

// admit makes room for ref under the admission lock: other downloads'
// reservations stay committed, and the least recently used entries nobody
// holds go first. It then publishes the partial and its reservation together.
func (c Cache) admit(ctx context.Context, ref Ref) error {
	entries, err := os.ReadDir(c.Dir)
	if err != nil {
		return err
	}
	var used, prefix, held, growth int64
	var candidates []cacheEntry
	for _, entry := range entries {
		hash, partial := strings.CutSuffix(entry.Name(), ".partial")
		if !validHash(hash) {
			continue // A state marker or another cache family.
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() > math.MaxInt64-used {
			return ErrIntegrity
		}
		used += info.Size()
		if partial && hash == ref.SHA256 {
			prefix = info.Size()
			continue
		}
		if partial {
			size, active, err := c.activeReservation(ctx, hash)
			if err != nil {
				return err
			}
			if active {
				if size > math.MaxInt64-held {
					return ErrIntegrity
				}
				held += size
				growth += max(0, size-info.Size())
				continue
			}
		}
		candidates = append(candidates, cacheEntry{entry.Name(), hash, info.Size(), info.ModTime()})
	}
	if prefix > ref.SizeBytes {
		return ErrIntegrity
	}
	need := ref.SizeBytes - prefix
	limit, free, err := c.Budget(used)
	if err != nil {
		return err
	}
	room := func() int64 { return min(max(0, limit-used)-growth, free-held) }
	slices.SortFunc(candidates, func(a, b cacheEntry) int {
		return cmp.Or(a.used.Compare(b.used), strings.Compare(a.name, b.name))
	})
	for _, entry := range candidates {
		if need <= room() {
			break
		}
		if removed, err := c.evict(ctx, ref.SHA256, entry); err != nil {
			return err
		} else if removed {
			c.count(ctx, "evicted")
			used -= entry.size
			if limit, free, err = c.Budget(used); err != nil {
				return err
			}
		}
	}
	if need > room() {
		return &CacheCapacityError{need, max(0, room()), limit}
	}
	partial, err := os.OpenFile(filepath.Join(c.Dir, ref.SHA256+".partial"), os.O_CREATE|os.O_RDONLY|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	if err := partial.Close(); err != nil {
		return err
	}
	return os.WriteFile(c.reservation(ref.SHA256), []byte(strconv.FormatInt(ref.SizeBytes, 10)), 0600)
}

// activeReservation reads another download's committed size. A reservation
// whose entry lock is free belongs to a download that ended, and goes.
func (c Cache) activeReservation(ctx context.Context, hash string) (int64, bool, error) {
	data, err := os.ReadFile(c.reservation(hash))
	if errors.Is(err, os.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	entry, err := c.lock(ctx, c.entryKey(hash), syscall.LOCK_EX, false)
	if err != nil {
		return 0, false, err
	}
	if entry != nil {
		defer entry.Close()
		return 0, false, os.Remove(c.reservation(hash))
	}
	size, err := strconv.ParseInt(string(data), 10, 64)
	if err != nil || size < 0 {
		return 0, false, ErrIntegrity
	}
	return size, true, nil
}

func (c Cache) evict(ctx context.Context, held string, entry cacheEntry) (bool, error) {
	if entry.hash != held {
		owner, err := c.lock(ctx, c.entryKey(entry.hash), syscall.LOCK_EX, false)
		if err != nil || owner == nil {
			return false, err
		}
		defer owner.Close()
	}
	if err := os.Remove(filepath.Join(c.Dir, entry.name)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	return true, nil
}
