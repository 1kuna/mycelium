package bytestore

import (
	"cmp"
	"context"
	"errors"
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
	return "file cache needs " + strconv.FormatInt(e.Required, 10) + " bytes, has " +
		strconv.FormatInt(e.Available, 10) + " of a " + strconv.FormatInt(e.Limit, 10) + "-byte limit"
}

// phase runs f as one measured staging phase.
func (c Cache) phase(ctx context.Context, name string, f func() error) error {
	if c.Measure == nil {
		return f()
	}
	done := c.Measure(ctx, name)
	err := f()
	done(err)
	return err
}

// counter is Count, or a no-op when the caller counts nothing.
func (c Cache) counter() func(context.Context, string) {
	if c.Count != nil {
		return c.Count
	}
	return func(context.Context, string) {}
}

// entryNames are a digest's lock and reservation names, shared on disk with
// predecessor workers.
func (c Cache) entryNames(digest string) (lock, reservation string) {
	lock = c.LockKey + "-" + digest
	return lock, filepath.Join(c.LockDir, lock+".reservation")
}

// Stage copies ref to the private path dest, downloading it into the cache
// first on a miss.
func (c Cache) Stage(ctx context.Context, ref Ref, dest string) error {
	count := c.counter()
	if ref.Validate() != nil {
		return errBadRef
	}
	for _, dir := range []string{c.Dir, c.LockDir} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return err
		}
	}
	var releases []func()
	defer func() {
		for _, release := range slices.Backward(releases) {
			release()
		}
	}()
	hold := func(name string, f func() (func(), error)) error {
		return c.phase(ctx, name, func() error {
			release, err := f()
			if release != nil {
				releases = append(releases, release)
			}
			return err
		})
	}
	entryLock, reservation := c.entryNames(ref.SHA256)
	// Old custodians and collectors take the collection lock exclusively
	// during takeover; staging shares it and serializes only one digest.
	if err := hold("disk_budget", func() (func(), error) { return c.Reserve(ctx, filepath.Dir(dest), ref.SizeBytes) }); err != nil {
		return err
	}
	if err := hold("collection_lock", func() (func(), error) { return c.lock(ctx, c.LockKey, syscall.LOCK_SH, true) }); err != nil {
		return err
	}
	if err := hold("cache_lock", func() (func(), error) { return c.lock(ctx, entryLock, syscall.LOCK_EX, true) }); err != nil {
		return err
	}
	blobs := Blobs{c.Dir}
	var hit bool
	place := func() (err error) {
		return c.phase(ctx, "placement", func() error {
			hit, err = blobs.Materialize(ctx, ref, dest)
			return err
		})
	}
	if err := c.phase(ctx, "cache_lookup", place); err != nil {
		return err
	}
	if hit {
		count(ctx, "hit")
		return c.touch(ref)
	}
	count(ctx, "miss")
	if err := c.Verify(ctx, ref); err != nil {
		return err
	}
	if err := hold("disk_budget", func() (func(), error) { return c.Reserve(ctx, c.Dir, ref.SizeBytes) }); err != nil {
		return err
	}
	admission := c.LockKey + ".admission"
	if err := c.phase(ctx, "cache_eviction", func() error {
		return c.withLock(ctx, admission, func() error { return c.admit(ctx, ref) })
	}); err != nil {
		return err
	}
	partial := filepath.Join(c.Dir, ref.SHA256+".partial")
	fetched := c.download(ctx, ref, partial)
	if err := c.phase(ctx, "cache_publish", func() error {
		published := c.withLock(context.WithoutCancel(ctx), admission, func() error {
			err := cmp.Or(fetched, ctx.Err())
			if err == nil {
				err = os.Rename(partial, filepath.Join(c.Dir, ref.SHA256))
			}
			if removed := os.Remove(reservation); !errors.Is(removed, os.ErrNotExist) {
				err = errors.Join(err, removed)
			}
			return err
		})
		return errors.Join(published, SyncDir(c.Dir))
	}); err != nil {
		return err
	}
	if err := place(); err != nil {
		return err
	}
	if !hit {
		return ErrIntegrity
	}
	return c.touch(ref)
}

// download fetches into partial, then hashes what arrived before the cache
// name may hold it: Download is only a transport.
func (c Cache) download(ctx context.Context, ref Ref, partial string) error {
	if err := c.Download(ctx, ref, partial); err != nil {
		return err
	}
	return c.phase(ctx, "verify", func() error {
		dir, err := os.OpenRoot(c.Dir)
		if err != nil {
			return err
		}
		defer dir.Close()
		f, err := OpenRegular(dir, filepath.Base(partial))
		if err != nil {
			return err
		}
		defer f.Close()
		if err := verifyOpen(ctx, f, ref); err != nil {
			return err
		}
		return cmp.Or(f.Sync(), ctx.Err())
	})
}

// touch restarts a cached blob's age; a private copy already owns its bytes.
func (c Cache) touch(ref Ref) error {
	at := c.Now()
	err := os.Chtimes(filepath.Join(c.Dir, ref.SHA256), at, at)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// withLock runs f holding name exclusively, waiting for it until ctx ends.
func (c Cache) withLock(ctx context.Context, name string, f func() error) error {
	release, err := c.lock(ctx, name, syscall.LOCK_EX, true)
	if err == nil {
		defer release()
		err = f()
	}
	return err
}

// lock takes a file lock under LockDir and returns its release. Without
// wait, a lock someone else holds returns a nil release and no error.
func (c Cache) lock(ctx context.Context, name string, mode int, wait bool) (func(), error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	f, err := os.OpenFile(filepath.Join(c.LockDir, name), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	retry := time.NewTicker(20 * time.Millisecond)
	defer retry.Stop()
	for {
		switch err := syscall.Flock(int(f.Fd()), mode|syscall.LOCK_NB); {
		case err == nil:
			return func() { f.Close() }, nil
		case !errors.Is(err, syscall.EWOULDBLOCK):
			f.Close()
			return nil, err
		case !wait:
			return nil, f.Close()
		}
		select {
		case <-ctx.Done():
			f.Close()
			return nil, ctx.Err()
		case <-retry.C:
		}
	}
}

// cacheEntry is a file in Dir that admission may evict.
type cacheEntry struct {
	name, digest string
	size         int64
	used         time.Time
}

// cacheScan is Dir as admission sees it: bytes on disk, the partial for the
// digest being admitted, and what other downloads have committed to.
type cacheScan struct {
	used, prefix, committed, growth int64
	evictable                       []cacheEntry
}

func (c Cache) scan(ctx context.Context, digest string) (cacheScan, error) {
	var s cacheScan
	entries, err := os.ReadDir(c.Dir)
	if err != nil {
		return s, err
	}
	for _, entry := range entries {
		name := entry.Name()
		hash, partial := strings.CutSuffix(name, ".partial")
		if !validHash(hash) {
			continue // A state marker or another cache family.
		}
		info, err := entry.Info()
		if err != nil {
			return s, err
		}
		if !info.Mode().IsRegular() || info.Size() > math.MaxInt64-s.used {
			return s, ErrIntegrity
		}
		s.used += info.Size()
		switch {
		case partial && hash == digest:
			s.prefix = info.Size()
			continue
		case partial:
			committed, active, err := c.reservationOf(ctx, hash)
			if err != nil {
				return s, err
			}
			if active {
				if committed > math.MaxInt64-s.committed {
					return s, ErrIntegrity
				}
				s.committed += committed
				s.growth += max(0, committed-info.Size())
				continue
			}
		}
		s.evictable = append(s.evictable, cacheEntry{name, hash, info.Size(), info.ModTime()})
	}
	return s, nil
}

// admit makes room for ref under the admission lock, evicting the least
// recently used entries nobody holds, then publishes the partial and its
// reservation together.
func (c Cache) admit(ctx context.Context, ref Ref) error {
	count := c.counter()
	s, err := c.scan(ctx, ref.SHA256)
	if err != nil {
		return err
	}
	if s.prefix > ref.SizeBytes {
		return ErrIntegrity
	}
	need := ref.SizeBytes - s.prefix
	limit, free, err := c.Budget(s.used)
	if err != nil {
		return err
	}
	room := func() int64 { return min(max(0, limit-s.used)-s.growth, free-s.committed) }
	slices.SortFunc(s.evictable, func(a, b cacheEntry) int {
		return cmp.Or(a.used.Compare(b.used), cmp.Compare(a.name, b.name))
	})
	for _, entry := range s.evictable {
		if room() >= need {
			break
		}
		evicted, err := c.evict(ctx, ref.SHA256, entry)
		if err != nil {
			return err
		}
		if !evicted {
			continue
		}
		count(ctx, "evicted")
		s.used -= entry.size
		if limit, free, err = c.Budget(s.used); err != nil {
			return err
		}
	}
	if have := room(); have < need {
		return &CacheCapacityError{Required: need, Available: max(0, have), Limit: limit}
	}
	_, reservation := c.entryNames(ref.SHA256)
	partial, err := os.OpenFile(filepath.Join(c.Dir, ref.SHA256+".partial"), os.O_CREATE|os.O_RDONLY|syscall.O_NOFOLLOW, 0600)
	if err == nil {
		err = partial.Close()
	}
	if err == nil {
		err = os.WriteFile(reservation, []byte(strconv.FormatInt(ref.SizeBytes, 10)), 0600)
	}
	return err
}

// reservationOf reads the size another download committed. A reservation
// whose entry lock is free outlived its download, and is removed.
func (c Cache) reservationOf(ctx context.Context, digest string) (int64, bool, error) {
	entryLock, reservation := c.entryNames(digest)
	data, err := os.ReadFile(reservation)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			err = nil
		}
		return 0, false, err
	}
	release, err := c.lock(ctx, entryLock, syscall.LOCK_EX, false)
	switch {
	case err != nil:
		return 0, false, err
	case release != nil:
		defer release()
		return 0, false, os.Remove(reservation)
	}
	committed, err := strconv.ParseInt(string(data), 10, 64)
	if err != nil || committed < 0 {
		return 0, false, ErrIntegrity
	}
	return committed, true, nil
}

// evict removes an entry nobody else is staging. The digest being admitted
// is already held by the caller.
func (c Cache) evict(ctx context.Context, held string, entry cacheEntry) (bool, error) {
	if entry.digest != held {
		entryLock, _ := c.entryNames(entry.digest)
		release, err := c.lock(ctx, entryLock, syscall.LOCK_EX, false)
		if release == nil {
			return false, err
		}
		defer release()
	}
	err := os.Remove(filepath.Join(c.Dir, entry.name))
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	return err == nil, err
}
