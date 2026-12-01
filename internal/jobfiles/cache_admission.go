package jobfiles

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"mycelium/internal/filestore"
)

type CacheCapacityError struct {
	Required, Available, Limit int64
}

func (e *CacheCapacityError) Error() string {
	return fmt.Sprintf("file cache requires %d bytes; %d available (limit %d)", e.Required, e.Available, e.Limit)
}

func (c Cache) entryKey(hash string) string { return c.LockKey + "-" + hash }

func (c Cache) reservation(hash string) string {
	return filepath.Join(c.LockDir, c.entryKey(hash)+".reservation")
}

func (c Cache) withAdmission(ctx context.Context, f func() error) error {
	return c.withMetadata(ctx, c.LockKey+".admission", f)
}

func (c Cache) withMetadata(ctx context.Context, key string, f func() error) error {
	lock, err := c.lock(ctx, key, syscall.LOCK_EX, true)
	if err != nil {
		return err
	}
	defer lock.Close()
	return f()
}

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
		if err == nil {
			return f, nil
		}
		if err != syscall.EWOULDBLOCK && err != syscall.EAGAIN {
			return nil, errors.Join(err, f.Close())
		}
		if !wait {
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

func (c Cache) admit(ctx context.Context, ref Ref) error {
	entries, err := os.ReadDir(c.Dir)
	if err != nil {
		return err
	}
	var used, prefix, held, growth int64
	var candidates []cacheEntry
	for _, entry := range entries {
		name := entry.Name()
		hash, partial := strings.CutSuffix(name, ".partial")
		if (Ref{SHA256: hash}).Validate() != nil {
			continue // State marker or another cache family.
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() > math.MaxInt64-used {
			return filestore.ErrIntegrity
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
					return filestore.ErrIntegrity
				}
				held += size
				growth += max(0, size-info.Size())
				continue
			}
		}
		candidates = append(candidates, cacheEntry{name, hash, info.Size(), info.ModTime()})
	}
	if prefix > ref.SizeBytes {
		return filestore.ErrIntegrity
	}
	need := ref.SizeBytes - prefix
	limit, free, err := c.Budget(used)
	if err != nil {
		return err
	}
	fits := func() bool { return need <= max(0, limit-used)-growth && need <= free-held }
	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		if a.used.Equal(b.used) {
			return a.name < b.name
		}
		return a.used.Before(b.used)
	})
	for _, entry := range candidates {
		if fits() {
			break
		}
		removed, err := c.evict(ctx, ref.SHA256, entry)
		if err != nil {
			return err
		}
		if removed {
			c.count(ctx, "evicted")
			used -= entry.size
			limit, free, err = c.Budget(used)
			if err != nil {
				return err
			}
		}
	}
	if !fits() {
		return &CacheCapacityError{need, max(0, min(max(0, limit-used)-growth, free-held)), limit}
	}
	// Publish the partial and its commitment together under admission.
	partial := filepath.Join(c.Dir, ref.SHA256+".partial")
	f, err := os.OpenFile(partial, os.O_CREATE|os.O_RDONLY|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.WriteFile(c.reservation(ref.SHA256), []byte(strconv.FormatInt(ref.SizeBytes, 10)), 0600)
}

func (c Cache) activeReservation(ctx context.Context, hash string) (int64, bool, error) {
	path := c.reservation(hash)
	data, err := os.ReadFile(path)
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
		return 0, false, os.Remove(path)
	}
	value, err := strconv.ParseInt(string(data), 10, 64)
	if err != nil || value < 0 {
		return 0, false, filestore.ErrIntegrity
	}
	return value, true, nil
}

func (c Cache) evict(ctx context.Context, held string, entry cacheEntry) (bool, error) {
	if entry.hash != held {
		owner, err := c.lock(ctx, c.entryKey(entry.hash), syscall.LOCK_EX, false)
		if err != nil || owner == nil {
			return false, err
		}
		defer owner.Close()
	}
	err := os.Remove(filepath.Join(c.Dir, entry.name))
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	return err == nil, err
}
