package env

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

const (
	uvDownloadsKey              = "downloads/uv"
	publicUVDownloadsKey        = "downloads/public-uv-wheels"
	retiredPublicUVDownloadsKey = "downloads/public-uv"
)

// Pixi and npm copy packages into installed environments too. They lock single
// packages, not the cache, so theirs goes only while nothing is being installed.
var packageDownloads = []string{"downloads/pixi", "downloads/npm"}

// installing reports whether an installer may be using the package caches.
// Unless it does, they stay idle until idle is called.
func (c *Cache) installing() (idle func(), busy bool) {
	if !c.packages.TryLock() {
		return nil, true
	}
	c.mu.Lock()
	held := c.recovered > 0
	c.mu.Unlock()
	// An installer can outlive the worker that started it.
	root := filepath.Join(c.root, envsDir)
	builds, err := os.ReadDir(root)
	if held || err != nil && !errors.Is(err, fs.ErrNotExist) || slices.ContainsFunc(builds, func(entry fs.DirEntry) bool {
		dir := filepath.Join(root, entry.Name())
		if entry.Type()&fs.ModeSymlink != 0 {
			if info, err := os.Stat(dir); err == nil && !info.IsDir() {
				return false
			}
			return !c.buildInactive(dir)
		}
		return entry.IsDir() && !c.buildInactive(dir)
	}) {
		c.packages.Unlock()
		return nil, true
	}
	return c.packages.Unlock, false
}

func (c *Cache) packageDownloads() []contract.CacheEntry {
	if c.public == nil {
		return nil // its builds keep downloads of their own
	}
	idle, busy := c.installing()
	if !busy {
		defer idle()
	}
	var out []contract.CacheEntry
	for _, key := range packageDownloads {
		dir := filepath.Join(c.root, key)
		if info, err := os.Stat(dir); err == nil {
			out = append(out, contract.CacheEntry{Key: key, Volume: dir, LastUsed: info.ModTime(), Bytes: c.downloadBytes(dir, busy), InUse: busy})
		}
	}
	return out
}

func (c *Cache) removePackageDownloads(key string) error {
	idle, busy := c.installing()
	if busy {
		return fmt.Errorf("%s is in use", key)
	}
	// The next install starts a new cache and needn't wait for this one to go.
	trash := filepath.Join(c.root, "downloads", evictedDownloads+rand.Text())
	err := os.Rename(filepath.Join(c.root, key), trash)
	idle()
	if err != nil {
		return err
	}
	return os.RemoveAll(trash)
}

type measuredDownloads struct {
	changed time.Time
	bytes   uint64
}

// downloadBytes measures a cache again only once a package came or went. One
// that is changing keeps its last size.
func (c *Cache) downloadBytes(dir string, busy bool) uint64 {
	if busy {
		last, _ := c.downloadSizes.Load(dir)
		size, _ := last.(measuredDownloads)
		return size.bytes
	}
	info, err := os.Stat(dir)
	if err != nil {
		return 0
	}
	entries, _ := os.ReadDir(dir)
	return c.measureDownloadBytes(dir, info.ModTime(), entries)
}

func (c *Cache) measureDownloadBytes(dir string, changed time.Time, entries []fs.DirEntry) uint64 {
	last, _ := c.downloadSizes.Load(dir)
	size, _ := last.(measuredDownloads)
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		if info, err := entry.Info(); err == nil && info.ModTime().After(changed) {
			changed = info.ModTime()
		}
		children, _ := os.ReadDir(path)
		for _, child := range children {
			if child.IsDir() {
				if info, err := child.Info(); err == nil && info.ModTime().After(changed) {
					changed = info.ModTime()
				}
			}
		}
	}
	if !size.changed.Equal(changed) {
		size = measuredDownloads{changed: changed}
		for _, entry := range entries {
			size.bytes += downloadEntryBytes(filepath.Join(dir, entry.Name()), entry)
		}
		c.downloadSizes.Store(dir, size)
	}
	return size.bytes
}

// uv copies packages into installed environments. Its download cache is
// disposable, while the managed Python installs live in a separate directory.
func (c *Cache) uvDownloads(key string) (contract.CacheEntry, bool) {
	dir := filepath.Join(c.root, key)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return contract.CacheEntry{}, false
	}
	info, err := os.Stat(dir)
	if err != nil {
		return contract.CacheEntry{}, false
	}
	entries = slices.DeleteFunc(entries, func(entry fs.DirEntry) bool { return !uvDownloadData(entry) })
	if len(entries) == 0 {
		return contract.CacheEntry{}, false
	}
	lock, err := lockUVDownloads(dir)
	if err == nil {
		lock.Close()
	}
	return contract.CacheEntry{
		Key: key, Volume: dir, LastUsed: info.ModTime(),
		Bytes: c.measureDownloadBytes(dir, info.ModTime(), entries), InUse: err != nil,
	}, true
}

func uvDownloadData(entry fs.DirEntry) bool {
	switch entry.Name() {
	case ".lock", ".gitignore", "CACHEDIR.TAG":
		return false
	default:
		return !strings.HasPrefix(entry.Name(), evictedDownloads)
	}
}

// uv takes a shared flock while it uses the cache. Skip a busy cache and
// leave the lock inode in place so future uv processes synchronize with us.
func lockUVDownloads(dir string) (*os.File, error) {
	lock, err := os.OpenFile(filepath.Join(dir, ".lock"), os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	if err := localfs.TryLock(lock); err != nil {
		lock.Close()
		return nil, fmt.Errorf("lock uv download cache: %w", err)
	}
	return lock, nil
}

func (c *Cache) removeUVDownloads(ctx context.Context, key string) error {
	detached, err := c.detachUVDownloads(ctx, key)
	err = errors.Join(err, ctx.Err())
	// Once detached, finish unlinking even if this write was cancelled.
	for _, path := range detached {
		err = errors.Join(err, c.removeEvictedDownload(path))
	}
	return err
}

func (c *Cache) detachUVDownloads(ctx context.Context, key string) ([]string, error) {
	dir := filepath.Join(c.root, key)
	lock, err := lockUVDownloads(dir)
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	// uv can trust a cached wheel record even when its unpacked archive
	// is missing. Keep archives intact until all indexes are detached.
	if archive := slices.IndexFunc(entries, func(e fs.DirEntry) bool { return e.Name() == "archive-v0" }); archive >= 0 {
		last := len(entries) - 1
		entries[last], entries[archive] = entries[archive], entries[last]
	}
	var detached []string
	for _, entry := range entries {
		if !uvDownloadData(entry) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return detached, err
		}
		trash := filepath.Join(dir, evictedDownloads+rand.Text())
		if err := os.Rename(filepath.Join(dir, entry.Name()), trash); err != nil {
			return detached, err
		}
		detached = append(detached, trash)
	}
	return detached, nil
}

// uv unpacks each wheel in a .tmpXXXXXX directory at the cache root, then
// renames it into a bucket. Only a uv that was killed leaves one behind.
var uvPartialDownload = regexp.MustCompile(`^\.tmp[A-Za-z0-9]{6}$`)

const evictedDownloads = ".evict-"

// removePartialDownloads deletes what interrupted installs left in the
// shared uv caches and keeps every finished download. The locks cover only
// the renames, so a new install never waits for gigabytes to be deleted.
func (c *Cache) removePartialDownloads(ctx context.Context) error {
	var failures error
	for _, key := range []string{uvDownloadsKey, publicUVDownloadsKey} {
		failures = errors.Join(failures, c.evictPartialDownloads(ctx, key))
	}
	return failures
}

func downloadEntryBytes(path string, entry fs.DirEntry) uint64 {
	if entry.IsDir() {
		return treeBytes(path)
	}
	if info, err := entry.Info(); err == nil && info.Mode().IsRegular() {
		return uint64(info.Size())
	}
	return 0
}

func (c *Cache) evictedDownloadEntries() []contract.CacheEntry {
	var out []contract.CacheEntry
	_ = c.visitEvictedDownloads(func(key, root, path string, d fs.DirEntry) error {
		cached, ok := c.evictedDownloadSizes.Load(path)
		if !ok {
			cached, _ = c.evictedDownloadSizes.LoadOrStore(path, downloadEntryBytes(path, d))
			if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
				c.evictedDownloadSizes.Delete(path)
			}
		}
		out = append(out, contract.CacheEntry{Key: key, Volume: root, Bytes: cached.(uint64), InUse: true})
		return nil
	})
	return out
}

func (c *Cache) removeEvictedDownload(path string) error {
	if err := os.RemoveAll(path); err != nil {
		return err
	}
	c.evictedDownloadSizes.Delete(path)
	return nil
}

// Detached downloads no longer have readers, even during process recovery.
func (c *Cache) pruneEvictedDownloads(ctx context.Context) error {
	return c.visitEvictedDownloads(func(_, _, path string, _ fs.DirEntry) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return c.removeEvictedDownload(path)
	})
}

func (c *Cache) visitEvictedDownloads(visit func(key, root, path string, entry fs.DirEntry) error) error {
	var failures error
	for _, folder := range []string{"downloads", uvDownloadsKey, publicUVDownloadsKey, retiredPublicUVDownloadsKey} {
		root := filepath.Join(c.root, folder)
		entries, err := os.ReadDir(root)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		failures = errors.Join(failures, err)
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), evictedDownloads) {
				key := filepath.Join(folder, entry.Name())
				failures = errors.Join(failures, visit(key, root, filepath.Join(root, entry.Name()), entry))
			}
		}
	}
	return failures
}

func (c *Cache) evictPartialDownloads(ctx context.Context, key string) error {
	// A host's own uv may predate the shared cache lock, so also wait until
	// this worker has no install under way. A later pass retries.
	if !c.packages.TryLock() {
		return nil
	}
	defer c.packages.Unlock()
	dir := filepath.Join(c.root, key)
	lock, err := lockUVDownloads(dir)
	if errors.Is(err, fs.ErrNotExist) || localfs.LockBusy(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer lock.Close()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var trash string
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !entry.IsDir() || !uvPartialDownload.MatchString(entry.Name()) {
			continue
		}
		if trash == "" {
			trash = filepath.Join(c.root, "downloads", evictedDownloads+rand.Text())
			if err := os.Mkdir(trash, 0700); err != nil {
				return err
			}
		}
		if err := os.Rename(filepath.Join(dir, entry.Name()), filepath.Join(trash, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}
