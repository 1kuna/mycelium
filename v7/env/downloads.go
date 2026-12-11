package env

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

const (
	uvDownloadsKey              = "downloads/uv"
	publicUVDownloadsKey        = "downloads/public-uv-wheels"
	retiredPublicUVDownloadsKey = "downloads/public-uv"
)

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
	for _, entry := range entries {
		if uvDownloadData(entry) {
			return contract.CacheEntry{Key: key, Volume: dir, LastUsed: info.ModTime()}, true
		}
	}
	return contract.CacheEntry{}, false
}

func uvDownloadData(entry fs.DirEntry) bool {
	switch entry.Name() {
	case ".lock", ".gitignore", "CACHEDIR.TAG":
		return false
	default:
		return true
	}
}

// uv takes a shared flock while it uses the cache. Skip a busy cache and
// leave the lock inode in place so future uv processes synchronize with us.
func (c *Cache) removeUVDownloads(ctx context.Context, key string) error {
	dir := filepath.Join(c.root, key)
	lock, err := os.OpenFile(filepath.Join(dir, ".lock"), os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := localfs.TryLock(lock); err != nil {
		return fmt.Errorf("lock uv download cache: %w", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var failures error
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return errors.Join(failures, err)
		}
		if uvDownloadData(entry) {
			failures = errors.Join(failures, os.RemoveAll(filepath.Join(dir, entry.Name())))
		}
	}
	return failures
}
