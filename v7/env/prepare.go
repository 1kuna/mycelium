package env

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// PreparedRoot is a second environment cache for the images a new release
// builds while the old worker still runs. The old worker never lists, evicts
// or writes it, and masks it from jobs with the rest of the project cache.
func PreparedRoot(root string) string {
	return filepath.Join(ProjectWheelCache(root), "prepared")
}

// LockPrepared admits one process to PreparedRoot until the file closes.
func LockPrepared(root string) (*os.File, error) {
	if err := os.MkdirAll(ProjectWheelCache(root), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(PreparedRoot(root)+".lock", os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err := localfs.TryLock(f); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// CheckImage finds a built environment under its key and checks every
// installed file of a Python image against the package's own record.
// It returns fs.ErrNotExist when this release would build the environment.
func CheckImage(ctx context.Context, root string, r contract.EnvironmentRecipe) (bytes uint64, err error) {
	for _, parent := range append(EnvironmentEntryParents(root), filepath.Join(ProjectWheelCache(root), envsDir)) {
		dir := filepath.Join(parent, r.Key)
		m, err := readMarker(dir)
		if err != nil || !m.matches(r) {
			continue
		}
		if r.IsolatedImage() {
			if err := checkWheelRecords(ctx, dir, m); err != nil {
				return 0, fmt.Errorf("environment %s: %w", short(r.Key), err)
			}
		}
		return m.Bytes, nil
	}
	return 0, fs.ErrNotExist
}

// adoptPrepared moves the images prepared for this release into the cache.
// Both are on one volume and an image names no path, so each is a rename.
// A failure costs a rebuild, so it never stops the worker.
func (c *Cache) adoptPrepared(ctx context.Context) {
	from := PreparedRoot(c.root)
	if !exists(from) {
		return
	}
	lock, err := LockPrepared(c.root)
	if err != nil {
		log.Printf("worker: prepared environments left in place: %v", err)
		return
	}
	defer lock.Close()
	prepared := newCacheAt(from, nil, c.run, c.clock)
	prepared.public = newCacheAt(filepath.Join(from, publicCacheDir), nil, c.run, c.clock)
	prepared.project = newCacheAt(ProjectWheelCache(from), nil, c.run, c.clock)
	// A preparation that was killed can leave a volume mounted here.
	err = prepared.RecoverBuilds(ctx)
	err = errors.Join(err, c.public.adopt(ctx, prepared.public), c.project.adopt(ctx, prepared.project))
	if err == nil {
		err = os.RemoveAll(from)
	}
	if err != nil {
		log.Printf("worker: prepared environments left in place: %v", err)
	}
}

func (c *Cache) adopt(ctx context.Context, prepared *Cache) error {
	entries, err := os.ReadDir(filepath.Join(prepared.root, envsDir))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	var failures error
	for _, entry := range entries {
		key := entry.Name()
		src, dst := prepared.envDir(key), c.envDir(key)
		m, err := readMarker(src)
		if err != nil || m.Key != key || !m.IsolatedBuild || !m.currentBuild() {
			continue
		}
		if old, err := readMarker(dst); err == nil && old.Key == key && old.currentBuild() {
			continue
		}
		if exists(dst) {
			failures = errors.Join(failures, c.removeEnvironment(key))
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
			return errors.Join(failures, err)
		}
		if err := c.publishEnvironment(ctx, src, func() error { return os.Rename(src, dst) }); err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		failures = errors.Join(failures, c.recordBytes(key, prepared.measuredBytes(key)))
		log.Printf("worker: environment %s was prepared before this release", short(key))
	}
	return failures
}
