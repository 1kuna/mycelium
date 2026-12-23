package env

import (
	"context"
	"errors"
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

// FindImage finds a built environment under its key without reading its
// files. It returns fs.ErrNotExist when this release would build it.
func FindImage(root string, r contract.EnvironmentRecipe) (dir string, bytes uint64, err error) {
	dir, m, err := findImage(root, r)
	return dir, m.Bytes, err
}

func findImage(root string, r contract.EnvironmentRecipe) (string, marker, error) {
	for _, parent := range append(EnvironmentEntryParents(root), filepath.Join(ProjectWheelCache(root), envsDir)) {
		dir := filepath.Join(parent, r.Key)
		if m, err := readMarker(dir); err == nil && m.matches(r) {
			return dir, m, nil
		}
	}
	return "", marker{}, fs.ErrNotExist
}

// CheckImage is FindImage that also compares every file of a Python image
// with what its build published.
func CheckImage(ctx context.Context, root string, r contract.EnvironmentRecipe) (dir string, bytes uint64, err error) {
	dir, m, err := findImage(root, r)
	if err == nil && r.IsolatedImage() {
		err = checkImageTree(ctx, dir, m)
	}
	return dir, m.Bytes, err
}

// DamagedImage reports an image whose files changed since it was built.
func DamagedImage(err error) bool { return errors.Is(err, errDamagedImage) }

// claimPrepared takes the images prepared for this release from any other
// process. AdoptPrepared moves them into the cache.
func (c *Cache) claimPrepared(ctx context.Context) {
	from := PreparedRoot(c.root)
	if !exists(from) {
		return
	}
	lock, err := LockPrepared(c.root)
	if err != nil {
		log.Printf("worker: prepared environments left in place: %v", err)
		return
	}
	prepared := newCacheAt(from, nil, c.run, c.clock)
	prepared.public = newCacheAt(filepath.Join(from, publicCacheDir), nil, c.run, c.clock)
	prepared.project = newCacheAt(ProjectWheelCache(from), nil, c.run, c.clock)
	// A preparation that was killed can leave a volume mounted here.
	if err := prepared.RecoverBuilds(ctx); err != nil {
		log.Printf("worker: prepared environments left in place: %v", errors.Join(err, lock.Close()))
		return
	}
	c.preparedLock, c.public.prepared, c.project.prepared = lock, prepared.public, prepared.project
}

// AdoptPrepared moves every image claimed at startup into the cache. Reading
// them can take minutes, so the worker already takes other work, and a launch
// that needs one of them adopts it first. A failure costs a rebuild.
func (c *Cache) AdoptPrepared(ctx context.Context) {
	if c.preparedLock == nil {
		return
	}
	defer c.preparedLock.Close()
	err := errors.Join(c.public.adoptAll(ctx), c.project.adoptAll(ctx))
	if err == nil {
		err = os.RemoveAll(PreparedRoot(c.root))
	}
	if err != nil {
		log.Printf("worker: prepared environments left in place: %v", err)
	}
}

func (c *Cache) adoptAll(ctx context.Context) error {
	entries, err := os.ReadDir(filepath.Join(c.prepared.root, envsDir))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	var failures error
	for _, entry := range entries {
		unlock, err := c.lockKeyContext(ctx, entry.Name())
		if err != nil {
			return errors.Join(failures, err)
		}
		failures = errors.Join(failures, c.adopt(ctx, entry.Name()))
		unlock()
	}
	return failures
}

// adopt moves one prepared image into the cache if this release can use it.
// Both are on one volume, so it is a rename. It requires the key lock.
func (c *Cache) adopt(ctx context.Context, key string) error {
	if c.prepared == nil {
		return nil
	}
	src, dst := c.prepared.envDir(key), c.envDir(key)
	m, err := readMarker(src)
	if err != nil || m.Key != key || !m.IsolatedBuild || !m.currentBuild() {
		return nil
	}
	if err := checkImageTree(ctx, src, m); DamagedImage(err) {
		log.Printf("worker: prepared environment %s dropped: %v", short(key), err)
		return os.RemoveAll(src)
	} else if err != nil {
		return err
	}
	if old, err := readMarker(dst); err == nil && old.Key == key && old.currentBuild() {
		if err := checkImageTree(ctx, dst, old); err == nil || !DamagedImage(err) {
			return err
		}
	}
	if exists(dst) {
		if err := c.removeEnvironment(key); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return err
	}
	if err := setImageHome(src, dst); err != nil {
		return err
	}
	if err := c.publishEnvironment(ctx, src, func() error { return os.Rename(src, dst) }); err != nil {
		return err
	}
	log.Printf("worker: environment %s was prepared before this release", short(key))
	return c.recordBytes(key, c.prepared.measuredBytes(key))
}
