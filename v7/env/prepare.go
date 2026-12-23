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

// uncheckedDir, in a prepared cache, names the images whose files the worker
// that took them over has not read yet.
const uncheckedDir = "unchecked"

// NewPrepared opens the cache that builds beside the worker's own at root.
func NewPrepared(root string, sweep contract.Sweeper, run contract.Runner) contract.Environments {
	c := NewWithProjectWheels(PreparedRoot(root), sweep, run, nil, nil).(*Cache)
	c.public.finalRoot, c.project.finalRoot = filepath.Join(root, publicCacheDir), ProjectWheelCache(root)
	return c
}

// finalDir is where the worker uses the image that this cache builds.
func (c *Cache) finalDir(key string) string {
	if c.finalRoot != "" {
		return filepath.Join(c.finalRoot, envsDir, key)
	}
	return c.envDir(key)
}

// PreparedUnchecked reports whether the worker at root is still reading
// images it took over.
func PreparedUnchecked(root string) bool {
	from := PreparedRoot(root)
	for _, dir := range []string{filepath.Join(from, publicCacheDir), ProjectWheelCache(from)} {
		if entries, _ := os.ReadDir(filepath.Join(dir, uncheckedDir)); len(entries) > 0 {
			return true
		}
	}
	return false
}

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

// AdoptPrepared moves every image claimed at startup into the cache, before
// the worker's first check-in and after it holds what surviving jobs use.
// Each is a rename, because its build already gave it its final home and
// permissions. The preparation read every file right before the release took
// over, so launches use the images at once. The returned function reads them
// again, which can take minutes, and drops a damaged one.
func (c *Cache) AdoptPrepared() (check func(context.Context)) {
	if c.preparedLock == nil {
		return func(context.Context) {}
	}
	public, publicErr := c.public.adoptAll()
	project, projectErr := c.project.adoptAll()
	return func(ctx context.Context) {
		defer c.preparedLock.Close()
		defer public.unlock()
		defer project.unlock()
		err := errors.Join(publicErr, projectErr, c.public.checkAdopted(ctx, public), c.project.checkAdopted(ctx, project))
		err = errors.Join(err, c.public.replaceHeld(ctx, public), c.project.replaceHeld(ctx, project))
		if err == nil {
			err = os.RemoveAll(PreparedRoot(c.root))
		}
		if err != nil {
			log.Printf("worker: prepared environments left in place: %v", err)
		}
	}
}

// heldImages are damaged images that running jobs still use. Their key locks
// stay taken, so a new launch waits for the replacement.
type heldImages map[string]func()

func (h heldImages) unlock() {
	for key, unlock := range h {
		unlock()
		delete(h, key)
	}
}

func (c *Cache) adoptAll() (heldImages, error) {
	held := heldImages{}
	entries, err := os.ReadDir(filepath.Join(c.prepared.root, envsDir))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return held, err
	}
	var failures error
	for _, entry := range entries {
		key := entry.Name()
		if m, err := readMarker(c.prepared.envDir(key)); err != nil || m.Key != key || !m.IsolatedBuild || !m.currentBuild() {
			continue
		}
		unlock := c.lockKey(key)
		if err := c.retire(key); err != nil {
			// The preparation found this copy damaged or it would have kept
			// it. The job that holds it goes on, and no other one starts.
			log.Printf("worker: prepared environment %s waits for a running job: %v", short(key), err)
			held[key] = unlock
			continue
		}
		failures = errors.Join(failures, c.adopt(key))
		unlock()
	}
	return held, failures
}

// retire removes the cached image. When a job still uses it, removing only
// its marker keeps new launches away and reports why. It requires the key lock.
func (c *Cache) retire(key string) error {
	if !exists(c.envDir(key)) {
		return nil
	}
	err := c.removeEnvironment(key)
	if err != nil {
		if markerErr := os.Remove(filepath.Join(c.envDir(key), markerFile)); !errors.Is(markerErr, fs.ErrNotExist) {
			err = errors.Join(err, markerErr)
		}
	}
	return err
}

// adopt requires the key lock and an empty destination.
func (c *Cache) adopt(key string) error {
	unchecked := filepath.Join(c.prepared.root, uncheckedDir)
	if err := errors.Join(os.MkdirAll(unchecked, 0700), os.MkdirAll(filepath.Join(c.root, envsDir), 0700)); err != nil {
		return err
	}
	// Written first, so a restart before the check repeats it.
	if err := os.WriteFile(filepath.Join(unchecked, key), nil, 0600); err != nil {
		return err
	}
	if err := os.Rename(c.prepared.envDir(key), c.envDir(key)); err != nil {
		return err
	}
	log.Printf("worker: environment %s was prepared before this release", short(key))
	return c.recordBytes(key, c.prepared.measuredBytes(key))
}

func (c *Cache) checkAdopted(ctx context.Context, held heldImages) error {
	unchecked := filepath.Join(c.prepared.root, uncheckedDir)
	entries, err := os.ReadDir(unchecked)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		key := entry.Name()
		if err := c.checkOne(ctx, key, held); err != nil {
			return err
		}
		if err := os.Remove(filepath.Join(unchecked, key)); err != nil {
			return err
		}
	}
	return nil
}

// checkOne reads one adopted image. Launches can use it meanwhile. The hold
// keeps it from eviction without taking its key lock.
func (c *Cache) checkOne(ctx context.Context, key string, held heldImages) error {
	c.mu.Lock()
	c.inUse[key]++
	c.mu.Unlock()
	m, err := readMarker(c.envDir(key))
	if err == nil {
		err = checkImageTree(ctx, c.envDir(key), m)
	} else if errors.Is(err, fs.ErrNotExist) {
		err = nil // evicted or retired
	}
	c.mu.Lock()
	c.release(key)
	c.mu.Unlock()
	if err == nil || ctx.Err() != nil {
		return ctx.Err()
	}
	// A file that can't be read is as bad as one that changed.
	log.Printf("worker: environment %s dropped after it was taken over: %v. Jobs that already started from it may be affected", short(key), err)
	unlock, err := c.lockKeyContext(ctx, key)
	if err != nil {
		return err
	}
	if c.retire(key) != nil {
		held[key] = unlock
		return nil
	}
	unlock()
	return nil
}

// replaceHeld finishes each image that running jobs kept, as they end.
func (c *Cache) replaceHeld(ctx context.Context, held heldImages) error {
	for key, unlock := range held {
		c.mu.Lock()
		c.inUse[key]++
		c.mu.Unlock()
		err := c.waitToReplace(ctx, key)
		c.mu.Lock()
		c.release(key)
		c.mu.Unlock()
		if err == nil {
			err = c.retire(key)
		}
		if err == nil && exists(c.prepared.envDir(key)) {
			err = c.adopt(key)
		}
		unlock()
		delete(held, key)
		if err != nil {
			return err
		}
	}
	return c.checkAdopted(ctx, held)
}
