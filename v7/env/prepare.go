package env

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sync"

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
	prepared := PreparedRoot(root)
	if err := os.MkdirAll(filepath.Dir(prepared), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(prepared+".lock", os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err := localfs.TryLock(f); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// takeover shares one LockPrepared between everything this worker moves in or
// checks. The key locks protect each image.
type takeover struct {
	root     string
	mu       sync.Mutex
	users    int
	finished bool // delete the prepared images once nobody reads them
	lock     *os.File
}

func (t *takeover) acquire() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.users == 0 {
		lock, err := LockPrepared(t.root)
		if err != nil {
			return err
		}
		t.lock = lock
	}
	t.users++
	return nil
}

func (t *takeover) release(finished bool) (err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.finished = t.finished || finished
	if t.users--; t.users > 0 {
		return nil
	}
	if t.finished {
		err = os.RemoveAll(PreparedRoot(t.root))
		t.finished = false
	}
	return errors.Join(err, t.lock.Close())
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

const (
	// uncheckedDir, in a prepared cache, names the images whose files the
	// worker that took them over has not read yet.
	uncheckedDir = "unchecked"
	// damagedDir, in PreparedRoot, keeps the marker of each worker's image
	// that the preparation found damaged.
	damagedDir = "damaged"
)

// NewPrepared opens the cache that builds beside the worker's own at root.
func NewPrepared(root string, sweep contract.Sweeper, run contract.Runner) contract.Environments {
	c := NewWithProjectWheels(PreparedRoot(root), sweep, run, nil, nil).(*Cache)
	c.public.finalRoot, c.project.finalRoot = filepath.Join(root, publicCacheDir), ProjectWheelCache(root)
	return c
}

// RecordDamaged lets the next worker replace the damaged image at dir.
func RecordDamaged(root, dir string) error {
	marker, err := os.ReadFile(filepath.Join(dir, markerFile))
	if err != nil {
		return err
	}
	damaged := filepath.Join(PreparedRoot(root), damagedDir)
	return errors.Join(os.MkdirAll(damaged, 0700), os.WriteFile(filepath.Join(damaged, filepath.Base(dir)), marker, 0600))
}

// ForgetDamaged drops that record once the worker's copy passes the check.
func ForgetDamaged(root, key string) error {
	err := os.Remove(filepath.Join(PreparedRoot(root), damagedDir, key))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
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

// AdoptPrepared moves the prepared images into the cache, before the worker's
// first check-in and after it holds what surviving jobs use. Each is a rename,
// because its build already gave it its final home and permissions. The
// preparation read every file right before the release took over, so launches
// use the images at once. The returned function reads them again, which can
// take minutes, and drops a damaged one. Nothing here waits for a job.
func (c *Cache) AdoptPrepared(ctx context.Context) (check func(context.Context)) {
	if !exists(PreparedRoot(c.root)) {
		return func(context.Context) {}
	}
	err := c.public.takeover.acquire()
	if err != nil {
		log.Printf("worker: prepared environments left in place: %v", err)
		return func(context.Context) {}
	}
	for _, c := range []*Cache{c.public, c.project} {
		// A preparation that was killed can leave a volume mounted here.
		err = errors.Join(err, c.prepared.recoverWheelBuilds(ctx))
		entries, _ := os.ReadDir(filepath.Join(c.prepared.root, envsDir))
		for _, entry := range entries {
			err = errors.Join(err, c.adopt(entry.Name()))
		}
	}
	return func(ctx context.Context) {
		for _, c := range []*Cache{c.public, c.project} {
			entries, _ := os.ReadDir(filepath.Join(c.prepared.root, uncheckedDir))
			for _, entry := range entries {
				err = errors.Join(err, c.checkAdopted(ctx, entry.Name()))
			}
		}
		if err := errors.Join(err, c.public.takeover.release(err == nil)); err != nil {
			log.Printf("worker: prepared environments left in place: %v", err)
		}
	}
}

func (c *Cache) adopt(key string) error {
	src, dst := c.prepared.envDir(key), c.envDir(key)
	if m, err := readMarker(src); err != nil || m.Key != key || !m.IsolatedBuild || !m.currentBuild() {
		return nil
	}
	defer c.lockKey(key)()
	if m, err := readMarker(dst); err == nil && m.Key == key && m.currentBuild() {
		own, _ := os.ReadFile(filepath.Join(dst, markerFile))
		if damaged, err := os.ReadFile(filepath.Join(filepath.Dir(c.prepared.root), damagedDir, key)); err != nil || !bytes.Equal(own, damaged) {
			return nil // the worker's own copy is good
		}
	}
	if err := c.drop(key); err != nil {
		return err // takeWaiting moves it in after the job
	}
	// Written first, so a restart before the check repeats it.
	unchecked := filepath.Join(c.prepared.root, uncheckedDir)
	if err := errors.Join(os.MkdirAll(unchecked, 0700), os.WriteFile(filepath.Join(unchecked, key), nil, 0600)); err != nil {
		return err
	}
	return c.moveIn(key)
}

// drop removes an image. If a job still uses it, only its marker goes, so
// no launch starts from it. It requires the key lock.
func (c *Cache) drop(key string) error {
	if !exists(c.envDir(key)) {
		return nil
	}
	err := c.removeEnvironment(key)
	if err != nil {
		_ = os.Remove(filepath.Join(c.envDir(key), markerFile))
	}
	return err
}

func (c *Cache) moveIn(key string) error {
	if err := os.MkdirAll(filepath.Join(c.root, envsDir), 0700); err != nil {
		return err
	}
	if err := os.Rename(c.prepared.envDir(key), c.envDir(key)); err != nil {
		return err
	}
	log.Printf("worker: environment %s was prepared before this release", short(key))
	return c.recordBytes(key, c.prepared.measuredBytes(key))
}

// takeWaiting moves in a prepared image that a running job kept out at
// startup, instead of building it. While a preparation holds it, the caller
// must retry later. It requires the key lock and an empty place.
func (c *Cache) takeWaiting(ctx context.Context, r contract.EnvironmentRecipe) (m marker, ok bool, err error) {
	if c.prepared == nil || !exists(filepath.Join(c.prepared.envDir(r.Key), markerFile)) {
		return marker{}, false, nil
	}
	if err := c.takeover.acquire(); localfs.LockBusy(err) {
		return marker{}, false, &contract.CauseError{Cause: contract.Cause{
			Operation: "environment", Class: "host", Code: contract.CauseEnvironmentNotReady, DetailCode: contract.EnvironmentInUse,
			Reason: fmt.Sprintf("waiting for myce prepare, which holds a copy of environment %s", short(r.Key)),
		}, Err: err}
	} else if err != nil {
		return marker{}, false, err
	}
	defer c.takeover.release(false)
	m, err = readMarker(c.prepared.envDir(r.Key))
	if err != nil || !m.matches(r) || !m.IsolatedBuild {
		return marker{}, false, nil
	}
	err = readImageTree(ctx, c.prepared.envDir(r.Key), m)
	if err == nil {
		err = c.moveIn(r.Key)
	}
	if err != nil {
		log.Printf("worker: prepared environment %s not used: %v", short(r.Key), err)
	}
	return m, err == nil, nil
}

// readImageTree is checkImageTree with a second try, because one failed read
// is not damage.
func readImageTree(ctx context.Context, dir string, m marker) error {
	err := checkImageTree(ctx, dir, m)
	if err != nil && !DamagedImage(err) {
		err = checkImageTree(ctx, dir, m)
	}
	return err
}

// checkAdopted reads one image while launches use it. The hold keeps it from
// eviction without taking its key lock.
func (c *Cache) checkAdopted(ctx context.Context, key string) error {
	dir := c.envDir(key)
	c.mu.Lock()
	c.inUse[key]++
	c.mu.Unlock()
	m, err := readMarker(dir)
	if errors.Is(err, fs.ErrNotExist) {
		err = nil // evicted
	} else {
		err = readImageTree(ctx, dir, m)
	}
	c.Release(key)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		log.Printf("worker: environment %s dropped after it was taken over: %v. Jobs that already started from it may be affected", short(key), err)
		unlock, lockErr := c.lockKeyContext(ctx, key)
		if lockErr != nil {
			return lockErr
		}
		_ = c.drop(key) // a job may still use it
		unlock()
	}
	return os.Remove(filepath.Join(c.prepared.root, uncheckedDir, key))
}
