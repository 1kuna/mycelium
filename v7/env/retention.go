package env

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/contract"
)

func (c *Cache) publishedEnvironments() ([]string, error) {
	var published []string
	for _, cache := range []*Cache{c, c.public} {
		entries, err := os.ReadDir(filepath.Join(cache.root, envsDir))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
				continue
			}
			dir := cache.envDir(entry.Name())
			if m, err := readMarker(dir); err == nil && m.Key == entry.Name() {
				published = append(published, dir)
			}
		}
	}
	return published, nil
}

// HoldRecovered protects all legacy environments and the recorded images
// until an attempt recovered without a complete list of its keys releases.
func (c *Cache) HoldRecovered(publicKeys ...string) func() {
	return c.HoldRecoveredKeys(nil, publicKeys...)
}

// HoldRecoveredKeys restores attempt holds before the sweep starts. The
// recorded image and view keys belong to the public or project cache.
func (c *Cache) HoldRecoveredKeys(keys []string, publicKeys ...string) func() {
	for _, cache := range []*Cache{c, c.public, c.project} {
		if cache == nil {
			continue
		}
		cache.mu.Lock()
		for _, key := range keys {
			cache.inUse[key]++
		}
		if cache != c {
			for _, key := range publicKeys {
				cache.inUse[key]++
			}
		} else if keys == nil {
			cache.recovered++
		}
		cache.mu.Unlock()
	}
	return func() {
		c.Release(keys...)
		if c.public != nil {
			c.public.Release(publicKeys...)
		}
		if c.project != nil {
			c.project.Release(publicKeys...)
		}
		if keys == nil {
			c.mu.Lock()
			c.recovered--
			c.notifyUsersChanged()
			c.mu.Unlock()
		}
	}
}

// PruneRetired removes builds and partial downloads the current cache can
// never reuse. It also checks Python caches published by workers that
// resumed partial installs.
func (c *Cache) PruneRetired(ctx context.Context) error {
	checked := c.checkCachedEnvironments(ctx, log.Writer())
	if protection, ok := c.run.(interface {
		MigrateEnvironmentCache(context.Context, func() ([]string, error)) error
	}); ok && c.public != nil {
		// Maintenance starts after custody is rebound. An old installer
		// can still change the cache, so retry a failed pass here while
		// the worker continues checking in and uses Seatbelt for new jobs.
		checked = errors.Join(checked, protection.MigrateEnvironmentCache(ctx, c.publishedEnvironments))
	}
	c.mu.Lock()
	held := c.recovered > 0
	c.mu.Unlock()
	if held {
		return checked
	}
	checked = errors.Join(checked, c.removePartialDownloads(ctx))
	root := filepath.Join(c.root, retiredEnvsDir)
	entries, err := os.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return checked
	}
	if err != nil {
		return errors.Join(checked, err)
	}
	failed := checked
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := e.Name()
		key := strings.TrimPrefix(name, ".build-")
		if !e.IsDir() || len(key) != 64 {
			continue
		}
		if _, err := hex.DecodeString(key); err != nil {
			continue
		}
		dir := filepath.Join(root, name)
		if c.buildInactive(dir) {
			failed = errors.Join(failed, os.RemoveAll(dir))
		}
	}
	return failed
}

// TrimIdlePackages retires auxiliary data from before the host stopped
// retaining environments. A managed interpreter may still be the target
// of a venv symlink. Wait for every referencing environment and reader.
func (c *Cache) TrimIdlePackages(ctx context.Context) error {
	if !c.packages.TryLock() {
		return nil
	}
	defer c.packages.Unlock()
	var failed error
	for _, cache := range []*Cache{c, c.public, c.project} {
		if cache == nil {
			continue
		}
		cache.mu.Lock()
		held := cache.recovered > 0 || len(cache.inUse) != 0
		cache.mu.Unlock()
		if held {
			return nil
		}
		for _, dir := range []string{envsDir, retiredEnvsDir} {
			root := filepath.Join(cache.root, dir)
			entries, err := os.ReadDir(root)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			for _, e := range entries {
				if err := ctx.Err(); err != nil {
					return err
				}
				if !strings.HasPrefix(e.Name(), ".evict-") {
					return nil
				}
				// A previous eviction was interrupted after its rename.
				failed = errors.Join(failed, os.RemoveAll(filepath.Join(root, e.Name())))
			}
		}
	}
	for _, name := range append([]string{pythonDir, "ext"}, packageDownloads...) {
		if err := ctx.Err(); err != nil {
			return err
		}
		failed = errors.Join(failed, os.RemoveAll(filepath.Join(c.root, name)))
	}
	return failed
}

// A retired build step can outlive its worker. Read only its custody
// record, and keep it if the runtime cannot prove the tree empty.
func (c *Cache) buildInactive(dir string) bool {
	inspect, _ := c.run.(interface{ Exited(contract.Custody) bool })
	return stepExited(dir, inspect)
}

var errEmptyBuildCustody = errors.New("environment build custody is empty")

func readBuildCustody(dir string) (contract.Custody, error) {
	var custody contract.Custody
	b, err := os.ReadFile(filepath.Join(dir, stepFile))
	if err == nil && len(b) == 0 {
		return custody, errEmptyBuildCustody
	}
	if err == nil && (json.Unmarshal(b, &custody) != nil || custody.Dirs.Root != dir) {
		err = errors.New("environment build custody is unreadable or names another directory")
	}
	return custody, err
}

func stepExited(dir string, inspect interface{ Exited(contract.Custody) bool }) bool {
	custody, err := readBuildCustody(dir)
	return errors.Is(err, fs.ErrNotExist) || err == nil && inspect != nil && inspect.Exited(custody)
}

// PreparationExited verifies that a preparation step can no longer use its directory.
func PreparationExited(root string, run interface{ Exited(contract.Custody) bool }) bool {
	return stepExited(root, run)
}

func (c *Cache) priorBootExit(ctx context.Context, root string, err error) bool {
	if !errors.Is(err, errEmptyBuildCustody) || c.replayGrant.IsZero() {
		return false
	}
	proof, ok := c.run.(interface {
		PriorBootBuildExited(context.Context, string, time.Time) bool
	})
	return ok && proof.PriorBootBuildExited(ctx, filepath.Join(root, stepFile), c.replayGrant)
}

// FinishRecoveredPreparation forgets the receipt only after exact exit.
// That lets directory cleanup resume across another restart.
func FinishRecoveredPreparation(ctx context.Context, root string, run contract.Runner, grant time.Time) error {
	c := Cache{run: run, replayGrant: grant}
	custody, err := readBuildCustody(root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	inspect, ok := run.(interface{ Exited(contract.Custody) bool })
	if !c.priorBootExit(ctx, root, err) && (err != nil || !ok || !inspect.Exited(custody)) {
		return errors.New("preparation tree may still be running")
	}
	err = os.Remove(filepath.Join(root, stepFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}
