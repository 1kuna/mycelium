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
	"slices"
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

// HoldRecovered protects legacy environments and the recorded public images
// until custody settles. The legacy record lacks a list of individual keys.
// The worker takes these holds before enabling its sweep or accepting grants.
func (c *Cache) HoldRecovered(publicKeys ...string) func() {
	return c.HoldRecoveredEnvironments(nil, publicKeys...)
}

// HoldRecoveredEnvironments restores the keys recorded at launch before the
// worker starts sweeping. Nil keys preserve the legacy ordinary-cache hold.
func (c *Cache) HoldRecoveredEnvironments(keys []string, imageKeys ...string) func() {
	images := append(slices.Clone(keys), imageKeys...)
	ordinary := c.holdRecovered(keys, keys == nil)
	public := c.public.holdRecovered(images, false)
	project := c.project.holdRecovered(images, false)
	return func() {
		project()
		public()
		ordinary()
	}
}

// HoldUnknownEnvironments retains each cache when custody cannot identify
// which environments a live process might still use.
func (c *Cache) HoldUnknownEnvironments() func() {
	ordinary := c.holdRecovered(nil, true)
	public := c.public.holdRecovered(nil, true)
	project := c.project.holdRecovered(nil, true)
	return func() {
		project()
		public()
		ordinary()
	}
}

func (c *Cache) holdRecovered(keys []string, blanket bool) func() {
	if c == nil {
		return func() {}
	}
	c.mu.Lock()
	if blanket {
		c.recovered++
	}
	for _, key := range keys {
		c.inUse[key]++
	}
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if blanket {
			c.recovered--
			c.notifyUsersChanged()
		}
		for _, key := range keys {
			c.release(key)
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
		return errors.Join(checked, c.pruneEvictedDownloads(ctx))
	}
	checked = errors.Join(checked, c.removePartialDownloads(ctx), c.pruneEvictedDownloads(ctx))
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
