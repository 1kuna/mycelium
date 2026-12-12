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
func (c *Cache) HoldRecovered(step *contract.Custody, publicKeys ...string) func() {
	// Take the same recipe lock used by live installers. Private attempt
	// directories have no shared key and are protected by the worker.
	var unlock func()
	if step != nil {
		root := step.Dirs.Root
		key := filepath.Base(root)
		for _, cache := range []*Cache{c, c.public, c.project} {
			if cache != nil && (root == cache.envDir(key) || root == filepath.Join(cache.root, publicBuilds, key)) {
				unlock, _ = cache.tryLockKey(key)
				break
			}
		}
	}
	c.mu.Lock()
	c.recovered++
	c.mu.Unlock()
	if c.public != nil {
		c.public.mu.Lock()
		for _, key := range publicKeys {
			c.public.inUse[key]++
		}
		c.public.mu.Unlock()
	}
	if c.project != nil {
		c.project.mu.Lock()
		for _, key := range publicKeys {
			c.project.inUse[key]++
		}
		c.project.mu.Unlock()
	}
	return func() {
		if unlock != nil {
			unlock()
		}
		if c.public != nil {
			c.public.Release(publicKeys...)
		}
		if c.project != nil {
			c.project.Release(publicKeys...)
		}
		c.mu.Lock()
		c.recovered--
		c.mu.Unlock()
	}
}

// PruneRetired removes builds the current cache can never reuse. It also
// checks Python caches published by workers that resumed partial installs.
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

// A retired build step can outlive its worker. Read only its custody
// record, and keep it if the runtime cannot prove the tree empty.
func (c *Cache) buildInactive(dir string) bool {
	inspect, _ := c.run.(interface{ Exited(contract.Custody) bool })
	if inspect == nil {
		return stepExited(dir, nil)
	}
	return stepExited(dir, inspect.Exited)
}

func stepExited(dir string, inspect func(contract.Custody) bool) bool {
	b, err := os.ReadFile(filepath.Join(dir, stepFile))
	if errors.Is(err, fs.ErrNotExist) {
		return true
	}
	var custody contract.Custody
	if err != nil || json.Unmarshal(b, &custody) != nil || custody.Dirs.Root != dir {
		return false
	}
	return inspect != nil && inspect(custody)
}

// PreparationExited verifies that a preparation step can no longer use its directory.
func PreparationExited(root string, run interface{ Exited(contract.Custody) bool }) bool {
	return stepExited(root, run.Exited)
}

// FinishRecoveredPreparation forgets the receipt only after exact exit.
// That lets directory cleanup resume across another restart.
func FinishRecoveredPreparation(root string, run contract.Runner) error {
	if !stepExited(root, func(c contract.Custody) bool {
		if replay, ok := run.(interface{ RecoveredPreparationExited(contract.Custody) bool }); ok {
			return replay.RecoveredPreparationExited(c)
		}
		check, ok := run.(interface{ Exited(contract.Custody) bool })
		return ok && check.Exited(c)
	}) {
		return errors.New("preparation tree may still be running")
	}
	err := os.Remove(filepath.Join(root, stepFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}
