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
func (c *Cache) HoldRecovered(publicKeys ...string) func() {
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
	return stepExited(dir, inspect)
}

func stepExited(dir string, inspect interface{ Exited(contract.Custody) bool }) bool {
	b, err := os.ReadFile(filepath.Join(dir, stepFile))
	if errors.Is(err, fs.ErrNotExist) {
		return true
	}
	var custody contract.Custody
	if err != nil || json.Unmarshal(b, &custody) != nil || custody.Dirs.Root != dir {
		return false
	}
	return inspect != nil && inspect.Exited(custody)
}

// QualificationExited uses the runtime's read-only exit proof. The worker
// keeps the check directory until the supervised tree can no longer use it.
func QualificationExited(root string, run interface{ Exited(contract.Custody) bool }) bool {
	return stepExited(root, run)
}

// FinishRecoveredQualification forgets the receipt only after exact exit.
// That lets directory cleanup resume across another restart.
func FinishRecoveredQualification(root string, run contract.Runner) error {
	c := Cache{run: run}
	if !c.buildInactive(root) {
		return errors.New("qualification tree may still be running")
	}
	err := os.Remove(filepath.Join(root, stepFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}
