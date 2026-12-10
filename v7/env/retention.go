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
	return func() {
		if c.public != nil {
			c.public.Release(publicKeys...)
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
	b, err := os.ReadFile(filepath.Join(dir, stepFile))
	if errors.Is(err, fs.ErrNotExist) {
		return true
	}
	var custody contract.Custody
	if err != nil || json.Unmarshal(b, &custody) != nil || custody.Dirs.Root != dir {
		return false
	}
	inspect, ok := c.run.(interface{ Exited(contract.Custody) bool })
	return ok && inspect.Exited(custody)
}
