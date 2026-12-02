package myce

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type environmentEntry struct {
	Key string
	Age time.Duration
}

// Admission and the disk sweep enumerate ready prefixes oldest first and use
// evict's lock/age recheck before retiring anything.
func (c *EnvironmentCache) evictionCandidates(exclude string) ([]environmentEntry, error) {
	entries, err := os.ReadDir(c.Root)
	if err != nil {
		return nil, err
	}
	out := []environmentEntry{}
	for _, d := range entries {
		key := d.Name()
		if !d.IsDir() || key == exclude || (FileRef{SHA256: key}).Validate() != nil {
			continue
		}
		st, err := os.Stat(filepath.Join(c.Root, key, "ready.json"))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, environmentEntry{Key: key, Age: c.Clock.Now().Sub(st.ModTime())})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Age > out[j].Age })
	return out, nil
}

// evictWithMode runs under admission or the sweep. The optional check is
// called with exclusive use and build locks held, immediately before
// retirement. It must fail closed if reference state cannot be read.
// Filesystem work never holds the queue mutex.
func (c *EnvironmentCache) evictWithMode(key, reason string, mode diskCacheEviction, check func() (bool, error)) (bool, error) {
	use, err := mode.lock(c, key+".use")
	if err != nil || use == nil {
		return false, err
	}
	defer use()
	build, err := mode.lock(c, key+".build")
	if err != nil || build == nil {
		return false, err
	}
	defer build()
	path := filepath.Join(c.Root, key)
	if mode == pressureEviction && c.recent(path) {
		return false, nil
	}
	if check != nil {
		allowed, err := check()
		if err != nil || !allowed {
			return false, err
		}
	}
	if mode == budgetEviction {
		if pinned, err := sharedInputPinned(c.Root, key); err != nil || pinned {
			return false, err
		}
		// Retire the ready marker atomically while both locks are held. A
		// failed purge leaves the prefix out of the ready cache.
		if err := checkOwnedTreeMounts(path); err != nil {
			return false, err
		}
		retired, err := c.retire(path)
		if err != nil {
			return false, err
		}
		if retired == "" {
			return false, nil
		}
		log.Printf("environment eviction key=%s reason=%s", key, reason)
		return true, removeOwnedTreeBelow(c.Root, retired)
	}
	if err = c.trash(path); err != nil {
		return false, err
	}
	log.Printf("environment eviction key=%s reason=%s", key, reason)
	return true, nil
}

// environmentReferenced reads only queue metadata. Conservatively protect all
// platform variants, sidecars, retained attempt custody and preparation offers.
func (q *Queue) environmentReferenced(ctx context.Context, key string) bool {
	unlock := requestReadLock(ctx, &q.mu)
	defer unlock()
	for _, slot := range q.s.ModelSlots {
		if slot.EnvironmentRecipe != nil && slot.EnvironmentRecipe.Key == key {
			return true
		}
	}
	for _, call := range q.calls {
		if model, ok := q.model(call.Model); ok {
			for _, recipe := range q.environments.Environments[model.Environment] {
				if recipe.Key == key {
					return true
				}
			}
		}
	}
	held := map[string]bool{}
	for _, r := range q.s.HostReleases {
		held[r.Job] = true
	}
	for _, p := range q.s.PreparationPlans {
		if p.Kind == "environment" && p.Key == key {
			return true
		}
		held[p.Demand] = true
	}
	for _, j := range q.s.Jobs {
		if !mutableJob(j) && !held[j.ID] {
			continue
		}
		if j.Spec.Environment.Key() == key {
			return true
		}
		if j.CommandDiscovery != nil {
			for _, target := range j.CommandDiscovery.Targets {
				m := &Machine{GPU: target.Platform, CapabilityProfile: &CapabilityProfile{OS: target.OS, Arch: target.Arch}}
				for _, r := range commandEnvironmentRecipes(j, m) {
					if r.Key == key {
						return true
					}
				}
			}
		}
		for _, r := range j.EnvironmentRecipes {
			if r.Key == key {
				return true
			}
		}
		for _, recipes := range j.SidecarEnvironmentRecipes {
			for _, r := range recipes {
				if r.Key == key {
					return true
				}
			}
		}
		for _, e := range j.Extensions {
			// Setup/assets have their own prepared prefix in this same cache.
			// Derive its key from inventory only, without running the planner.
			for _, m := range q.s.Machines {
				if extensionPreparationKey(e, m) == key || extensionPreparationKey(e, cpuMachineView(m)) == key {
					return true
				}
				for _, d := range m.Devices {
					target := d.machine(*m)
					if extensionPreparationKey(e, &target) == key {
						return true
					}
				}
			}
			for _, v := range e.Variants {
				for _, r := range v.Environments {
					if r.Key == key {
						return true
					}
				}
			}
		}
	}
	return false
}
