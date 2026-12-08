package myce

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"syscall"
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

// evict runs under the sweep or a writer's admission. The check is called
// with exclusive use and build locks held, immediately before retirement. It
// must fail closed if reference state cannot be read. A durable attempt pin
// keeps the prefix too. Filesystem work never holds the queue mutex.
func (c *EnvironmentCache) evict(key string, check func() (bool, error)) (bool, error) {
	use, err := cacheLock(c, key+".use", syscall.LOCK_EX)
	if err != nil || use == nil {
		return false, err
	}
	defer use()
	build, err := cacheLock(c, key+".build", syscall.LOCK_EX)
	if err != nil || build == nil {
		return false, err
	}
	defer build()
	allowed, err := check()
	if err != nil || !allowed {
		return false, err
	}
	if pinned, err := sharedInputPinned(c.Root, key); err != nil || pinned {
		return false, err
	}
	if err = c.trash(filepath.Join(c.Root, key)); err != nil {
		return false, err
	}
	log.Printf("environment eviction key=%s reason=disk_demand", key)
	return true, nil
}

// environmentUse is cacheEntryUse for one prepared prefix. Every platform
// variant, sidecar and extension setup prefix a job could use counts, derived
// from inventory only, without running the planner.
func (q *Queue) environmentUse(ctx context.Context, key string) cacheReferenceResponse {
	extension := func(e Extension) bool {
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
		return false
	}
	return q.cacheEntryUse(ctx, key, func(j *Job) bool {
		if j.Spec.Environment.Key() == key {
			return true
		}
		for _, r := range j.EnvironmentRecipes {
			if r.Key == key {
				return true
			}
		}
		return slices.ContainsFunc(j.Extensions, extension)
	}, extension)
}
