package files

import (
	"context"
	"errors"
	"sort"
	"sync"

	"mycelium/v7/contract"
)

// sweeper is the one disk sweep per machine (MY-58). The floor is the only
// fixed disk number: every cache and store shares the room above it, none
// has a size of its own, and any of them that needs room asks here.
type sweeper struct {
	pass   sync.Mutex // one pass at a time
	mu     sync.RWMutex
	owners []contract.Evictable
	needed map[string]string // current keys protected by the queue
	disk   func(string) (free, total uint64, err error)
}

// NewSweeper returns the machine's sweep. It decides by need and recency,
// never by elapsed time, so it reads no clock.
func NewSweeper() contract.Sweeper {
	return &sweeper{disk: usage}
}

// SetNeeded publishes the latest cache keys protected by the queue.
func (s *sweeper) SetNeeded(needed map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.needed = needed
}

func (s *sweeper) Register(e contract.Evictable) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.owners = append(s.owners, e)
}

// ErrNoRoom: the demand doesn't fit above the floor even after every
// rebuildable entry nobody is using went.
var ErrNoRoom = errors.New("not enough disk above the floor")

// Need frees idle entries on volume until bytes fit above its floor.
// Running, queued and registered extension references are protected.
// Bytes 0 restores the floor.
func (s *sweeper) Need(ctx context.Context, volume string, bytes uint64) error {
	return s.sweep(ctx, volume, func(free, total uint64) bool {
		floor := Floor(total)
		return free >= floor && free-floor >= bytes
	}, true)
}

// Trim is best effort. Only foreground writes are refused for lack of room.
func (s *sweeper) Trim(ctx context.Context, volume string, all bool) error {
	return s.sweep(ctx, volume, func(free, total uint64) bool {
		return !all && free >= max(Floor(total), min(total/5, 150*gib))
	}, false)
}

func (s *sweeper) sweep(ctx context.Context, volume string, enough func(free, total uint64) bool, required bool) error {
	path := existing(volume)
	fits := func() (bool, error) {
		free, total, err := s.disk(path)
		return enough(free, total), err
	}
	// A foreground stage that already fits needn't wait for background unlinks.
	if ok, err := fits(); err != nil || ok {
		return err
	}
	s.pass.Lock()
	defer s.pass.Unlock()
	s.mu.RLock()
	owners, needed := s.owners, s.needed
	s.mu.RUnlock()
	if ok, err := fits(); err != nil || ok {
		return err
	}
	dev, err := device(path)
	if err != nil {
		return err
	}
	type candidate struct {
		owner contract.Evictable
		entry contract.CacheEntry
		tier  int
	}
	var all []candidate
	devices := map[string]uint64{}
	for _, owner := range owners {
		for _, e := range owner.Entries() {
			if e.InUse || protectedEntry(needed, e) {
				continue
			}
			d, ok := devices[e.Volume]
			if !ok {
				if d, err = device(e.Volume); err != nil {
					continue
				}
				devices[e.Volume] = d
			}
			if d == dev {
				tier := 0
				if e.Failure {
					tier = 1
				}
				all = append(all, candidate{owner, e, tier})
			}
		}
	}
	sort.SliceStable(all, func(i, j int) bool {
		a, b := all[i], all[j]
		if a.tier != b.tier {
			return a.tier < b.tier
		}
		if !a.entry.LastUsed.Equal(b.entry.LastUsed) {
			return a.entry.LastUsed.Before(b.entry.LastUsed)
		}
		return a.entry.Key < b.entry.Key
	})
	var failed []error
	for _, c := range all {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.mu.RLock()
		held := protectedEntry(s.needed, c.entry)
		s.mu.RUnlock()
		if held {
			continue
		}
		if err := c.owner.Remove(ctx, c.entry.Key); err != nil {
			failed = append(failed, err)
			continue
		}
		if ok, err := fits(); err != nil || ok {
			return err
		}
	}
	if required {
		return fail("disk", "storage_full", "", errors.Join(append(failed, ErrNoRoom)...))
	}
	return errors.Join(failed...)
}

func protectedEntry(needed map[string]string, e contract.CacheEntry) bool {
	_, exact := needed[e.Key]
	_, registered := needed[e.ProtectionKey]
	return exact || e.ProtectionKey != "" && registered
}
