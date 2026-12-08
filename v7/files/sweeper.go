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
	mu     sync.Mutex // one pass at a time, so two demands don't count the same free bytes
	owners []contract.Evictable
	needed map[string]string // key -> highest class of queued work needing it
	disk   func(string) (free, total uint64, err error)
}

// NewSweeper returns the machine's sweep. It decides by need and recency,
// never by elapsed time, so it reads no clock.
func NewSweeper() contract.Sweeper {
	return &sweeper{disk: usage}
}

// SetNeeded records, per entry key, the highest class of queued work that
// needs it (CheckinReply.Needed), so the sweep frees production's last.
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

// Need frees rebuildable entries on volume (any path on it) until bytes fit
// above its floor: first entries nobody needs, then retained failure files
// (oldest failure first), then entries queued work needs, production's last.
// An entry a live attempt holds is never removed. The pass stops once the
// demand fits; bytes 0 restores the floor.
func (s *sweeper) Need(ctx context.Context, volume string, bytes uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := existing(volume)
	fits := func() (bool, error) {
		free, total, err := s.disk(path)
		if err != nil {
			return false, err
		}
		floor := Floor(total)
		return free >= floor && free-floor >= bytes, nil
	}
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
	for _, owner := range s.owners {
		for _, e := range owner.Entries() {
			if e.InUse {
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
				all = append(all, candidate{owner, e, tier(e, s.needed[e.Key])})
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
		if err := c.owner.Remove(ctx, c.entry.Key); err != nil {
			failed = append(failed, err)
			continue
		}
		if ok, err := fits(); err != nil || ok {
			return err
		}
	}
	return fail("disk", "storage_full", "", errors.Join(append(failed, ErrNoRoom)...))
}

// tier is the eviction order of the one disk rule.
func tier(e contract.CacheEntry, neededBy string) int {
	switch {
	case e.Failure:
		return 1
	case neededBy == "":
		return 0
	case neededBy == "production":
		return 3
	}
	return 2
}
