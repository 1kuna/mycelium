package files

import (
	"context"
	"errors"
	"maps"
	"sort"
	"sync"

	"mycelium/v7/contract"
)

// sweeper is the one disk sweep per machine (MY-58). The floor is the only
// fixed disk number: every cache and store shares the room above it, none
// has a size of its own, and any of them that needs room asks here.
type sweeper struct {
	pass     sync.Mutex // one pass at a time
	mu       sync.RWMutex
	owners   []contract.Evictable
	needed   map[string]string // current keys protected by the queue
	spaceMu  sync.Mutex        // serialize the free-space sample and reservation
	reserved map[uint64]map[*diskReservation]struct{}
	disk     func(string) (free, total uint64, err error)
}

// NewSweeper returns the machine's sweep. It decides by need and recency,
// never by elapsed time, so it reads no clock.
func NewSweeper() contract.Sweeper {
	return &sweeper{disk: usage, reserved: make(map[uint64]map[*diskReservation]struct{})}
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
	_, err := s.sweep(ctx, volume, fitsAboveFloor(bytes), true, nil)
	return err
}

func (s *sweeper) Reserve(ctx context.Context, writes ...contract.DiskWrite) (func(), error) {
	reservation, volume, err := newDiskReservation(writes)
	if err != nil {
		return nil, err
	}
	dev, err := s.sweep(ctx, volume, fitsAboveFloor(reservation.total), true, reservation)
	if err != nil {
		return nil, err
	}
	return sync.OnceFunc(func() {
		s.spaceMu.Lock()
		defer s.spaceMu.Unlock()
		delete(s.reserved[dev], reservation)
		if len(s.reserved[dev]) == 0 {
			delete(s.reserved, dev)
		}
	}), nil
}

func fitsAboveFloor(bytes uint64) func(free, total uint64) bool {
	return func(free, total uint64) bool {
		floor := Floor(total)
		return free >= floor && free-floor >= bytes
	}
}

// Trim is best effort. Only foreground writes are refused for lack of room.
func (s *sweeper) Trim(ctx context.Context, volume string, all bool) error {
	_, err := s.sweep(ctx, volume, func(free, total uint64) bool {
		return !all && free >= max(Floor(total), min(total/5, 150*gib))
	}, false, nil)
	return err
}

func (s *sweeper) sweep(ctx context.Context, volume string, enough func(free, total uint64) bool, required bool, reserve *diskReservation) (uint64, error) {
	path := existing(volume)
	dev, err := device(path)
	if err != nil {
		return 0, err
	}
	fits := func() (bool, error) {
		// Scan only the owned write paths, outside the admission lock. A hold
		// added during the scan is charged in full until the next sample.
		s.spaceMu.Lock()
		holds := maps.Clone(s.reserved[dev])
		s.spaceMu.Unlock()
		pending := make(map[*diskReservation]uint64, len(holds))
		for hold := range holds {
			pending[hold] = hold.unallocated(ctx, dev)
		}
		s.spaceMu.Lock()
		defer s.spaceMu.Unlock()
		if err := ctx.Err(); err != nil {
			return false, err
		}
		// Sample free space after scanning allocations so subsequent writes
		// can only make this calculation conservative.
		free, total, err := s.disk(path)
		if err != nil {
			return false, err
		}
		for hold := range s.reserved[dev] {
			if reserve != nil && hold.overlaps(reserve) {
				return false, errReservationOverlap
			}
			bytes, sampled := pending[hold]
			if !sampled {
				bytes = hold.total
			}
			free -= min(free, bytes)
		}
		if !enough(free, total) {
			return false, nil
		}
		if reserve != nil {
			if err := reserve.checkNewTargets(); err != nil {
				return false, err
			}
			if s.reserved[dev] == nil {
				s.reserved[dev] = make(map[*diskReservation]struct{})
			}
			s.reserved[dev][reserve] = struct{}{}
		}
		return true, nil
	}
	// A foreground stage that already fits needn't wait for background unlinks.
	if ok, err := fits(); err != nil || ok {
		return dev, err
	}
	s.pass.Lock()
	defer s.pass.Unlock()
	s.mu.RLock()
	owners, needed := s.owners, s.needed
	s.mu.RUnlock()
	if ok, err := fits(); err != nil || ok {
		return dev, err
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
			return dev, err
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
			return dev, err
		}
	}
	if required {
		return dev, fail("disk", "storage_full", "", errors.Join(append(failed, ErrNoRoom)...))
	}
	return dev, errors.Join(failed...)
}

func protectedEntry(needed map[string]string, e contract.CacheEntry) bool {
	_, exact := needed[e.Key]
	_, registered := needed[e.ProtectionKey]
	return exact || e.ProtectionKey != "" && registered
}
