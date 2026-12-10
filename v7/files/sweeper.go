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
	pass     sync.Mutex // one pass at a time
	space    sync.Mutex // serializes disk samples with reservation changes
	mu       sync.RWMutex
	owners   []contract.Evictable
	needed   map[string]string // current keys protected by the queue
	disk     func(string) (free, total uint64, err error)
	reserved map[uint64]uint64 // full in-flight budgets by filesystem device
	released chan struct{}     // closed when a reservation is released
}

// NewSweeper returns the machine's sweep. It decides by need and recency,
// never by elapsed time, so it reads no clock.
func NewSweeper() contract.Sweeper {
	return &sweeper{disk: usage, reserved: map[uint64]uint64{}, released: make(chan struct{})}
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

var errDiskReserved = errors.New("waiting for an in-flight disk reservation")

// Need frees idle entries on volume until bytes fit above its floor.
// Running, queued and registered extension references are protected.
// Bytes 0 restores the floor.
func (s *sweeper) Need(ctx context.Context, volume string, bytes uint64) error {
	return s.ensureRoom(ctx, volume, bytes, nil)
}

func (s *sweeper) Reserve(ctx context.Context, volume string, bytes uint64) (contract.DiskReservation, error) {
	r := &diskReservation{sweeper: s}
	if err := s.ensureRoom(ctx, volume, bytes, r); err != nil {
		return nil, err
	}
	return r, nil
}

func (s *sweeper) ensureRoom(ctx context.Context, volume string, bytes uint64, r *diskReservation) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	path := existing(volume)
	dev, err := device(path)
	if err != nil {
		return err
	}
	var released <-chan struct{}
	fits := func() (bool, error) {
		s.space.Lock()
		defer s.space.Unlock()
		if err := ctx.Err(); err != nil {
			return false, err
		}
		free, total, err := s.disk(path)
		if err != nil {
			return false, err
		}
		floor, reserved := Floor(total), s.reserved[dev]
		if free < floor || free-floor < reserved || free-floor-reserved < bytes {
			if reserved != 0 {
				released = s.released
				return false, errDiskReserved
			}
			return false, nil
		}
		if r != nil && bytes != 0 {
			r.device, r.bytes = dev, bytes
			s.reserved[dev] = reserved + bytes
		}
		return true, nil
	}
	for {
		err := s.sweep(ctx, path, fits, true)
		if err != errDiskReserved {
			return err
		}
		// A fresh sample after release accounts for the copy's actual disk
		// use. Leave the sweep unlocked so the copy can finish and others
		// can still ask for room.
		select {
		case <-released:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type diskReservation struct {
	sweeper *sweeper
	device  uint64
	bytes   uint64 // protected by sweeper.space
}

func (r *diskReservation) Release() {
	s := r.sweeper
	s.space.Lock()
	defer s.space.Unlock()
	if r.bytes == 0 {
		return
	}
	if reserved := s.reserved[r.device] - r.bytes; reserved > 0 {
		s.reserved[r.device] = reserved
	} else {
		delete(s.reserved, r.device)
	}
	r.bytes = 0
	close(s.released)
	s.released = make(chan struct{})
}

// Trim is best effort. Only foreground writes are refused for lack of room.
func (s *sweeper) Trim(ctx context.Context, volume string, all bool) error {
	path := existing(volume)
	return s.sweep(ctx, path, func() (bool, error) {
		free, total, err := s.disk(path)
		return !all && free >= max(Floor(total), min(total/5, 150*gib)), err
	}, false)
}

func (s *sweeper) sweep(ctx context.Context, path string, fits func() (bool, error), required bool) error {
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
			if _, held := needed[e.Key]; e.InUse || held {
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
		_, held := s.needed[c.entry.Key]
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
		if ok, err := fits(); err != nil || ok {
			return err
		}
		return fail("disk", "storage_full", "", errors.Join(append(failed, ErrNoRoom)...))
	}
	return errors.Join(failed...)
}
