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
	pass      sync.Mutex // one pass at a time
	mu        sync.RWMutex
	owners    []contract.Evictable
	guard     contract.EvictionGuard
	needed    map[string]string // current keys protected by the queue
	spaceMu   sync.Mutex        // serialize the free-space sample and reservation
	nextWrite uint64
	reserved  map[uint64]map[*diskReservation]struct{}
	disk      func(string) (free, total uint64, err error)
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

func (s *sweeper) SetEvictionGuard(guard contract.EvictionGuard) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.guard = guard
}

func (s *sweeper) Register(e contract.Evictable) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.owners = append(s.owners, e)
}

// ErrNoRoom: the demand doesn't fit above the floor even after every
// rebuildable entry nobody is using went.
var ErrNoRoom = errors.New("not enough disk above the floor")

// Need reserves bytes on the volume for writes without an exclusive target.
func (s *sweeper) Need(ctx context.Context, volume string, bytes uint64) (contract.DiskReservation, error) {
	return s.reserve(ctx, volume, &diskReservation{receipt: contract.PendingWrite{Remaining: bytes}})
}

// CheckHeadroom reclaims space for an advisory check with no ensuing write.
func CheckHeadroom(ctx context.Context, s contract.Sweeper, volume string, bytes uint64) error {
	hold, err := s.Need(ctx, volume, bytes)
	if err == nil {
		hold.Release()
	}
	return err
}

func (s *sweeper) Reserve(ctx context.Context, writes ...contract.DiskWrite) (contract.DiskReservation, error) {
	reservation, volume, err := newDiskReservation(writes)
	if err != nil {
		return nil, err
	}
	return s.reserve(ctx, volume, reservation)
}

func (s *sweeper) reserve(ctx context.Context, volume string, reservation *diskReservation) (contract.DiskReservation, error) {
	reservation.receipt.Peak = reservation.receipt.Remaining
	reservation.receipt.Owner, _ = ctx.Value(attemptKey{}).(contract.AttemptRef)
	reservation.receipt.Content, _ = ctx.Value(contentKey{}).(string)
	dev, err := s.sweep(ctx, volume, fitsAboveFloor(reservation.receipt.Remaining), true, reservation)
	if err != nil {
		return nil, err
	}
	return &heldDiskReservation{sweep: s, device: dev, reservation: reservation}, nil
}

type heldDiskReservation struct {
	sweep       *sweeper
	device      uint64
	reservation *diskReservation
}

func (h *heldDiskReservation) Allocate(path string, bytes uint64, allocate func() (bool, error)) (bool, error) {
	h.sweep.spaceMu.Lock()
	defer h.sweep.spaceMu.Unlock()
	if _, active := h.sweep.reserved[h.device][h.reservation]; !active || h.reservation.finished {
		return false, errors.New("disk reservation is no longer writable")
	}
	for i := range h.reservation.writes {
		write := &h.reservation.writes[i]
		if write.Path != path {
			continue
		}
		if bytes > write.Bytes {
			return false, errors.New("allocation exceeds disk reservation")
		}
		ok, err := allocate()
		if ok && err == nil {
			h.reservation.receipt.Remaining -= bytes
			write.Bytes -= bytes
		}
		return ok, err
	}
	return false, errors.New("path is outside disk reservation")
}

func (h *heldDiskReservation) Finish() {
	h.sweep.spaceMu.Lock()
	defer h.sweep.spaceMu.Unlock()
	h.reservation.finished = true
	h.reservation.receipt.Remaining = 0
}

func (h *heldDiskReservation) Release() {
	h.sweep.spaceMu.Lock()
	defer h.sweep.spaceMu.Unlock()
	delete(h.sweep.reserved[h.device], h.reservation)
	if len(h.sweep.reserved[h.device]) == 0 {
		delete(h.sweep.reserved, h.device)
	}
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
		s.spaceMu.Lock()
		defer s.spaceMu.Unlock()
		if err := ctx.Err(); err != nil {
			return false, err
		}
		free, total, err := s.disk(path)
		if err != nil {
			return false, err
		}
		for hold := range s.reserved[dev] {
			if reserve != nil && hold.overlaps(reserve) {
				return false, errReservationOverlap
			}
			free -= min(free, hold.receipt.Remaining)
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
			s.nextWrite++
			reserve.receipt.ID = s.nextWrite
			s.reserved[dev][reserve] = struct{}{}
		}
		return true, nil
	}
	// A foreground stage that already fits needn't wait for background unlinks.
	if ok, err := fits(); err != nil || ok {
		return dev, err
	}
	if reserve != nil && reserve.noEvict {
		return dev, fail("disk", "storage_full", "", ErrNoRoom)
	}
	s.pass.Lock()
	defer s.pass.Unlock()
	s.mu.RLock()
	owners, needed, guard := s.owners, s.needed, s.guard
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
			if e.InUse || guard == nil && protectedEntry(needed, e) {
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
	var permit contract.EvictionPermit
	for i, c := range all {
		if err := ctx.Err(); err != nil {
			return dev, err
		}
		if guard != nil {
			if i%contract.DemandBatch == 0 {
				batch := all[i:min(i+contract.DemandBatch, len(all))]
				pairs := make([]contract.DemandPair, len(batch))
				for j, entry := range batch {
					pairs[j] = contract.DemandPair{Key: entry.entry.Key, ProtectionKey: entry.entry.ProtectionKey}
				}
				permit = guard(ctx, pairs)
			}
			if permit == nil {
				continue
			}
			err = permit(i%contract.DemandBatch, func() error {
				// Large content-addressed stores can check the original
				// identity under their own key lock in a single lookup.
				if owner, ok := c.owner.(interface {
					RemoveIfUnchanged(context.Context, contract.CacheEntry) error
				}); ok {
					return owner.RemoveIfUnchanged(ctx, c.entry)
				}
				for _, now := range c.owner.Entries() {
					if now == c.entry && !now.InUse {
						return c.owner.Remove(ctx, now.Key)
					}
				}
				return nil
			})
		} else {
			s.mu.RLock()
			held := protectedEntry(s.needed, c.entry)
			s.mu.RUnlock()
			if held {
				continue
			}
			err = c.owner.Remove(ctx, c.entry.Key)
		}
		if err != nil {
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
