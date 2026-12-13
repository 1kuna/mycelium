package files

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"sort"
	"sync"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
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

// Need reserves bytes on the volume for writes without an exclusive target.
func (s *sweeper) Need(ctx context.Context, volume string, bytes uint64) (contract.DiskReservation, error) {
	return s.reserve(ctx, volume, &diskReservation{total: bytes})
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
	dev, err := s.sweep(ctx, volume, fitsAboveFloor(reservation.total), true, reservation)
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
	if _, active := h.sweep.reserved[h.device][h.reservation]; !active {
		return false, errors.New("disk reservation was released")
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
			h.reservation.total -= bytes
			write.Bytes -= bytes
		}
		return ok, err
	}
	return false, errors.New("path is outside disk reservation")
}

func (h *heldDiskReservation) SetPending(bytes uint64) {
	h.sweep.spaceMu.Lock()
	defer h.sweep.spaceMu.Unlock()
	if len(h.reservation.writes) == 0 {
		h.reservation.total = bytes
	}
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
			free -= min(free, hold.total)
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
	if reserve != nil && reserve.noEvict {
		return dev, fail("disk", "storage_full", "", ErrNoRoom)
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

// TrackSetup associates a volume hold with one installer or download's
// private staging directory. A blank key never gives credit to another job.
func TrackSetup(hold contract.DiskReservation, key, root string) {
	h, ok := hold.(*heldDiskReservation)
	if !ok {
		return
	}
	h.sweep.spaceMu.Lock()
	defer h.sweep.spaceMu.Unlock()
	h.reservation.setup = &setupWrite{key: key, root: root, budget: h.reservation.total}
}

type setupWrite struct {
	key, root string
	budget    uint64
}

// MeasureSetup samples off the check-in path. Only a writer that still
// owns its reservation can publish progress against the next free reading.
func MeasureSetup(ctx context.Context, sweep contract.Sweeper) map[string]uint64 {
	s, ok := sweep.(*sweeper)
	if !ok {
		return nil
	}
	type pending struct {
		dev   uint64
		hold  *diskReservation
		write *setupWrite
	}
	var writes []pending
	s.spaceMu.Lock()
	for dev, holds := range s.reserved {
		for hold := range holds {
			if hold.setup != nil {
				writes = append(writes, pending{dev, hold, hold.setup})
			}
		}
	}
	s.spaceMu.Unlock()
	var written map[string]uint64
	for _, p := range writes {
		var n uint64
		if p.write.root != "" {
			size, err := TreeBytes(ctx, p.write.root)
			if err != nil {
				continue
			}
			n = min(size, p.write.budget)
		}
		s.spaceMu.Lock()
		if _, live := s.reserved[p.dev][p.hold]; live && p.hold.setup == p.write {
			if len(p.hold.writes) != 0 {
				// A targeted reservation credits only successful Allocate calls.
				n = p.write.budget - p.hold.total
			} else {
				p.hold.total = p.write.budget - n
			}
			if key := p.write.key; key != "" && n > 0 {
				if written == nil {
					written = make(map[string]uint64)
				}
				written[key] = max(written[key], n)
			}
		}
		s.spaceMu.Unlock()
	}
	return written
}

// TreeBytes counts allocated regular files without following links.
func TreeBytes(ctx context.Context, path string) (uint64, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return 0, err
	}
	if info.Mode().IsRegular() {
		return localfs.AllocatedBytes(info), nil
	}
	if !info.IsDir() {
		return 0, fs.ErrInvalid
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return 0, err
	}
	defer root.Close()
	var total uint64
	err = fs.WalkDir(root.FS(), ".", func(_ string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil && d.Type().IsRegular() {
			var info fs.FileInfo
			info, err = d.Info()
			if err == nil {
				total = contract.AddDisk(total, localfs.AllocatedBytes(info))
			}
		}
		if errors.Is(err, fs.ErrNotExist) {
			return nil // temporary file removed during the walk
		}
		return err
	})
	return total, err
}
