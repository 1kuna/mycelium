package files

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"maps"
	"math"
	"os"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/learn"
	"mycelium/v7/localfs"
)

// sweeper is the one disk sweep per machine. The worker lends Mycelium
// one storage reservation (#3372): every cache and store shares it, none
// has a size of its own, and any of them that needs room asks here. Only
// what a live attempt holds is pinned; everything else is evictable.
type sweeper struct {
	pass      sync.Mutex // one pass at a time
	mu        sync.RWMutex
	owners    []contract.Evictable
	guard     contract.EvictionGuard
	needed    map[string]string // current keys protected by the queue
	claimed   map[string]int    // keys launches here are about to use (Claim)
	spaceMu   sync.Mutex        // serialize the free-space sample and reservation
	lent      uint64            // the reservation; 0: none given, the default headroom rule applies
	refused   atomic.Uint64     // the write the reservation last had no room for
	stored    uint64            // entries' bytes at the last count, plus cache writes released since
	counted   bool              // stored counts every registered owner
	published uint64            // changes when a publication moves bytes from a hold to stored
	idle      idleFiles         // at the last count, less what went since: what production's writes may evict
	spare     idleFiles         // the same for other writes, which leave what waiting production reads
	pinned    uint64            // environments in use at the last count, and what kept ones need
	stuck     map[string]bool   // idle entries whose last removal failed: still tried, but no room to count on
	nextWrite uint64
	reserved  map[uint64]map[*diskReservation]struct{}
	disk      func(string) (free, total uint64, err error)

	keep map[uint64]uint64 // device -> room for waiting production, protected by spaceMu

	demandBytes uint64 // non-evictable worker demand index and verified prefix, protected by spaceMu

	learnMu sync.Mutex
	assets  learn.Assets // what reads taught about each entry's value (#3373)
	learned string       // where assets persist; "" keeps them in memory
	dirty   bool
}

// NewSweeper returns the machine's sweep inside a reservation of lent
// bytes. It decides by need and recency, never by elapsed time, so it
// reads no clock.
func NewSweeper(lent uint64) contract.Sweeper {
	return &sweeper{lent: lent, disk: usage, reserved: make(map[uint64]map[*diskReservation]struct{})}
}

// SetDisk has sweep read free and total bytes from disk, for a test whose
// result must not depend on how full its machine is.
func SetDisk(sweep contract.Sweeper, disk func(string) (free, total uint64, err error)) {
	sweep.(*sweeper).disk = disk
}

// SetDemandBytes accounts for the worker's private indexes across cache
// recounts. The downloader holds any growth until this charge takes over.
func SetDemandBytes(sweep contract.Sweeper, size uint64) {
	if s, ok := sweep.(*sweeper); ok {
		s.spaceMu.Lock()
		s.demandBytes = size
		s.spaceMu.Unlock()
	}
}

// Learn loads what earlier reads taught from path and keeps it there.
func Learn(sweep contract.Sweeper, path string) error {
	s, ok := sweep.(*sweeper)
	if !ok {
		return nil
	}
	s.learnMu.Lock()
	defer s.learnMu.Unlock()
	s.learned = path
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err == nil {
		if err = json.Unmarshal(raw, &s.assets); err != nil {
			s.assets = learn.Assets{} // the next pass rewrites it
		}
	}
	return err
}

// Ran starts an attempt's reads of the machine's caches.
func Ran(sweep contract.Sweeper) {
	if s, ok := sweep.(*sweeper); ok {
		s.learnMu.Lock()
		s.assets.Ran()
		s.dirty = true
		s.learnMu.Unlock()
	}
}

// Produced records what fetching an entry ahead of need took.
func Produced(sweep contract.Sweeper, key string, produced time.Duration, bytes uint64) {
	if s, ok := sweep.(*sweeper); ok {
		s.learnMu.Lock()
		s.assets.Produced(key, produced, bytes)
		s.dirty = true
		s.learnMu.Unlock()
	}
}

// Read records an attempt reading a cache entry: produced is how long a
// miss took to fetch or build it, zero on a hit.
func Read(sweep contract.Sweeper, key string, produced time.Duration, bytes uint64) {
	if s, ok := sweep.(*sweeper); ok {
		s.learnMu.Lock()
		s.assets.Read(key, produced, bytes)
		s.dirty = true
		s.learnMu.Unlock()
	}
}

// remember forgets absent entries' faded history and persists the rest.
// It runs with each count, outside the space lock.
func (s *sweeper) remember(all []candidate) {
	s.learnMu.Lock()
	defer s.learnMu.Unlock()
	stored := make(map[string]bool, len(all))
	for _, c := range all {
		stored[c.entry.Key] = true
	}
	before := len(s.assets.Keys)
	s.assets.Forget(func(key string) bool { return stored[key] })
	if s.learned == "" || !s.dirty && before == len(s.assets.Keys) {
		return
	}
	raw, err := json.Marshal(&s.assets)
	if err == nil {
		err = writeAtomic(s.learned, raw)
	}
	if err != nil {
		log.Printf("files: cache value history: %v", err)
		return
	}
	s.dirty = false
}

// LentBytes converts a configured reservation in GB.
func LentBytes(gb float64) uint64 {
	return uint64(max(gb, 0) * gib)
}

// Lend changes the reservation. A store left past it shrinks at the next
// trim and on the next write that needs room.
func (s *sweeper) Lend(lent uint64) {
	s.spaceMu.Lock()
	defer s.spaceMu.Unlock()
	s.lent = lent
}

// SetNeeded publishes the latest cache keys the queue's waiting work reads.
// They go last, and only when a write needs their room.
func (s *sweeper) SetNeeded(needed map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.needed = needed
}

// Claim keeps every pass off the entries a launch is about to use, there or not
// yet, until release. By then their stores know who reads them.
func Claim(sweep contract.Sweeper, keys []string) (release func()) {
	s, ok := sweep.(*sweeper)
	if !ok {
		return func() {}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claimed == nil {
		s.claimed = map[string]int{}
	}
	for _, key := range keys {
		s.claimed[key]++
	}
	return sync.OnceFunc(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, key := range keys {
			if s.claimed[key]--; s.claimed[key] == 0 {
				delete(s.claimed, key)
			}
		}
	})
}

func (s *sweeper) isClaimed(key string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.claimed[key] > 0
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
	s.spaceMu.Lock()
	s.counted = false
	s.spaceMu.Unlock()
}

// ErrNoRoom: the demand doesn't fit in the reservation even after every
// entry nobody is using went.
var ErrNoRoom = errors.New("not enough room in the storage reservation")

// ReservationRoom returns the room left for the refused write after counting
// other writers, or the caller's reading for errors outside the sweeper.
func ReservationRoom(err error, fallback uint64) uint64 {
	var refusal *noWriteRoom
	if errors.As(err, &refusal) {
		return refusal.room
	}
	return fallback
}

// KeptRoom says whether a write was refused beside room kept for production. A
// sample counts that room as free, so no reading of it can end the wait.
func KeptRoom(err error) bool {
	var refusal *noWriteRoom
	return errors.As(err, &refusal) && refusal.kept
}

// RefusedNeed is the room a refused write needs on its volume, beyond other
// writers', or nil for errors outside the sweeper.
func RefusedNeed(err error) map[string]uint64 {
	var refusal *noWriteRoom
	if !errors.As(err, &refusal) {
		return nil
	}
	id, err := localfs.Volume(refusal.path)
	if err != nil {
		return nil
	}
	return map[string]uint64{id: max(refusal.need, 1)}
}

// RefusedContent is the shared cache entry a refused write was for, and its
// part of RefusedNeed.
func RefusedContent(err error) (key string, bytes uint64) {
	var refusal *noWriteRoom
	if errors.As(err, &refusal) {
		return refusal.content.Content, refusal.content.Peak
	}
	return "", 0
}

type noWriteRoom struct {
	path       string
	room, need uint64
	kept       bool                  // more room is there, for waiting production
	content    contract.PendingWrite // the refused write, when it is for a shared entry
}

func (*noWriteRoom) Error() string { return ErrNoRoom.Error() }
func (*noWriteRoom) Unwrap() error { return ErrNoRoom }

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

// CheckReach refuses bytes that volume could not take even with every idle entry
// gone. It evicts nothing, and leaves the storage reservation out.
func CheckReach(ctx context.Context, sweep contract.Sweeper, volume string, bytes uint64) error {
	s, ok := sweep.(*sweeper)
	if !ok {
		return nil
	}
	path := existing(volume)
	dev, err := device(path)
	if err != nil {
		return err
	}
	room := func(idle uint64) (uint64, error) {
		s.spaceMu.Lock()
		defer s.spaceMu.Unlock()
		free, total, err := s.disk(path)
		here, _ := s.countingLocked(dev)
		taken := contract.AddBytes(Floor(total), s.pendingLocked(dev)-here)
		free = contract.AddBytes(free, idle)
		return free - min(free, taken), err
	}
	left, err := room(0)
	if err != nil || bytes <= left {
		return err
	}
	s.mu.RLock()
	owners := s.owners
	s.mu.RUnlock()
	idle := idleBytes(s.count(owners), func(contract.CacheEntry) bool { return true })
	reach, err := room(idle.on[dev])
	if err != nil || bytes <= reach {
		return err
	}
	if s.endReplaced(ctx, dev) {
		return CheckReach(ctx, sweep, volume, bytes)
	}
	return fail("disk", "storage_full", "", &noWriteRoom{path: path, need: bytes, room: left})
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
	mode := sweepWrite
	if background(ctx) {
		mode = sweepAhead
	}
	reservation.ahead, _ = ctx.Value(aheadKey{}).(*ahead)
	dev, err := s.sweep(ctx, volume, mode, reservation)
	if mode == sweepWrite && reservation.receipt.Peak > 0 && errors.Is(err, ErrNoRoom) && s.endReplaced(ctx, dev) {
		dev, err = s.sweep(ctx, volume, mode, reservation)
	}
	if mode == sweepWrite {
		var refused uint64
		if errors.Is(err, ErrNoRoom) {
			refused = reservation.receipt.Peak
		}
		s.refused.Store(refused)
	}
	if err != nil {
		var refusal *noWriteRoom
		if errors.As(err, &refusal) {
			if reservation.receipt.Content != "" {
				refusal.content = reservation.receipt
			}
			refusal.need = contract.AddBytes(refusal.need, s.heldBy(dev, reservation.receipt.Owner))
		}
		return nil, err
	}
	return &heldDiskReservation{sweep: s, volume: volume, device: dev, reservation: reservation}, nil
}

const endingCopy = 5 * time.Second // deleting what it wrote takes far less

// endReplaced ends the copies made ahead for jobs that are no longer next, and
// reports whether there were any. One that a launch here will use goes on. What
// they had still to write is free even if a read from the NAS is stuck.
func (s *sweeper) endReplaced(ctx context.Context, dev uint64) bool {
	var ended []*ahead
	s.mu.RLock()
	s.spaceMu.Lock()
	for d, holds := range s.reserved {
		for hold := range holds {
			a := hold.ahead
			if a == nil || hold.finished || d != dev && s.lent == 0 || s.claimed[hold.receipt.Content] > 0 || !a.replaced() {
				continue
			}
			a.end()
			ended = append(ended, a)
			hold.receipt.Peak -= hold.receipt.Remaining
			hold.receipt.Remaining, hold.finished = 0, true
		}
	}
	s.spaceMu.Unlock()
	s.mu.RUnlock()
	stuck := time.After(endingCopy)
	for _, a := range ended {
		select {
		case <-a.gone:
		case <-stuck:
			return true
		case <-ctx.Done():
			return true
		}
	}
	return len(ended) > 0
}

// heldBy is what an attempt holds on dev for itself. Another try starts
// without it, so a refused write needs that much room as well.
func (s *sweeper) heldBy(dev uint64, owner contract.AttemptRef) uint64 {
	s.spaceMu.Lock()
	defer s.spaceMu.Unlock()
	var held uint64
	for hold := range s.reserved[dev] {
		if hold.ownedBy(owner) {
			held = contract.AddBytes(held, hold.receipt.Peak)
		}
	}
	return held
}

// Refused is the size of the last write that needed room now and found
// none in the reservation, or 0 once such a write fits again.
func Refused(sweep contract.Sweeper) uint64 {
	if s, ok := sweep.(*sweeper); ok {
		return s.refused.Load()
	}
	return 0
}

type heldDiskReservation struct {
	sweep       *sweeper
	volume      string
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

// Grow adds bytes for each path to a hold that already covers it, taking the
// room from the same reservation. A refusal leaves the hold as it was.
func Grow(ctx context.Context, hold contract.DiskReservation, more map[string]uint64) error {
	h, ok := hold.(*heldDiskReservation)
	if !ok {
		return nil // no reservation to answer to
	}
	extra := &diskReservation{noEvict: h.reservation.noEvict}
	for _, bytes := range more {
		extra.receipt.Remaining = contract.AddBytes(extra.receipt.Remaining, bytes)
	}
	room, err := h.sweep.reserve(ctx, h.volume, extra)
	if err != nil {
		var refusal *noWriteRoom
		if errors.As(err, &refusal) && !h.reservation.ownedBy(extra.receipt.Owner) { // else already in it
			h.sweep.spaceMu.Lock()
			held := h.reservation.receipt
			refusal.need = contract.AddBytes(refusal.need, held.Peak)
			if held.Content != "" {
				held.Peak = contract.AddBytes(held.Peak, extra.receipt.Peak)
				refusal.content = held
			}
			h.sweep.spaceMu.Unlock()
		}
		return err
	}
	h.sweep.spaceMu.Lock()
	defer h.sweep.spaceMu.Unlock()
	delete(h.sweep.reserved[h.device], room.(*heldDiskReservation).reservation)
	for i := range h.reservation.writes {
		h.reservation.writes[i].Bytes += more[h.reservation.writes[i].Path]
	}
	h.reservation.receipt.Remaining += extra.receipt.Remaining
	h.reservation.receipt.Peak += extra.receipt.Remaining
	return nil
}

// Charge moves up to bytes that a hold's writer has put on disk from its
// pending bytes to the disk's used ones. It is for a writer that can't
// allocate through the hold itself.
func Charge(hold contract.DiskReservation, bytes uint64) {
	if h, ok := hold.(*heldDiskReservation); ok {
		h.sweep.spaceMu.Lock()
		defer h.sweep.spaceMu.Unlock()
		h.takeLocked(bytes)
	}
}

// Keep names the room waiting production needs on the volumes of these paths.
// Once a volume has that much, production is about to start there, and writes
// it doesn't wait for leave it alone.
func Keep(sweep contract.Sweeper, room map[string]uint64) {
	s, ok := sweep.(*sweeper)
	if !ok {
		return
	}
	keep := make(map[uint64]uint64, len(room))
	for path, bytes := range room {
		if dev, err := device(path); err == nil {
			keep[dev] = max(keep[dev], bytes)
		}
	}
	s.spaceMu.Lock()
	defer s.spaceMu.Unlock()
	s.keep = keep
}

// Resume restores the hold of a writer that outlived the worker, whether or not
// its volume still has the room: it was promised before. The first Settle says
// how much of it is already on disk. Until then nothing is evicted to restore
// the reservation around it, and writes that don't fit beside all of it wait.
// Stored marks a writer whose files are a store entry too.
func Resume(ctx context.Context, sweep contract.Sweeper, path string, bytes uint64, stored bool) (contract.DiskReservation, error) {
	s, ok := sweep.(*sweeper)
	if !ok {
		return sweep.Need(ctx, path, bytes)
	}
	dev, err := device(path)
	if err != nil {
		return nil, err
	}
	reservation := &diskReservation{receipt: contract.PendingWrite{Peak: bytes, Remaining: bytes}, counting: make(chan struct{}), stored: stored}
	reservation.receipt.Owner, _ = ctx.Value(attemptKey{}).(contract.AttemptRef)
	s.spaceMu.Lock()
	defer s.spaceMu.Unlock()
	s.nextWrite++
	reservation.receipt.ID = s.nextWrite
	if s.reserved[dev] == nil {
		s.reserved[dev] = make(map[*diskReservation]struct{})
	}
	s.reserved[dev][reservation] = struct{}{}
	return &heldDiskReservation{sweep: s, volume: path, device: dev, reservation: reservation}, nil
}

// Settle records how much of a hold is on disk now. A writer that deletes what
// it wrote gets that room back.
func Settle(hold contract.DiskReservation, written uint64) {
	if h, ok := hold.(*heldDiskReservation); ok {
		h.sweep.spaceMu.Lock()
		defer h.sweep.spaceMu.Unlock()
		h.settleLocked(written)
	}
}

func (h *heldDiskReservation) settleLocked(written uint64) {
	h.reservation.countedLocked()
	if !h.reservation.finished {
		h.reservation.receipt.Remaining = h.reservation.receipt.Peak - min(h.reservation.receipt.Peak, written)
	}
}

// PublishWithStagingHold commits a cache entry and keeps only the unpublished
// stage's hold. rename must only make the already prepared cache entry visible.
func PublishWithStagingHold(hold contract.DiskReservation, budget, written, published uint64, rename func() error) error {
	h, ok := hold.(*heldDiskReservation)
	if !ok {
		return rename()
	}
	s := h.sweep
	s.spaceMu.Lock()
	defer s.spaceMu.Unlock()
	if err := rename(); err != nil {
		return err
	}
	s.stored = contract.AddBytes(s.stored, published)
	s.published++
	h.keepStagingLocked(budget, written)
	return nil
}

// KeepStagingHold gives up the publication allowance while an abandoned
// stage still owns its backing file. The hold is private until cleanup.
func KeepStagingHold(hold contract.DiskReservation, budget, written uint64) {
	if h, ok := hold.(*heldDiskReservation); ok {
		h.sweep.spaceMu.Lock()
		defer h.sweep.spaceMu.Unlock()
		h.keepStagingLocked(budget, written)
	}
}

// KeepPrivateHold drops the cache claim but keeps the writer's allowance.
func KeepPrivateHold(hold contract.DiskReservation) {
	if h, ok := hold.(*heldDiskReservation); ok {
		h.sweep.spaceMu.Lock()
		defer h.sweep.spaceMu.Unlock()
		h.makePrivateLocked()
	}
}

func (h *heldDiskReservation) makePrivateLocked() {
	h.reservation.receipt.Content = ""
	h.reservation.receipt.Owner = contract.AttemptRef{}
}

func (h *heldDiskReservation) keepStagingLocked(budget, written uint64) {
	h.makePrivateLocked()
	h.reservation.receipt.Peak = max(budget, written)
	h.reservation.writes = nil
	h.settleLocked(written)
}

// Carve turns pending bytes of a hold into a reservation of their own, for the
// cache entry ctx names. Nothing else can take the room in between. It returns
// nil for a hold that answers to no reservation.
func Carve(ctx context.Context, hold contract.DiskReservation, bytes uint64) (contract.DiskReservation, error) {
	h, ok := hold.(*heldDiskReservation)
	if !ok {
		return nil, nil
	}
	s := h.sweep
	s.spaceMu.Lock()
	defer s.spaceMu.Unlock()
	if _, active := s.reserved[h.device][h.reservation]; !active || bytes > h.reservation.receipt.Remaining {
		return nil, ErrNoRoom
	}
	h.takeLocked(bytes)
	h.reservation.receipt.Peak -= bytes
	part := &diskReservation{receipt: h.reservation.receipt}
	part.receipt.Peak, part.receipt.Remaining = bytes, bytes
	part.receipt.Content, _ = ctx.Value(contentKey{}).(string)
	s.nextWrite++
	part.receipt.ID = s.nextWrite
	s.reserved[h.device][part] = struct{}{}
	return &heldDiskReservation{sweep: s, volume: h.volume, device: h.device, reservation: part}, nil
}

func (h *heldDiskReservation) takeLocked(bytes uint64) {
	for i := range h.reservation.writes {
		write := &h.reservation.writes[i]
		n := min(bytes, write.Bytes)
		write.Bytes -= n
		h.reservation.receipt.Remaining -= n
		bytes -= n
	}
}

// Attainable is about the largest reservation hold's volume could give once
// hold is released and every entry that no work is using or waiting for is
// evicted.
func Attainable(hold contract.DiskReservation) uint64 {
	h, ok := hold.(*heldDiskReservation)
	if !ok {
		return math.MaxUint64
	}
	s := h.sweep
	s.mu.RLock()
	owners, needed := s.owners, s.needed
	s.mu.RUnlock()
	idle := idleBytes(s.count(owners), func(e contract.CacheEntry) bool { return !protectedEntry(needed, e) })
	s.spaceMu.Lock()
	defer s.spaceMu.Unlock()
	free, total, err := s.disk(existing(h.volume))
	if err != nil {
		return 0
	}
	room := s.reachLocked(h.device, free, total, idle)
	return room - min(room, s.pendingLocked(h.device)) + h.reservation.receipt.Peak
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
	if _, held := h.sweep.reserved[h.device][h.reservation]; held && h.reservation.receipt.Content != "" {
		// The write is now a cache entry; the next count measures it.
		h.sweep.stored = contract.AddBytes(h.sweep.stored, h.reservation.receipt.Peak)
	}
	h.reservation.countedLocked()
	delete(h.sweep.reserved[h.device], h.reservation)
	if len(h.sweep.reserved[h.device]) == 0 {
		delete(h.sweep.reserved, h.device)
	}
}

type sweepMode int

const (
	sweepWrite  sweepMode = iota // a write that needs room now: may take what waiting work reads
	sweepAhead                   // a write ahead of need: takes only entries nobody reads
	sweepTrim                    // bring the store back inside the reservation, or the default headroom without one
	sweepAll                     // the operator's request: every entry nobody is using
	sweepShared                  // a shared machine: all but the environments that fit its share of the free space
)

// Trim is best effort. Only foreground writes are refused for lack of room.
func (s *sweeper) Trim(ctx context.Context, volume string, all bool) error {
	mode := sweepTrim
	if all {
		mode = sweepAll
	}
	_, err := s.sweep(ctx, volume, mode, nil)
	return err
}

// TrimShared clears a machine that keeps no job's files. What stays is the
// environments worth most, within sharedRoom.
func TrimShared(ctx context.Context, sweep contract.Sweeper, volume string) error {
	s, ok := sweep.(*sweeper)
	if !ok {
		return sweep.Trim(ctx, volume, true)
	}
	_, err := s.sweep(ctx, volume, sweepShared, nil)
	return err
}

// SharedOver reports that the free space has fallen so far that a shared
// machine keeps more than TrimShared would leave.
func SharedOver(sweep contract.Sweeper, volume string) bool {
	s, ok := sweep.(*sweeper)
	if !ok {
		return false
	}
	path := existing(volume)
	dev, err := device(path)
	if err != nil {
		return false
	}
	free, total, err := s.disk(path)
	if err != nil {
		return false
	}
	s.spaceMu.Lock()
	defer s.spaceMu.Unlock()
	idle := s.idle.on[dev]
	room := sharedRoom(free, total, contract.AddBytes(idle, s.pinned))
	return idle > room-min(room, s.pinned)
}

// sharedRoom is what a shared machine's kept environments may take: a fifth of
// what would be free without them, above the floor and a quarter more. So they
// shrink as its owner's files grow, are gone while jobs still have room to run,
// and never take the machine below that line themselves.
func sharedRoom(free, total, kept uint64) uint64 {
	free = contract.AddBytes(free, kept)
	floor := Floor(total)
	return (free - min(free, floor+floor/4)) / 5
}

// dropShared leaves in all, which is in eviction order, only what a shared
// machine gives up. What a job is using counts first.
func (s *sweeper) dropShared(path string, all []candidate, used uint64) ([]candidate, error) {
	free, total, err := s.disk(path)
	if err != nil {
		return nil, err
	}
	kept := used
	for _, c := range all {
		if c.entry.Environment {
			kept = contract.AddBytes(kept, c.entry.Bytes)
		}
	}
	room := sharedRoom(free, total, kept)
	room -= min(room, used)
	var drop []candidate
	for _, c := range slices.Backward(all) {
		if c.entry.Environment && c.entry.Bytes <= room {
			room -= c.entry.Bytes
			continue
		}
		drop = append(drop, c)
	}
	slices.Reverse(drop)
	return drop, nil
}

// roomLocked is what may still be written on dev before the pending writes
// held there: free above the disk floor, and inside the reservation once
// every held write elsewhere lands. Over is how far a volume is below its
// floor or a store past its reservation, which a lowered reservation leaves.
// Caller holds spaceMu.
func (s *sweeper) roomLocked(dev uint64, free, total uint64) (room, lent, over uint64) {
	return s.roomBeside(s.usedLocked(dev), free, total)
}

func (s *sweeper) roomBeside(used, free, total uint64) (room, lent, over uint64) {
	floor := Floor(total)
	room, lent, over = free-min(free, floor), total-min(total, floor), floor-min(floor, free)
	if s.lent == 0 {
		return room, lent, over
	}
	return min(room, s.lent-min(s.lent, used)), min(lent, s.lent), max(over, used-min(used, s.lent))
}

// idleFiles is what evicting entries would free, per device and in all.
type idleFiles struct {
	on  map[uint64]uint64
	all uint64
}

func idleBytes(all []candidate, take func(contract.CacheEntry) bool) idleFiles {
	idle := idleFiles{on: map[uint64]uint64{}}
	devices := map[string]uint64{}
	for _, c := range all {
		if c.entry.InUse || !take(c.entry) {
			continue
		}
		dev, ok := devices[c.entry.Volume]
		if !ok {
			var err error
			if dev, err = device(c.entry.Volume); err != nil {
				continue
			}
			devices[c.entry.Volume] = dev
		}
		idle.on[dev] = contract.AddBytes(idle.on[dev], c.entry.Bytes)
		idle.all = contract.AddBytes(idle.all, c.entry.Bytes)
	}
	return idle
}

func (i *idleFiles) drop(dev, bytes uint64) {
	i.all -= min(i.all, bytes)
	i.on[dev] -= min(i.on[dev], bytes)
}

// reachLocked is roomLocked's room once the idle entries are gone.
// Caller holds spaceMu.
func (s *sweeper) reachLocked(dev, free, total uint64, idle idleFiles) uint64 {
	free = contract.AddBytes(free, idle.on[dev])
	room := free - min(free, Floor(total))
	if s.lent == 0 {
		return room
	}
	used := s.usedLocked(dev)
	used -= min(used, idle.all)
	return min(room, s.lent-min(s.lent, used))
}

// usedLocked is what the store holds against the reservation, leaving
// out the pending part of the writes held on dev.
func (s *sweeper) usedLocked(dev uint64) uint64 {
	used := contract.AddBytes(s.stored, s.demandBytes)
	for d, holds := range s.reserved {
		for hold := range holds {
			if hold.stored {
				used = contract.AddBytes(used, hold.receipt.Remaining)
			} else {
				used = contract.AddBytes(used, hold.receipt.Peak)
			}
			if d == dev {
				used -= min(used, hold.receipt.Remaining)
			}
		}
	}
	return used
}

// countingLocked is what resumed holds on dev and elsewhere claim before anyone
// counted how much of it is on disk already.
func (s *sweeper) countingLocked(dev uint64) (here, elsewhere uint64) {
	for d, holds := range s.reserved {
		for hold := range holds {
			if hold.counting == nil {
			} else if d == dev {
				here = contract.AddBytes(here, hold.receipt.Remaining)
			} else {
				elsewhere = contract.AddBytes(elsewhere, hold.receipt.Remaining)
			}
		}
	}
	return here, elsewhere
}

// shortOfBudgetLocked reports whether the reservation, not dev's free
// space, refuses the write, so freeing entries on any volume helps.
func (s *sweeper) shortOfBudgetLocked(dev uint64, bytes uint64) bool {
	return s.lent > 0 && contract.AddBytes(s.usedLocked(dev), contract.AddBytes(s.pendingLocked(dev), bytes)) > s.lent
}

func (s *sweeper) pendingLocked(dev uint64) uint64 {
	var n uint64
	for hold := range s.reserved[dev] {
		n = contract.AddBytes(n, hold.receipt.Remaining)
	}
	return n
}

func (s *sweeper) sweep(ctx context.Context, volume string, mode sweepMode, reserve *diskReservation) (uint64, error) {
	for {
		dev, err := s.sweepOnce(ctx, volume, mode, reserve)
		var wait *uncounted
		if !errors.As(err, &wait) {
			return dev, err
		}
		select {
		case <-wait.done:
		case <-ctx.Done():
			return dev, ctx.Err()
		}
	}
}

// uncounted stops a pass whose write may fit once a resumed hold is counted.
type uncounted struct{ done chan struct{} }

func (*uncounted) Error() string { return "a running job's files are still being counted" }

func (s *sweeper) sweepOnce(ctx context.Context, volume string, mode sweepMode, reserve *diskReservation) (uint64, error) {
	path := existing(volume)
	dev, err := device(path)
	if err != nil {
		return 0, err
	}
	var bytes uint64
	if reserve != nil {
		bytes = reserve.receipt.Remaining
	}
	refusal := noWriteRoom{path: path, need: bytes}
	spare, _ := ctx.Value(spareKey{}).(bool)
	// A pass that only restores the floor or the store's size is for no write of
	// production's, which asks for its own room.
	spare = spare || mode == sweepAhead || bytes == 0
	// fits also reports whether the reservation, not this volume's free
	// space, is what is short.
	fits := func() (bool, bool, error) {
		s.spaceMu.Lock()
		defer s.spaceMu.Unlock()
		if err := ctx.Err(); err != nil {
			return false, false, err
		}
		free, total, err := s.disk(path)
		if err != nil {
			return false, false, err
		}
		if reserve != nil {
			for hold := range s.reserved[dev] {
				if hold.overlaps(reserve) {
					return false, false, errReservationOverlap
				}
			}
		}
		used, pending := s.usedLocked(dev), s.pendingLocked(dev)
		if bytes == 0 {
			here, elsewhere := s.countingLocked(dev)
			pending -= here
			used -= min(used, elsewhere)
		}
		room, _, over := s.roomBeside(used, free, total)
		refusal.room = room - min(room, pending)
		refusal.kept = false
		if keep := s.keep[dev]; spare && keep > 0 && refusal.room >= keep {
			refusal.room -= keep
			refusal.kept = true
		}
		if mode == sweepAll || mode == sweepShared || over > 0 || pending > room || bytes > refusal.room ||
			mode == sweepTrim && s.lent == 0 && free < headroom(total) {
			return false, s.shortOfBudgetLocked(dev, bytes), nil
		}
		if reserve != nil {
			if err := reserve.checkNewTargets(); err != nil {
				return false, false, err
			}
			if s.reserved[dev] == nil {
				s.reserved[dev] = make(map[*diskReservation]struct{})
			}
			s.nextWrite++
			reserve.receipt.ID = s.nextWrite
			s.reserved[dev][reserve] = struct{}{}
		}
		return true, false, nil
	}
	// A foreground stage that already fits needn't wait for background
	// unlinks. Background passes recount what the store holds first.
	s.spaceMu.Lock()
	counted := s.counted
	s.spaceMu.Unlock()
	if (mode == sweepWrite || mode == sweepAhead) && counted {
		if ok, _, err := fits(); err != nil || ok {
			return dev, err
		}
	}
	s.pass.Lock()
	defer s.pass.Unlock()
	s.mu.RLock()
	owners, guard := s.owners, s.guard
	s.mu.RUnlock()
	all := s.count(owners)
	s.pruneStuck(all)
	ok, budget, err := fits()
	if err != nil || ok {
		return dev, err
	}
	if reserve != nil && reserve.noEvict {
		return dev, fail("disk", "storage_full", "", &refusal)
	}
	devices := map[string]uint64{}
	onDevice := func(e contract.CacheEntry) bool {
		d, ok := devices[e.Volume]
		if !ok {
			var err error
			if d, err = device(e.Volume); err != nil {
				return false
			}
			devices[e.Volume] = d
		}
		return d == dev
	}
	if bytes > 0 {
		s.spaceMu.Lock()
		for _, holds := range s.reserved {
			for hold := range holds {
				if hold.counting != nil {
					defer s.spaceMu.Unlock()
					if mode == sweepWrite {
						return dev, &uncounted{hold.counting}
					}
					return dev, fail("disk", "storage_full", "", &refusal)
				}
			}
		}
		s.spaceMu.Unlock()
		// Evicting for a write that still won't fit only costs other work.
		s.mu.RLock()
		needed := s.needed
		s.mu.RUnlock()
		idle := idleBytes(all, func(e contract.CacheEntry) bool {
			return mode == sweepWrite && !(spare && productionReads(needed, e)) || !protectedEntry(needed, e)
		})
		s.spaceMu.Lock()
		free, total, err := s.disk(path)
		reach, need := s.reachLocked(dev, free, total, idle), contract.AddBytes(s.pendingLocked(dev), bytes)
		// Eviction that reaches the room kept for production hands it over.
		if keep := contract.AddBytes(s.pendingLocked(dev), s.keep[dev]); spare && reach >= keep {
			need = contract.AddBytes(need, s.keep[dev])
		}
		s.spaceMu.Unlock()
		if err != nil {
			return dev, err
		}
		if need > reach {
			return dev, fail("disk", "storage_full", "", &refusal)
		}
	}
	var used uint64 // by environments that jobs are running in
	all = slices.DeleteFunc(all, func(c candidate) bool {
		if c.entry.InUse && c.entry.Environment {
			used = contract.AddBytes(used, c.entry.Bytes)
		}
		return c.entry.InUse
	})
	s.evictionOrder(all)
	if mode == sweepShared {
		if all, err = s.dropShared(path, all, used); err != nil {
			return dev, err
		}
	}
	var failed []error
	// held collects what waiting work reads. It goes only for a write
	// that needs the room, after everything else, and what production
	// needs goes last of all.
	var held, production []candidate
	removeUnchanged := func(c candidate) (bool, error) {
		// Large content-addressed stores can check the original
		// identity under their own key lock in a single lookup.
		if owner, ok := c.owner.(interface {
			RemoveIfUnchanged(context.Context, contract.CacheEntry) (bool, error)
		}); ok {
			return owner.RemoveIfUnchanged(ctx, c.entry)
		}
		for _, now := range c.owner.Entries() {
			if now == c.entry && !now.InUse {
				return true, c.owner.Remove(ctx, now.Key)
			}
		}
		return false, nil
	}
	evict := func(c candidate, remove func(candidate) (bool, error)) (bool, error) {
		if !budget && !onDevice(c.entry) {
			return false, nil // frees nothing on the volume that is short
		}
		if s.isClaimed(c.entry.Key) {
			return false, nil // by a launch that came during this pass
		}
		removed, err := remove(c)
		if err != nil {
			failed = append(failed, err)
			if ctx.Err() == nil {
				s.markStuck(c.entry)
			}
			return false, nil
		}
		if removed {
			s.forget(c.entry)
		}
		ok, b, err := fits()
		budget = b
		return ok, err
	}
	var permit contract.EvictionPermit
	for i, c := range all {
		if err := ctx.Err(); err != nil {
			return dev, err
		}
		if guard != nil && i%contract.DemandBatch == 0 {
			batch := all[i:min(i+contract.DemandBatch, len(all))]
			pairs := make([]contract.DemandPair, len(batch))
			for j, entry := range batch {
				pairs[j] = contract.DemandPair{Key: entry.entry.Key, ProtectionKey: entry.entry.ProtectionKey}
			}
			permit = guard(ctx, pairs)
		}
		ok, err := evict(c, func(c candidate) (bool, error) {
			s.mu.RLock()
			protected := protectedEntry(s.needed, c.entry)
			first := productionReads(s.needed, c.entry)
			s.mu.RUnlock()
			if guard == nil {
				if first {
					production = append(production, c)
					return false, nil
				}
				if protected {
					held = append(held, c)
					return false, nil
				}
				return true, c.owner.Remove(ctx, c.entry.Key)
			}
			removed := false
			var err error
			if permit != nil {
				err = permit(i%contract.DemandBatch, func() error {
					var err error
					removed, err = removeUnchanged(c)
					return err
				})
			}
			switch {
			case removed:
			case first:
				production = append(production, c)
			default:
				held = append(held, c)
			}
			return removed, err
		})
		if err != nil || ok {
			return dev, err
		}
	}
	if mode == sweepWrite {
		if !spare {
			held = append(held, production...)
		}
		for _, c := range held {
			if err := ctx.Err(); err != nil {
				return dev, err
			}
			ok, err := evict(c, removeUnchanged)
			if err != nil || ok {
				return dev, err
			}
		}
	}
	if reserve != nil {
		return dev, fail("disk", "storage_full", "", errors.Join(&refusal, errors.Join(failed...)))
	}
	return dev, errors.Join(failed...)
}

// headroom is the default free-space target for a worker that lends no
// reservation: 100 GB or a quarter of the volume, whichever is smaller, and
// never below the floor. A reservation replaces it.
func headroom(total uint64) uint64 {
	return max(Floor(total), cleanLine(total))
}

// cleanLine is the free space routine cleanup aims for, on workers and in the queue's store.
func cleanLine(total uint64) uint64 {
	return min(total/4, 100e9)
}

type candidate struct {
	owner contract.Evictable
	entry contract.CacheEntry
}

// count lists every entry and makes their bytes the store's measured size.
func (s *sweeper) count(owners []contract.Evictable) []candidate {
	for {
		s.spaceMu.Lock()
		published, stuck := s.published, s.stuck
		s.spaceMu.Unlock()
		var all []candidate
		var stored, pinned uint64
		for _, owner := range owners {
			for _, e := range owner.Entries() {
				stored = contract.AddBytes(stored, e.Bytes)
				e.InUse = e.InUse || s.isClaimed(e.Key)
				if e.InUse && e.Environment {
					pinned = contract.AddBytes(pinned, e.Bytes)
				}
				all = append(all, candidate{owner, e})
			}
		}
		s.mu.RLock()
		needed := s.needed
		s.mu.RUnlock()
		idle := idleBytes(all, func(e contract.CacheEntry) bool { return !stuck[stuckKey(e)] })
		spare := idleBytes(all, func(e contract.CacheEntry) bool { return !stuck[stuckKey(e)] && !productionReads(needed, e) })
		s.spaceMu.Lock()
		if published != s.published {
			// An entry became visible during this scan. Keep the accounting
			// from its rename until a scan can see the same set of entries.
			s.spaceMu.Unlock()
			continue
		}
		s.stored, s.counted, s.idle, s.spare, s.pinned = stored, true, idle, spare, pinned
		s.spaceMu.Unlock()
		s.remember(all)
		return all
	}
}

func (s *sweeper) forget(e contract.CacheEntry) {
	s.dropIdle(e, func() {
		s.stored -= min(s.stored, e.Bytes)
		s.setStuck(e, false)
	})
}

// markStuck stops counting an entry that could not be removed as room to come.
func (s *sweeper) markStuck(e contract.CacheEntry) {
	s.dropIdle(e, func() { s.setStuck(e, true) })
}

// The eviction pass also forgets failures for entries their owners removed.
// The caller holds pass, so no other pass can record an eviction failure.
func (s *sweeper) pruneStuck(all []candidate) {
	s.spaceMu.Lock()
	stuck := s.stuck
	s.spaceMu.Unlock()
	if len(stuck) == 0 {
		return
	}
	stillPresent := make(map[string]bool)
	for _, c := range all {
		if key := stuckKey(c.entry); stuck[key] {
			stillPresent[key] = true
		}
	}
	if len(stillPresent) != len(stuck) {
		s.spaceMu.Lock()
		s.stuck = stillPresent
		s.spaceMu.Unlock()
	}
}

// Caller holds spaceMu.
func (s *sweeper) setStuck(e contract.CacheEntry, stuck bool) {
	if s.stuck[stuckKey(e)] == stuck {
		return
	}
	next := maps.Clone(s.stuck) // a count may be reading the old one
	if next == nil {
		next = map[string]bool{}
	}
	if delete(next, stuckKey(e)); stuck {
		next[stuckKey(e)] = true
	}
	s.stuck = next
}

func stuckKey(e contract.CacheEntry) string { return e.Volume + "\x00" + e.Key }

// dropIdle takes e out of the idle bytes, unless it was stuck and is not in
// them, and applies change with them.
func (s *sweeper) dropIdle(e contract.CacheEntry, change func()) {
	dev, err := device(e.Volume)
	s.mu.RLock()
	production := productionReads(s.needed, e)
	s.mu.RUnlock()
	s.spaceMu.Lock()
	defer s.spaceMu.Unlock()
	if err == nil && !s.stuck[stuckKey(e)] {
		s.idle.drop(dev, e.Bytes)
		if !production {
			s.spare.drop(dev, e.Bytes)
		}
	}
	change()
}

// evictionOrder puts the entries to give up first at the front: retained
// failure files after ordinary entries, each lowest learned value first,
// then least recently used.
func (s *sweeper) evictionOrder(all []candidate) {
	value := make(map[string]float64, len(all))
	s.learnMu.Lock()
	for _, c := range all {
		value[c.entry.Key] = s.assets.Value(c.entry.Key, c.entry.Bytes, c.entry.Recreate)
	}
	s.learnMu.Unlock()
	sort.SliceStable(all, func(i, j int) bool {
		a, b := all[i].entry, all[j].entry
		if a.Failure != b.Failure {
			return !a.Failure
		}
		if value[a.Key] != value[b.Key] {
			return value[a.Key] < value[b.Key]
		}
		if !a.LastUsed.Equal(b.LastUsed) {
			return a.LastUsed.Before(b.LastUsed)
		}
		return a.Key < b.Key
	})
}

func productionReads(needed map[string]string, e contract.CacheEntry) bool {
	return needed[e.Key] == "production" || e.ProtectionKey != "" && needed[e.ProtectionKey] == "production"
}

func protectedEntry(needed map[string]string, e contract.CacheEntry) bool {
	_, exact := needed[e.Key]
	_, registered := needed[e.ProtectionKey]
	return exact || e.ProtectionKey != "" && registered
}
