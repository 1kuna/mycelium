package myce

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
	"time"

	"mycelium/internal/jobfiles"
)

// The worker has one ledger, keyed by physical filesystem rather than cache.
// Reservations charge the full remaining write until its writer joins. Bytes
// already reflected in statfs may therefore be counted twice during a transfer;
// this deliberately trades temporary admission for avoiding overcommit.
// No method is called under q.mu or from a heartbeat. Candidate callbacks use
// nonblocking cache locks, so admission never waits for another budget owner.
type workerDiskBudget struct {
	mu              sync.Mutex
	clock           Clock
	probe           func(string) (DiskReading, error)
	roots           []diskBudgetRoot
	reservations    map[string]uint64
	previous        map[string]DiskBudgetVolume
	controlGrowth   map[string]uint64
	controlPrevious map[string]uint64
	declines        map[string]diskDecline
	inventoryDir    string
	fileStoreSample fileStoreDiskSample
	// One eviction pass per volume at a time, and how long a pass that could
	// not reach its target waits before inventorying the same volume again.
	freeing   map[string]*sync.Mutex
	shortfall map[string]diskShortfall
	// Read by cache sizing under cache locks, so it has its own short lock
	// rather than waiting behind a pass that holds mu.
	foreignMu sync.Mutex
	foreign   map[string]foreignDiskUse
}

// Other users' disk use on one volume: total minus free minus the allocated
// bytes Mycelium owns there (the queue's own store counts as another user).
// Their headroom is the larger of the room to return to their highest observed
// use and their fastest observed growth between two inventories, the cadence at
// which this worker can evict. Below their peak the first covers a return to it;
// at the peak the second covers one more interval of growth. Both are measured
// since this worker started; on a host nobody else writes to, the headroom stays
// zero. A large permanent deletion by another user reserves at most the space it
// freed, so it never shrinks Mycelium below where it was before.
type foreignDiskUse struct{ current, peak, peakGrowth uint64 }

// A pass that removed everything it could and still missed target.
type diskShortfall struct {
	until  time.Time
	target uint64
}

// diskDecline is one continuous free-space decline on a volume: it starts at
// the first inventory whose free space falls below the previous one and ends
// at any inventory back at or above its starting free space. It is in memory
// only; a restart begins a new episode.
type diskDecline struct {
	since     time.Time
	free      uint64
	ownedFrom int64
}

func (f foreignDiskUse) headroom() uint64 {
	return max(f.peak-min(f.peak, f.current), f.peakGrowth)
}

// Zero for an unmeasured volume or a worker without a budget.
func (b *workerDiskBudget) foreignHeadroom(path string) uint64 {
	if b == nil {
		return 0
	}
	r, err := b.probe(path)
	if err != nil {
		return 0
	}
	return b.foreignHeadroomFor(r.Volume)
}

func (b *workerDiskBudget) foreignHeadroomFor(volume string) uint64 {
	b.foreignMu.Lock()
	defer b.foreignMu.Unlock()
	return b.foreign[volume].headroom()
}

type diskBudgetFloorKey struct{}

type diskBudgetRoot struct {
	name, path string
	candidates func(context.Context) (diskBudgetCandidateSet, error)
}

type diskBudgetCandidateSet struct {
	entries []diskBudgetCandidate
	close   func()
}

type diskBudgetCandidate struct {
	path  string
	used  time.Time
	class diskCacheClass
	// need reads who needs the entry next. Nil means nobody does. It only
	// orders eviction: evict alone decides whether the entry is in use now.
	need  func(context.Context) (diskNeed, error)
	evict func(context.Context) (bool, error)
	// Files have a cheap allocation estimate, trees are measured on demand.
	bytes uint64
	tree  bool
	bulk  bool // Package-manager pruning has no per-entry LRU or size bound.
}

type diskCacheClass uint8

const (
	// Private blobs and Go objects can be refetched or rebuilt independently.
	disposableDiskCache diskCacheClass = iota
	transferDiskCache                  // A complete verified shared input or model copy.
	preparedDiskCache                  // An installed environment requires a complete rebuild.
)

// diskNeed is who needs a cache entry next, lowest evicted first: nobody,
// queued work, then production work or a production-qualified extension.
// Paused, superseded and finished jobs need nothing. Work using an entry
// right now is not a need: the entry's own locks and the queue's custody
// check refuse its eviction.
type diskNeed uint8

const (
	diskNeedNone diskNeed = iota
	diskNeedQueued
	diskNeedProduction
	diskNeedUnknown // A failed read: the entry stays.
)

func parseDiskNeed(s string) diskNeed {
	switch s {
	case "queued":
		return diskNeedQueued
	case "production":
		return diskNeedProduction
	}
	return diskNeedNone
}

func (n diskNeed) String() string {
	switch n {
	case diskNeedQueued:
		return "queued"
	case diskNeedProduction:
		return "production"
	}
	return ""
}

// cacheLock takes a cache lock without waiting; nil means someone holds it.
func cacheLock(cache *EnvironmentCache, key string, kind int) (func(), error) {
	lock, err := cache.tryLockFile(key, os.O_CREATE|os.O_RDWR, kind)
	if err != nil || lock == nil {
		return nil, err
	}
	return func() { unlockEnvironment(lock) }, nil
}

// Public evidence contains role names and opaque volume IDs, never host paths.
type DiskBudgetVolume struct {
	ID                     string    `json:"id"`
	At                     time.Time `json:"at"`
	Roots                  []string  `json:"roots"`
	FreeBytes              uint64    `json:"free_bytes"`
	FloorBytes             uint64    `json:"floor_bytes"`
	ReservedBytes          uint64    `json:"reserved_bytes"`
	OwnedBytes             int64     `json:"owned_bytes"`
	ReclaimedBytes         uint64    `json:"reclaimed_bytes"`
	UnexplainedGrowthBytes uint64    `json:"unexplained_growth_bytes"`
	ExhaustionSeconds      *float64  `json:"exhaustion_seconds,omitempty"`
	// The current continuous decline's age and whether bytes outside
	// Mycelium's own allocation explain most of it. Sent only to queues
	// advertising workerDiskTrendProtocol.
	DecliningSeconds   float64 `json:"declining_seconds,omitempty"`
	DeclineCause       string  `json:"decline_cause,omitempty"`
	Pressure           bool    `json:"pressure,omitempty"`
	Warning            string  `json:"warning,omitempty"`
	ControlGrowthBytes uint64  `json:"control_growth_bytes"`
	// Headroom kept free for other users, and its basis (foreignDiskUse).
	// Sent only to queues advertising workerDiskHeadroomProtocol.
	ForeignBytes           uint64 `json:"foreign_bytes,omitempty"`
	ForeignPeakBytes       uint64 `json:"foreign_peak_bytes,omitempty"`
	ForeignPeakGrowthBytes uint64 `json:"foreign_peak_growth_bytes,omitempty"`
	ForeignHeadroomBytes   uint64 `json:"foreign_headroom_bytes,omitempty"`
}

func newWorkerDiskBudget(clock Clock, probe func(string) (DiskReading, error)) *workerDiskBudget {
	if probe == nil {
		probe = workerDiskProbe
	}
	return &workerDiskBudget{clock: clock, probe: probe, reservations: map[string]uint64{}, previous: map[string]DiskBudgetVolume{}, controlGrowth: map[string]uint64{}, controlPrevious: map[string]uint64{}}
}

func (b *workerDiskBudget) add(root diskBudgetRoot) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.roots = append(b.roots, root)
}

func (b *workerDiskBudget) rootSnapshot() []diskBudgetRoot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]diskBudgetRoot(nil), b.roots...)
}

func (b *workerDiskBudget) reserve(ctx context.Context, root string, need uint64, floor uint64) (func(), error) {
	if b == nil {
		return func() {}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Waiting for the ledger and reclaiming local caches is admission work, not a
	// stalled transfer. A staging caller's 30s stall budget (#306/#308) watches
	// storage I/O; one environment tree or compiler cache delete can take longer,
	// and an unrenewed pulse here timed out a 9.3 GB input with no byte copied
	// on every retry. Cancellation still stops reclaim between candidates.
	defer keepIOProgress(ctx)()
	r, err := b.probe(root)
	if err != nil || r.TotalBytes == 0 {
		return nil, errors.New("disk_headroom: filesystem measurement unavailable")
	}
	// Reclaim may have to ask the queue which jobs reference cache entries.
	// Only the final local capacity measurement and reservation share the mutex.
	hard := b.hardTarget(r, need, floor)
	if err := b.free(ctx, r.Volume, root, evictionRequest{target: b.reclaimTarget(r, need, hard), hard: hard, whole: true}); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	current, err := b.probe(root)
	if err != nil || current.Volume != r.Volume || current.TotalBytes == 0 {
		return nil, errors.New("disk_headroom: filesystem measurement unavailable")
	}
	floor = max(floor, b.admissionFloor(current, b.controlGrowth[r.Volume]))
	if err := diskReservationRefusal(current, need, floor, b.reservations[r.Volume]); err != nil {
		return nil, err
	}
	b.reservations[r.Volume] += need
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			b.reservations[r.Volume] -= need
			b.mu.Unlock()
		})
	}, nil
}

// The pulse cadence is well inside the stall budget so a watcher sampling at any
// moment sees a recent renewal.
const ioProgressKeepalive = time.Second

// keepIOProgress renews a staging caller's progress until the returned stop runs.
// Without a progress hook in ctx it does nothing.
func keepIOProgress(ctx context.Context) func() {
	progress, ok := ctx.Value(ioProgressKey{}).(func())
	if !ok {
		return func() {}
	}
	progress()
	done, joined := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(joined)
		tick := time.NewTicker(ioProgressKeepalive)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-tick.C:
				progress()
			}
		}
	}()
	return func() { close(done); <-joined; progress() }
}

func (b *workerDiskBudget) diskCommitments(volume string) (growth, reserved uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.controlGrowth[volume], b.reservations[volume]
}

// The hard floor a write may not cross: the filesystem's own margin, control
// state growth and other users' measured headroom.
func (b *workerDiskBudget) admissionFloor(r DiskReading, growth uint64) uint64 {
	return addDiskBytes(addDiskBytes(diskFreeFloor(r.TotalBytes), growth), b.foreignHeadroomFor(r.Volume))
}

func diskReservationRefusal(r DiskReading, need, floor, reserved uint64) error {
	protected := addDiskBytes(reserved, floor)
	available := r.FreeBytes - min(r.FreeBytes, protected)
	if available >= need && r.FreeBytes >= protected {
		return nil
	}
	return &stagingCapacityError{required: int64(min(need, math.MaxInt64)), available: int64(min(available, math.MaxInt64)), limit: int64(min(r.TotalBytes-min(r.TotalBytes, floor), math.MaxInt64)), capacity: "disk_free_floor"}
}

func cacheFreeFloor(total uint64) uint64 {
	return jobfiles.DiskFloor(total)
}

// sweepTarget is the free space the sweep keeps on one volume: the fleet disk
// floor (MY-58), or the hard floor plus control-state growth if larger, plus
// other users' measured headroom (at least one filesystem block, so an idle
// pass acts at the boundary) and space promised to writers.
func (b *workerDiskBudget) sweepTarget(r DiskReading) uint64 {
	growth, reserved := b.diskCommitments(r.Volume)
	floor := max(cacheFreeFloor(r.TotalBytes), addDiskBytes(diskFreeFloor(r.TotalBytes), growth))
	target := addDiskBytes(floor, max(r.BlockBytes, b.foreignHeadroomFor(r.Volume)))
	return min(r.TotalBytes, addDiskBytes(target, reserved))
}

// Keep a feasible demand even when the sweep's padded target would overflow
// the volume. The hard target is set by the admission being unblocked.
func (b *workerDiskBudget) reclaimTarget(r DiskReading, need, required uint64) uint64 {
	idle := b.sweepTarget(r)
	if required > r.TotalBytes {
		return idle
	}
	padded := addDiskBytes(idle, need)
	if padded > r.TotalBytes {
		return max(required, idle)
	}
	return max(required, padded)
}

// hardTarget is the free space a new need requires above the hard floor.
func (b *workerDiskBudget) hardTarget(r DiskReading, need, floor uint64) uint64 {
	growth, reserved := b.diskCommitments(r.Volume)
	return addDiskBytes(addDiskBytes(max(floor, b.admissionFloor(r, growth)), reserved), need)
}

// evictionRequest is one eviction request on a volume.
type evictionRequest struct {
	// The first pass frees toward target, removing at most the measured
	// shortfall because statfs may lag unlinks. Package-manager pruning has
	// no size, so it never runs in this pass.
	target uint64
	// While free space is below hard, a second pass removes caches without
	// the cap, package caches included. Zero, or more than the volume, skips it.
	hard uint64
	// Retained failures, oldest first, follow every cache nobody needs, so
	// one is taken only when those can't cover the shortfall. Only the sweep
	// has them; a writer's admission frees caches alone.
	last []diskBudgetCandidate
	// A whole entry may supply the final increment past the cap.
	whole bool
}

// free is the one eviction pass. It removes disposable bytes on one volume:
// every cache on that volume, ordered by who needs it next (diskNeed), then
// cheapest to rebuild, then least recently used; req.last follows the
// caches nobody needs. Each candidate rechecks its own locks and references
// before removal; anything unknown stays. A first pass that cannot reach its
// target waits a minute before inventorying the same volume's caches again
// for the same or a smaller target.
func (b *workerDiskBudget) free(ctx context.Context, volume, path string, req evictionRequest) error {
	r, err := b.probe(path)
	if err != nil {
		return err
	}
	if r.Volume != volume || r.TotalBytes == 0 {
		return errors.New("disk_headroom: filesystem measurement unavailable")
	}
	if req.hard > r.TotalBytes {
		req.hard = 0 // An impossible need is refused, not paid for with every cache.
	}
	short := func(r DiskReading) (target, hard bool) {
		return r.FreeBytes < min(req.target, r.TotalBytes), r.FreeBytes < req.hard
	}
	targetShort, hardShort := short(r)
	if !targetShort && !hardShort {
		return nil
	}
	b.mu.Lock()
	if b.freeing == nil {
		b.freeing, b.shortfall = map[string]*sync.Mutex{}, map[string]diskShortfall{}
	}
	lane := b.freeing[volume]
	if lane == nil {
		lane = &sync.Mutex{}
		b.freeing[volume] = lane
	}
	missed := b.shortfall[volume]
	b.mu.Unlock()
	if len(req.last) == 0 && !hardShort && req.target <= missed.target && b.clock.Now().Before(missed.until) {
		return nil
	}
	lane.Lock()
	defer lane.Unlock()
	r, err = b.probe(path)
	if err != nil || r.Volume != volume {
		return err
	}
	if targetShort, hardShort = short(r); !targetShort && !hardShort {
		return nil
	}
	reached := func(want uint64) func() (bool, error) {
		return func() (bool, error) {
			d, err := b.probe(path)
			return d.Volume != volume || d.FreeBytes >= want, err
		}
	}
	candidates, close := b.evictionCandidates(ctx, volume)
	defer close()
	sortDiskCandidates(candidates)
	candidates = append(candidates, req.last...)
	if targetShort {
		err = evictDiskCandidates(ctx, candidates, reached(req.target), roundDiskShortfall(req.target-r.FreeBytes, r.BlockBytes), req.whole)
		ok, probeErr := reached(req.target)()
		b.mu.Lock()
		if ok || probeErr != nil {
			delete(b.shortfall, volume)
		} else if req.whole { // Only a pass that may take any entry proves nothing more frees.
			b.shortfall[volume] = diskShortfall{until: b.clock.Now().Add(diskSweepInterval), target: req.target}
		}
		b.mu.Unlock()
		err = errors.Join(err, probeErr)
	}
	if req.hard > 0 {
		if ok, probeErr := reached(req.hard)(); !ok && probeErr == nil {
			err = errors.Join(err, evictDiskCandidates(ctx, candidates, reached(req.hard), 0, true))
		}
	}
	return err
}

// evictionCandidates inventories a single volume and borrows any open cache
// descriptors until the caller finishes the pass.
func (b *workerDiskBudget) evictionCandidates(ctx context.Context, volume string) ([]diskBudgetCandidate, func()) {
	var candidates []diskBudgetCandidate
	var closing []func()
	for _, root := range b.rootSnapshot() {
		if root.candidates == nil {
			continue
		}
		r, err := b.probe(root.path)
		if err != nil || r.Volume != volume {
			continue
		}
		set, err := root.candidates(ctx)
		if set.close != nil {
			closing = append(closing, set.close)
		}
		if err != nil {
			continue // Unknown/unavailable sources stay protected.
		}
		candidates = append(candidates, set.entries...)
	}
	return candidates, func() {
		for _, close := range closing {
			close()
		}
	}
}

// Cheapest to rebuild first, then least recently used.
func sortDiskCandidates(candidates []diskBudgetCandidate) {
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].class != candidates[j].class {
			return candidates[i].class < candidates[j].class
		}
		if candidates[i].used.Equal(candidates[j].used) {
			return candidates[i].path < candidates[j].path
		}
		return candidates[i].used.Before(candidates[j].used)
	})
}

// Free space is rechecked between removals. Candidates go in need order:
// every entry nobody needs, then those queued work needs, then production's,
// each tier in the given order. With a measured shortfall (limit > 0) the pass
// removes at most that many allocated bytes, skips package-manager pruning,
// which has no size, and takes an entry larger than what remains only when
// wholeEntries allows the final increment.
func evictDiskCandidates(ctx context.Context, candidates []diskBudgetCandidate, enough func() (bool, error), limit uint64, wholeEntries bool) error {
	bounded := limit > 0
	needs := make([]diskNeed, len(candidates))
	known := make([]bool, len(candidates))
	for tier := diskNeedNone; tier < diskNeedUnknown; tier++ {
		for i, candidate := range candidates {
			if err := ctx.Err(); err != nil {
				return err
			}
			if ok, err := enough(); ok || err != nil {
				return err
			}
			if !known[i] {
				known[i] = true
				if candidate.need != nil {
					if n, err := candidate.need(ctx); err != nil {
						needs[i] = diskNeedUnknown
					} else {
						needs[i] = n
					}
				}
			}
			if needs[i] != tier {
				continue
			}
			bytes := candidate.bytes
			if bounded {
				if candidate.bulk {
					continue
				}
				if candidate.tree {
					n, err := cacheEntryAllocation(ctx, candidate.path)
					if err != nil {
						continue
					}
					bytes = uint64(n)
				}
				if bytes == 0 || !wholeEntries && bytes > limit {
					continue
				}
			}
			removed, _ := candidate.evict(ctx)
			if bounded && removed {
				limit -= min(bytes, limit)
				if limit == 0 {
					return nil
				}
			}
		}
	}
	return nil
}

func roundDiskShortfall(limit, block uint64) uint64 {
	if block > 0 && limit%block != 0 {
		return addDiskBytes(limit, block-limit%block)
	}
	return limit
}

// Free-space deltas are compared with an inode-union allocation ledger;
// deletion savings always come from a fresh statfs reading rather than the
// sum of hardlinked candidate sizes.
func (b *workerDiskBudget) observeForeign(volume string, current, growth uint64) foreignDiskUse {
	b.foreignMu.Lock()
	defer b.foreignMu.Unlock()
	if b.foreign == nil {
		b.foreign = map[string]foreignDiskUse{}
	}
	f := b.foreign[volume]
	f.current, f.peak, f.peakGrowth = current, max(f.peak, current), max(f.peakGrowth, growth)
	b.foreign[volume] = f
	return f
}

// volumes groups the registered roots by physical filesystem.
func (b *workerDiskBudget) volumes() map[string][]diskBudgetRoot {
	groups := map[string][]diskBudgetRoot{}
	for _, root := range b.rootSnapshot() {
		r, err := b.probe(root.path)
		if err == nil && r.TotalBytes > 0 {
			groups[r.Volume] = append(groups[r.Volume], root)
		}
	}
	return groups
}

// inventory measures what Mycelium owns on one volume after the sweep, and
// from it other users' use, unexplained growth and any decline. Called only
// from the sweep, at its measured cadence.
func (b *workerDiskBudget) inventory(ctx context.Context, volume string, roots []diskBudgetRoot, before uint64) (DiskBudgetVolume, bool) {
	r, err := b.probe(roots[0].path)
	if err != nil {
		return DiskBudgetVolume{}, false
	}
	growth, reserved := b.diskCommitments(volume)
	v := DiskBudgetVolume{ID: identityHash(volume), At: b.clock.Now(), FreeBytes: r.FreeBytes, FloorBytes: b.sweepTarget(r), ReservedBytes: reserved, ControlGrowthBytes: growth}
	if r.FreeBytes > before {
		v.ReclaimedBytes = r.FreeBytes - before
	}
	paths := []string{}
	for _, root := range roots {
		v.Roots = append(v.Roots, root.name)
		paths = append(paths, filepath.Clean(root.path))
	}
	inventoryCtx := ctx
	ancestor := roots[0].path
	for {
		info, e := os.Stat(ancestor)
		if e == nil {
			if stat, ok := info.Sys().(*syscall.Stat_t); ok {
				inventoryCtx = context.WithValue(ctx, collectionDeviceKey{}, uint64(stat.Dev))
			}
			break
		}
		if !os.IsNotExist(e) || filepath.Dir(ancestor) == ancestor {
			break
		}
		ancestor = filepath.Dir(ancestor)
	}
	v.OwnedBytes, err = collectionAllocatedBytes(inventoryCtx, paths...)
	if err != nil {
		v.Warning = "disk_inventory_unavailable"
		return v, true
	}
	old, seen := b.previous[volume]
	if seen && v.At.After(old.At) {
		// Signed growth: Mycelium cleanup can hide a simultaneous foreign write.
		growth := float64(old.FreeBytes) - float64(v.FreeBytes) - float64(v.OwnedBytes-old.OwnedBytes)
		if growth > 0 {
			v.UnexplainedGrowthBytes = uint64(min(float64(math.MaxInt64), growth))
			v.Warning = "foreign_disk_growth"
		}
	}
	foreign := b.observeForeign(volume, r.TotalBytes-min(r.TotalBytes, addDiskBytes(r.FreeBytes, uint64(max(0, v.OwnedBytes)))), v.UnexplainedGrowthBytes)
	v.ForeignBytes, v.ForeignPeakBytes, v.ForeignPeakGrowthBytes, v.ForeignHeadroomBytes = foreign.current, foreign.peak, foreign.peakGrowth, foreign.headroom()
	// New foreign evidence can raise the target; the caller frees for it now.
	v.FloorBytes = max(v.FloorBytes, b.sweepTarget(r))
	if seen && v.At.After(old.At) {
		b.observeDecline(volume, &v, old) // Against the final floor.
	}
	v.Pressure = r.FreeBytes < v.FloorBytes // The target includes reservations.
	b.previous[volume] = v
	if b.inventoryDir != "" {
		if control, err := b.probe(b.inventoryDir); err == nil && control.Volume == volume {
			entries, err := os.ReadDir(b.inventoryDir)
			if err == nil {
				var paths []string
				for _, entry := range entries {
					if entry.Type().IsRegular() {
						paths = append(paths, filepath.Join(b.inventoryDir, entry.Name()))
					}
				}
				if size, err := collectionAllocatedBytes(ctx, paths...); err == nil {
					b.mu.Lock()
					if old, ok := b.controlPrevious[volume]; ok {
						b.controlGrowth[volume] = uint64(max(0, size-int64(old)))
					}
					b.controlPrevious[volume] = uint64(size)
					b.mu.Unlock()
				}
			}
		}
	}
	return v, true
}

// observeDecline measures the episode's average consumption rate, not one
// inventory step, so a brief stall or burst does not swing the forecast.
// exhaustion_seconds is the time to the free floor at that rate.
func (b *workerDiskBudget) observeDecline(volume string, v *DiskBudgetVolume, old DiskBudgetVolume) {
	if b.declines == nil {
		b.declines = map[string]diskDecline{}
	}
	d, ok := b.declines[volume]
	if !ok || v.FreeBytes >= d.free {
		delete(b.declines, volume)
		if old.FreeBytes <= v.FreeBytes {
			return
		}
		d = diskDecline{since: old.At, free: old.FreeBytes, ownedFrom: old.OwnedBytes}
		b.declines[volume] = d
	}
	elapsed := v.At.Sub(d.since).Seconds()
	if elapsed <= 0 {
		return
	}
	consumed := float64(d.free - v.FreeBytes)
	seconds := float64(v.FreeBytes-min(v.FreeBytes, v.FloorBytes)) / (consumed / elapsed)
	v.ExhaustionSeconds, v.DecliningSeconds = &seconds, elapsed
	v.DeclineCause = "owned_disk_growth"
	if owned := float64(v.OwnedBytes - d.ownedFrom); consumed-owned > owned {
		v.DeclineCause = "foreign_disk_growth"
	}
}
