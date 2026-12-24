package plan

import (
	"cmp"
	"iter"
	"math"
	"slices"
	"time"

	"mycelium/v7/contract"
)

// machine is one hypha's room during a pass (memory v2): per pool its slack
// S (free less every running attempt's hold, never above the ceiling less
// every commitment), CPU room by measured cores (MY-61), room in its
// storage reservation (#3372), its cards, the attempts holding it, and the
// fences heads keep on it.
type machine struct {
	machineRoom
	live         map[contract.AttemptRef]*holder
	v            *contract.MachineView
	pools        map[string]*pool
	index        int
	diskCeil     int64 // smallest reservation over its volumes
	devices      []*device
	borrower     holder // scratch room charged while checking a fence
	fences       []*fence
	block        *contract.Reason // the whole machine is withheld from new work
	scarcity     int
	started      int // this pass's starts here, numbering their holders
	cards        bool
	unified      bool
	startHeld    bool
	atReserve    bool
	released     bool // sample still includes RAM from a released attempt
	due          bool // withheld only until that reading: room is due at its next report
	overdueStops bool
}

// The scalar balances and disk commitments can be restored together.
// Disk charges copy their maps. Pool balances are debited in place.
type machineRoom struct {
	volumes         diskRoom
	cpu             float64
	jobSlots        int
	disk            int64     // smallest room in the storage reservation over its volumes
	holders         []*holder // known ends first, earliest first; unknown ends last
	setupFree       int
	builds          []string         // recipes that hold a setup permit: under way, offered or chosen by this pass
	preparationKey  string           // the last recipe this pass chose
	preparationDisk map[string]int64 // charged by this pass where volumes report no ledger, by recipe
}

type pool struct {
	ceil, slack int64
	reclaimable int64 // part of slack that is file cache the worker can't free
	reach       int64 // usable bytes after releasing all holders in the snapshot
}

type device struct {
	d    *contract.Device
	pool *pool // nil on a unified machine: its memory is the RAM pool
	ceil int64
	off  string
}

// holder is an attempt that withholds room: a live attempt or one of this
// pass's starts.
type holder struct {
	timed     bool          // uses measured solo and shared command rates
	start     time.Time     // observed or forecast process start
	overlap   time.Duration // shared time through the last sample
	job       *job          // nil when the attempt's job is not in the snapshot
	a         *contract.RunningAttempt
	tier      int
	commit    map[string]int64 // pool -> max(E, high-water)
	cores     float64
	jobSlot   bool
	devices   []string
	wholeDev  bool
	wholeHost bool
	end       time.Time // zero when the attempt has no future finish estimate
	stopping  bool
	backfill  bool // admitted as movable backfill behind a fence
	ramHold   int64
	over      int64 // RAM high-water past E (R4 order)
	pos       int
	seq       int       // this pass's start number on the machine; 0 for a live attempt
	bound     time.Time // a start's end at its duration's upper bound
	bounded   bool

	stopOverdue  bool
	forAdmission bool      // this pass ordered a save for the proposed replica set
	releaseBy    time.Time // forecast for a recorded stop or one ordered this pass
}

// ReservationBlocker returns an empty string if the held grants, including
// the one about to launch, still fit. An exited peer's bytes still count
// against measured free until the allocator returns them. The planner's
// extra wait for a post-release reading and any OS hold (Pool.Pressure)
// apply only to new placements.
func ReservationBlocker(mv *contract.MachineView, guestRAM string, devices []string) string {
	m := accountMemory(mv)
	ram := m.pools["ram"]
	switch {
	case ram == nil:
		return "the worker has no host RAM reading"
	case slices.ContainsFunc(mv.Sample.Pools, contract.Pool.AtAdmissionReserve):
		return "available RAM is at or below the launch reserve"
	case ram.slack < 0:
		return "host RAM reservations no longer fit above the launch reserve"
	case !m.heldCUDAFits(devices):
		return "shared CUDA reservations exceed immediately available RAM"
	}
	if guest := m.pools[guestRAM]; guestRAM != "" && (guest == nil || guest.slack < 0) {
		return "the guest RAM reading cannot confirm its reservations"
	}
	return ""
}

// LaunchShortfall is how much more RAM has to be free at once before a
// launch already held on devices may share a unified CUDA device.
func LaunchShortfall(mv *contract.MachineView, devices []string) uint64 {
	m := accountMemory(mv)
	if m.pools["ram"] == nil || m.heldCUDAFits(devices) {
		return 0
	}
	return uint64(-m.cudaSlack(nil))
}

// Shortfall is how much more RAM the held grants need for a launch on
// devices, and whether that has to be free at once.
func Shortfall(mv *contract.MachineView, devices []string) (short uint64, atOnce bool) {
	m := accountMemory(mv)
	if m.pools["ram"] == nil {
		return 0, false
	}
	for _, d := range mv.Inventory.Devices {
		if d.UnifiedCUDA() && slices.Contains(devices, d.ID) && m.devicePeers(d.ID, nil) > 1 {
			return uint64(max(0, -m.cudaSlack(nil))), true
		}
	}
	return uint64(max(0, -m.pools["ram"].slack)), false
}

// Room is the host RAM left for one more reservation once every held grant
// has its full commitment. Placement, launches and builds share its sums.
func Room(mv *contract.MachineView) uint64 {
	if ram := accountMemory(mv).pools["ram"]; ram != nil {
		return uint64(max(0, ram.slack))
	}
	return 0
}

// accountMemory charges a single paired reading for placement and release.
func accountMemory(mv *contract.MachineView) *machine {
	m := &machine{v: mv, pools: map[string]*pool{}}
	for _, pl := range mv.Sample.Pools {
		m.pools[pl.Name] = &pool{
			ceil:        clampBytes(pl.Ceiling()),
			slack:       clampBytes(pl.FreeBytes) - clampBytes(pl.AdmissionReserve()),
			reclaimable: clampBytes(pl.OthersCache()),
		}
		m.startHeld = m.startHeld || pl.BlocksStart()
		m.atReserve = m.atReserve || pl.AtReserve()
	}
	readings := map[contract.AttemptRef]*contract.AttemptReading{}
	for i := range mv.Sample.Attempts {
		readings[mv.Sample.Attempts[i].Ref] = &mv.Sample.Attempts[i]
	}
	// Release removes the commitment. Only a new pool reading can establish
	// how many bytes the allocator recovered.
	charged, unlisted, lent := 0.0, 0.0, 0.0
	commits := map[string]int64{}
	for i := range mv.Running {
		a := &mv.Running[i]
		reading := readings[a.Ref]
		// An exited tree with no remaining footprint in the worker's
		// reading holds no compute. Its bound attempt still owns the
		// result and any project or fan-out slot until settlement.
		if a.Exited && !a.HoldExitedCompute && !a.Inactive && reading == nil {
			continue
		}
		h := &holder{a: a, commit: map[string]int64{}, cores: a.Cores, devices: a.Devices, wholeDev: a.Whole, stopping: a.Stopping, backfill: a.Backfill}
		if reading != nil {
			h.overlap = reading.DeviceOverlap
		}
		delete(readings, a.Ref)
		for name, e := range a.Expected {
			// A listed attempt holds max(E, high-water) - footprint and
			// commits max(E, high-water); one the sample doesn't list yet
			// holds and commits its whole E (memory v2 R1).
			hold, commit := int64(e), int64(e)
			if reading != nil {
				c, held := reading.MemoryCharge(name, e)
				commit, hold = clampBytes(c), clampBytes(held)
				if name == "ram" {
					h.over = max(0, clampBytes(reading.HighWater[name])-int64(e))
				}
			}
			if name == "ram" {
				h.ramHold = hold
			}
			if pl := m.pools[name]; pl != nil {
				pl.slack -= hold
			}
			h.commit[name] = commit
			commits[name] += commit
		}
		charged += a.Cores
		if reading == nil {
			unlisted += a.Cores
		} else {
			// Cores a command was lent beyond its charge go to new work.
			if ran := mv.Sample.At.Sub(a.StartedAt).Seconds(); a.Threads > 0 && !a.Launching && ran > 0 {
				lent += max(0, min(reading.CPUSeconds/ran, float64(a.Threads))-a.Cores)
			}
		}
		m.holders = append(m.holders, h)
	}
	// The builder has no attempt reading to credit against its reservation.
	if mv.BuildRAM > 0 && m.pools["ram"] != nil {
		commits["ram"] += clampBytes(mv.BuildRAM)
		m.pools["ram"].slack -= clampBytes(mv.BuildRAM)
	}
	m.released = len(readings) > 0
	for name, pl := range m.pools {
		// Apply the slice ceiling independently to both readings. Holds
		// and modeled releases move both by the same amount thereafter.
		immediate := pl.slack - pl.reclaimable
		pl.slack = min(pl.slack, pl.ceil-commits[name])
		pl.reclaimable = max(0, pl.slack-immediate)
		pl.reach = max(0, pl.slack+commits[name])
	}
	m.cpu = min(cpuCapacity(mv)-charged, mv.Sample.FreeCPUs+lent-unlisted)
	if charged == 0 && mv.Inventory.LogicalCPUs == 1 && mv.Sample.FreeCPUs > 0 {
		// CPU is shared, not used up, and a one-core machine is never
		// measured wholly free: without this it would never get any work.
		m.cpu = 1
	}
	return m
}

func (p *pass) newMachine(mv *contract.MachineView) *machine {
	m := accountMemory(mv)
	m.volumes = newDiskRoom(mv)
	m.builds = mv.ActiveBuilds()
	m.setupFree = contract.SetupLimit(mv.SetupPermits)
	if mv.BuildRAM > 0 {
		m.setupFree-- // a canceled installer keeps its permit until it exits
	}
	m.unified = mv.Inventory.Kind.MemoryLayout == "unified"
	m.jobSlots = max(0, mv.Inventory.DarwinJobSlots-len(mv.Sample.DarwinJobsUnavailable)-mv.Sample.DarwinJobsTaken)
	m.disk, m.diskCeil = math.MaxInt64, math.MaxInt64
	for i := range mv.Inventory.Devices {
		d := &mv.Inventory.Devices[i]
		dev := &device{d: d, pool: m.pools[d.ID], ceil: int64(d.MemoryBytes), off: mv.DevicesOff[d.ID]}
		if dev.off == "" && d.Fault != "" {
			dev.off = "device fault: " + d.Fault
		}
		m.devices = append(m.devices, dev)
		m.cards = m.cards || d.Platform != "cpu"
	}
	slices.SortFunc(m.devices, func(a, b *device) int { return compareStrings(a.d.ID, b.d.ID) })
	for _, vol := range mv.Sample.Disk {
		m.disk = min(m.disk, int64(vol.RoomBytes))
		m.diskCeil = min(m.diskCeil, int64(vol.LentBytes))
	}
	for _, h := range m.holders {
		a := h.a
		if a.Launching && !a.Exited {
			m.setupFree--
		}
		h.job = p.jobs[a.Ref.Job]
		if h.stopping && !a.ReleaseBy.IsZero() {
			h.releaseBy = a.ReleaseBy
			h.stopOverdue = !p.now.Before(h.releaseBy)
			m.overdueStops = m.overdueStops || h.stopOverdue && !a.UnconfirmedCustody
		}
		h.tier = contract.JobTier(a.Class, "")
		if h.job != nil {
			h.tier = h.job.rank.tier
			if running := h.job.v.Running; running != nil && running.Ref == a.Ref {
				h.job.active = h
			}
		}
		var variant *contract.Variant
		if h.job != nil && a.Variant >= 0 && a.Variant < len(h.job.v.Variants) {
			variant = &h.job.v.Variants[a.Variant]
			if m.volumes.space != nil && !a.Exited {
				demand := setupDemand(h.job.v, h.job.v.VariantForInventory(*variant, mv.Inventory), mv, a, m.volumes.private[a.Ref])
				m.volumes = m.volumes.charge(demand)
			} else if (a.Launching || !mv.Inventory.RetainsData(0)) && !a.Exited && m.disk > 0 {
				need := h.job.v.DiskDemand(*variant, mv, a.Launching)
				m.disk -= clampBytes(need)
			}
		}
		// A tree that has exited can still hold result custody. Its account
		// has been returned or is already withheld by the cleanup sample.
		h.jobSlot = !a.Exited && m.usesDarwinJobSlot(h.job, variant) && !slices.Contains(mv.Sample.DarwinJobsUnavailable, a.Ref)
		if h.jobSlot {
			m.jobSlots--
		}
		p.describe(m, h)
	}
	for _, dev := range m.devices {
		p.forecastSharing(m, dev.d.ID)
	}
	m.sortHolders()
	m.block = p.blockOf(m)
	return m
}

// describe finds a live attempt's variant to know whether it holds its
// host whole and when it is expected to end. Whether it holds its cards
// whole is the fact its grant recorded (contract.SharesDevice).
func (p *pass) describe(m *machine, h *holder) {
	if h.job == nil {
		return
	}
	vi := h.a.Variant
	if vi < 0 || vi >= len(h.job.v.Variants) {
		return
	}
	v := &h.job.v.Variants[vi]
	h.wholeHost = v.Exclusive && v.Cards == 0
	// An overdue stop also invalidates the old run-time estimate. It
	// cannot make this route look ready ahead of an actual opening.
	if h.a.UnconfirmedCustody || h.stopOverdue {
		return
	}
	e := p.estimate(h.job, vi, m).OnDevices(h.devices)
	start := h.a.StartedAt
	if !h.a.Launching && !h.job.v.LegacyPlan {
		start = start.Add(-h.a.RunBeforeReport)
	}
	// A grant's timestamp includes no execution. Cache reports during
	// staging can change the next job's setup estimate, not this grant's.
	if h.a.Launching && !h.job.v.LegacyPlan {
		start = h.a.ForecastStart
		// A job with nothing to fetch is due to start at once. Its start is
		// overdue only when the worker could have reported it and has not.
		if start.IsZero() || p.now.After(start.Add(m.v.Allowance)) {
			return
		}
	} else if start.IsZero() {
		if e.Setup == contract.Unknown {
			return
		}
		start = p.now.Add(e.Setup)
	}
	h.start = start
	if e.DeviceTiming.Solo > 0 && e.DeviceTiming.Shared > 0 && len(h.devices) == 1 && !h.wholeDev {
		if h.job.v.LegacyPlan {
			e = h.progress(e, m.sampleThrough(p.now), m.devicePeers(h.devices[0], nil) > 1)
		} else {
			h.timed = true
		}
	}
	h.forecastEnd(e, p.now)
}

func (m *machine) sampleThrough(now time.Time) time.Time {
	if at := m.v.Sample.At; !at.IsZero() && at.Before(now) {
		return at
	}
	return now
}

// Only execution competes for device time. Treat an unknown start as
// immediate and an unknown end as continuing through the next launch.
func (h *holder) commandStart(now time.Time) time.Time {
	if a := h.a; a != nil {
		if a.Launching {
			return maxTime(now, a.ForecastStart)
		}
		return now
	}
	return maxTime(now, h.start)
}

func (h *holder) usesDevice(id string) bool {
	return (h.a == nil || !h.a.Exited) && slices.Contains(h.devices, id)
}

func (h *holder) variantIndex() int {
	if h.a != nil {
		return h.a.Variant
	}
	return h.job.started.vi
}

// A later grant may finish setup first. Walk commands in start order
// so each sees the revised ends of earlier commands, including ones
// slowed by a third grant. Memory stays charged until actual release.
func (p *pass) forecastSharing(m *machine, id string) {
	if !slices.ContainsFunc(m.holders, func(h *holder) bool { return h.timed && h.devices[0] == id }) {
		return
	}
	var commands []*holder
	for _, h := range m.holders {
		if h.usesDevice(id) {
			commands = append(commands, h)
		}
	}
	slices.SortFunc(commands, func(a, b *holder) int {
		return a.commandStart(p.now).Compare(b.commandStart(p.now))
	})
	var through time.Time
	unknown := false
	for i, h := range commands {
		if h.timed {
			start := h.commandStart(p.now)
			var peer time.Time
			if unknown || through.After(start) {
				peer = start
			} else if i+1 < len(commands) {
				peer = commands[i+1].commandStart(p.now)
			}
			e := p.estimate(h.job, h.variantIndex(), m).OnDevices(h.devices)
			h.forecastEnd(h.deviceProgress(e, m.sampleThrough(p.now), p.now, peer), p.now)
		}
		unknown = unknown || h.end.IsZero()
		through = maxTime(through, h.end)
	}
}

func (h *holder) deviceProgress(e contract.Estimate, through, now, peer time.Time) contract.Estimate {
	if !peer.IsZero() && !peer.After(now) {
		return h.progress(e, through, true)
	}
	solo := h.progress(e, through, false)
	if peer.IsZero() || !peer.Before(h.start.Add(solo.Duration)) {
		return solo
	}
	return h.progress(e, peer, true)
}

// Convert only the time spent at the other speed. A change in occupancy
// changes the rate of future work, never the work already completed.
func (h *holder) progress(e contract.Estimate, through time.Time, shared bool) contract.Estimate {
	d := e.DeviceTiming
	elapsed := max(0, through.Sub(h.start))
	overlap := min(elapsed, max(0, h.overlap))
	if shared {
		solo := elapsed - overlap
		fraction := float64(min(solo, d.Solo)) / float64(d.Solo)
		e.Duration = d.Shared - time.Duration(fraction*float64(d.Shared-d.Solo))
	} else {
		fraction := float64(min(overlap, d.Shared)) / float64(d.Shared)
		e.Duration = d.Solo + time.Duration(fraction*float64(d.Shared-d.Solo))
	}
	return e
}

// Once a live attempt outlasts its forecast, its end is unknown. Treating
// it as due now would keep a free peer waiting on every pass.
func (h *holder) forecastEnd(e contract.Estimate, now time.Time) {
	h.end = time.Time{}
	if d := expectedRun(h.job.v, e); d != contract.Unknown {
		if end := h.start.Add(d); end.After(now) {
			h.end = end
		}
	}
}

func (h *holder) unconfirmedCustody() bool { return h.a != nil && h.a.UnconfirmedCustody }

func (h *holder) releasing() bool { return h.stopping && !h.stopOverdue && !h.unconfirmedCustody() }

func (h *holder) class() string {
	if h.a != nil {
		return h.a.Class
	}
	if h.job != nil {
		return h.job.v.Class
	}
	return ""
}

func (h *holder) jobID() string {
	if h.a != nil {
		return h.a.Ref.Job
	}
	if h.job != nil {
		return h.job.v.ID
	}
	return ""
}

func (m *machine) sortHolders() {
	slices.SortStableFunc(m.holders, func(a, b *holder) int {
		return cmp.Or(compareBool(a.end.IsZero(), b.end.IsZero()), a.end.Compare(b.end))
	})
	for i, h := range m.holders {
		h.pos = i
	}
}

func compareBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return 1
	}
	return -1
}

// blockOf is what withholds the whole machine from new work, in the order
// an owner would want to hear it.
func (p *pass) blockOf(m *machine) *contract.Reason {
	mv := m.v
	var r contract.Reason
	switch {
	case mv.Off != "":
		r = p.reason(contract.ReasonMachineOff, mv.ID, nil, mv.Off)
	case mv.Silent || !mv.Fresh:
		by := p.soon(m)
		r = p.reason(contract.ReasonMachineSilent, mv.ID, &by, "")
	case mv.CustodyIncomplete:
		r = p.reason(contract.ReasonCustodyUnconfirmed, mv.ID, nil, "the worker cannot verify its launch ledger")
		r.Clears, r.Next = "the worker verifies its custody ledger", "restore access to the worker's existing custody ledger"
	case mv.Sample.DiskStale:
		by := p.soon(m)
		r = p.reason(contract.ReasonWaitingForRoom, mv.ID, &by, "awaiting a fresh disk reading")
	case m.pools["ram"] == nil || mv.Sample.MemoryStale:
		by := p.soon(m)
		r = p.reason(contract.ReasonMemoryReading, mv.ID, &by, "no current RAM reading")
	case mv.AwaitingRAM:
		by := p.soon(m)
		r = p.reason(contract.ReasonWaitingForRoom, mv.ID, &by, "awaiting a RAM reading to confirm available memory")
		r.Clears, r.Next = "a new RAM reading arrives", "wait for the next memory reading"
	case m.released:
		m.due = true
		by := p.soon(m)
		r = p.reason(contract.ReasonWaitingForRoom, mv.ID, &by, "awaiting a memory reading after release")
		r.Clears, r.Next = "a new memory reading arrives", "wait for the next memory reading"
	case (mv.Sample.Owner.Personal || mv.Inventory.Chassis == "laptop") && !mv.Lending:
		r = p.reason(contract.ReasonOwnerBusy, mv.ID, nil, "lending is off")
	case m.startHeld:
		by := p.soon(m)
		r = p.reason(contract.ReasonWaitingForRoom, mv.ID, &by, "RAM is short")
		r.Clears, r.Next = "RAM returns above the reserve and OS pressure clears", "wait for the next memory reading"
	default:
		return nil
	}
	return &r
}

// memoryUnavailable covers both lost contact and missing RAM readings.
// Neither can establish idle capacity or justify a memory stop.
func (m *machine) memoryUnavailable() bool {
	return m.block != nil && (m.block.Code == contract.ReasonMachineSilent || m.block.Code == contract.ReasonMemoryReading)
}

func (p *pass) scarcities() {
	supply := map[string]int{}
	has := make([]map[string]bool, len(p.machines))
	for i, m := range p.machines {
		has[i] = map[string]bool{}
		for _, d := range m.devices {
			if d.off != "" || m.v.Off != "" || m.v.Silent || d.d.Platform == "cpu" || has[i][d.d.Platform] {
				continue
			}
			has[i][d.d.Platform] = true
			supply[d.d.Platform]++
		}
	}
	for i, m := range p.machines {
		for platform := range has[i] {
			m.scarcity = max(m.scarcity, len(p.machines)-supply[platform])
		}
	}
}

// gone marks holders treated as released for a room question.
type gone func(*holder) bool

func endedBy(t time.Time) gone {
	return func(h *holder) bool { return !h.end.IsZero() && !h.end.After(t) }
}

func every(*holder) bool { return true }

func (m *machine) ramCapacity() int64 {
	for _, p := range m.v.Sample.Pools {
		if p.Name == "ram" {
			return clampBytes(p.Ceiling())
		}
	}
	return clampBytes(m.v.Inventory.RAMBytes)
}

func (m *machine) slack(name string, g gone) int64 {
	pl := m.pools[name]
	if pl == nil {
		return 0
	}
	s := pl.slack
	if g != nil {
		for _, h := range m.holders {
			if g(h) {
				s += h.commit[name]
			}
		}
	}
	// The worker sizes its builders from residual RAM. Preserve its strict
	// positive-slack condition for later placements. Explicit BuildRAM
	// was already charged in accountMemory.
	if name == "ram" && m.preparationKey != "" && m.v.BuildRAM == 0 && s > 0 {
		s--
	}
	return s
}

// A shared host can lend at most its slice even after every job releases.
func cpuCapacity(m *contract.MachineView) float64 {
	cores := float64(m.Inventory.LogicalCPUs)
	if m.Role == "interactive" && m.Inventory.SliceCores > 0 {
		return min(cores, m.Inventory.SliceCores)
	}
	return cores
}

func (m *machine) cores(g gone) float64 {
	c := m.cpu
	if g != nil {
		for _, h := range m.holders {
			if g(h) {
				c += h.cores
			}
		}
	}
	return c
}

func (m *machine) usesDarwinJobSlot(j *job, v *contract.Variant) bool {
	if v != nil {
		if lane, _ := m.v.Inventory.Lane(v.Target); lane.From != "" {
			return false // it runs in a guest, not as one of this Mac's job users
		}
	}
	return m.v.Inventory.DarwinJobSlots > 0 && (j == nil || j.v.Extension == "") &&
		(v == nil || v.Isolation == "" || v.Isolation == "unsandboxed")
}

func (m *machine) darwinJobSlots(g gone) int {
	slots := m.jobSlots
	if g != nil {
		for _, h := range m.holders {
			if h.jobSlot && g(h) {
				slots++
			}
		}
	}
	return slots
}

// fit is memory v2's R1 with cores and cards: the route fits when its E
// fits S on every pool it needs, its cores fit, and it gets its cards, with
// the holders g marks treated as released. It returns the cards it gets.
func (m *machine) fit(r *route, g gone) ([]string, bool) {
	if !m.fitsHost(r, g) {
		return nil, false
	}
	if r.width == 0 {
		return nil, true
	}
	ids := r.selectCards(m.freeCards(r, g))
	return ids, ids != nil
}

func (r *route) hasCardSet(cards []*device) bool {
	if !r.restrictedSets() {
		return len(cards) >= r.width
	}
	return r.selectCards(cards) != nil
}

func (r *route) selectCards(cards []*device) []string {
	if len(cards) < r.width {
		return nil
	}
	if !r.restrictedSets() {
		return cardIDs(cards[:r.width])
	}
	for set := range r.cardSets(cards) {
		return cardIDs(set)
	}
	return nil
}

func (m *machine) fitsHost(r *route, g gone) bool {
	return m.pools["ram"] != nil && m.slack("ram", g) >= r.host && m.fitsAfterHostRAM(r, g)
}

func (m *machine) fitsAfterHostRAM(r *route, g gone) bool {
	if m.cores(g)+1e-9 < r.cores {
		return false
	}
	if r.jobSlot && m.darwinJobSlots(g) < 1 {
		return false
	}
	if r.guestRAM != "" && (m.pools[r.guestRAM] == nil || m.slack(r.guestRAM, g) < r.host) {
		return false
	}
	return m.fitsSharing(r, g) && !m.crowdsCUDALaunch(r, g)
}

// A later grant must respect each resident's measured limit as well as its
// own. Use the same holders for current fit, protected openings and delivery.
func (m *machine) fitsSharing(r *route, g gone) bool {
	limit, count := r.j.v.PlacementCost.HostLimit(), 1
	for _, h := range m.holders {
		if g != nil && g(h) {
			continue
		}
		if h.wholeHost || r.wholeHost {
			return false
		}
		count++
		if h.job != nil {
			if n := h.job.v.PlacementCost.HostLimit(); n > 0 && (limit == 0 || n < limit) {
				limit = n
			}
		}
	}
	return limit == 0 || count <= limit
}

// A fence only needs to know whether enough cards fit, not their pack order.
func (m *machine) hasCards(r *route, g gone) bool {
	if r.restrictedSets() {
		return r.selectCards(m.freeCards(r, g)) != nil
	}
	needed := r.width
	for _, d := range r.cands {
		if m.cardFree(d, r, g) {
			needed--
			if needed == 0 {
				return true
			}
		}
	}
	return needed == 0
}

func cardIDs(cards []*device) []string {
	ids := make([]string, len(cards))
	for i, d := range cards {
		ids[i] = d.d.ID
	}
	// Keep logical device numbering stable across sampling and packing choices.
	slices.Sort(ids)
	return ids
}

// freeCards orders fitting cards to preserve whole cards for future work.
// Among equally occupied cards, use the smallest free slice that fits.
func (m *machine) freeCards(r *route, g gone) []*device {
	var cards []*device
	for _, d := range r.cands {
		if m.cardFree(d, r, g) {
			cards = append(cards, d)
		}
	}
	if len(cards) > 1 && !r.wholeDev {
		used := func(d *device) bool {
			return slices.ContainsFunc(m.holders, func(h *holder) bool {
				return (g == nil || !g(h)) && slices.Contains(h.devices, d.d.ID)
			})
		}
		slices.SortStableFunc(cards, func(a, b *device) int {
			return cmp.Or(compareBool(!used(a), !used(b)), cmp.Compare(m.slack(a.d.ID, g), m.slack(b.d.ID, g)))
		})
	}
	return cards
}

// cardSets tries alternative sets when a rank fence or a release decision
// distinguishes the otherwise interchangeable fitting cards.
func (r *route) cardSets(cards []*device) iter.Seq[[]*device] {
	width := r.width
	return func(yield func([]*device) bool) {
		set := make([]*device, width)
		if r.verifiedSets != nil {
			// Walk just the witnessed sets, never the power set of a host.
			available := make(map[string]*device, len(cards))
			for _, d := range cards {
				available[d.d.ID] = d
			}
		next:
			for _, ids := range r.verifiedSets {
				for i, id := range ids {
					if set[i] = available[id]; set[i] == nil {
						continue next
					}
				}
				if !yield(set) {
					break
				}
			}
			return
		}
		var walk func(int, int) bool
		walk = func(from, chosen int) bool {
			if chosen == width {
				if len(r.failedSets) != 0 && r.failedSet(cardIDs(set)) {
					return true
				}
				return yield(set)
			}
			for i := from; i <= len(cards)-(width-chosen); i++ {
				set[chosen] = cards[i]
				if !walk(i+1, chosen+1) {
					return false
				}
			}
			return true
		}
		walk(0, 0)
	}
}

// A shared CUDA start cannot rely on reclaiming the host file cache.
// A solitary command can still use the normal available-RAM budget.
func (m *machine) cudaSlack(g gone) int64 {
	ram := m.pools["ram"]
	if ram == nil {
		return 0
	}
	return m.slack("ram", g) - ram.reclaimable
}

// The worker checks immediate RAM across all grants before a shared CUDA
// launch. A later grant (even CPU-only) must leave that check satisfiable.
// Once both commands have started they can use ordinary host accounting.
func (m *machine) crowdsCUDALaunch(r *route, g gone) bool {
	ram := m.pools["ram"]
	if ram == nil || ram.reclaimable == 0 || len(m.holders) < 2 || r.j.v.LegacyPlan || m.cudaSlack(g) >= r.host {
		return false
	}
	for _, d := range m.v.Inventory.Devices {
		if !d.UnifiedCUDA() || m.devicePeers(d.ID, g) < 2 {
			continue
		}
		for _, h := range m.holders {
			// A stop order alone doesn't establish that staging ended.
			if (h.a == nil || h.a.Launching) && h.usesDevice(d.ID) && (g == nil || !g(h)) {
				return true
			}
		}
	}
	return false
}

// noServer says whether r would find no GPU server to start on at d.
func (m *machine) noServer(d *device, r *route) bool {
	return d.d.UnifiedCUDA() && !r.j.v.NoGPUServer && contract.UsesGPUServer(r.j.v.Class, r.wholeDev) &&
		slices.ContainsFunc(m.v.Sample.Pools, func(p contract.Pool) bool { return p.NoGPUServer })
}

// A resend or local launch is already in holders and charged to slack.
func (m *machine) heldCUDAFits(devices []string) bool {
	if len(devices) == 0 || m.cudaSlack(nil) >= 0 {
		return true
	}
	for _, d := range m.v.Inventory.Devices {
		if !d.UnifiedCUDA() || !slices.Contains(devices, d.ID) {
			continue
		}
		if m.devicePeers(d.ID, nil) > 1 {
			return false
		}
	}
	return true
}

func (m *machine) cardFree(d *device, r *route, g gone) bool {
	if m.noServer(d, r) {
		return false
	}
	for _, h := range m.holders {
		if (g == nil || !g(h)) && slices.Contains(h.devices, d.d.ID) {
			if !contract.SharesDevice(h.wholeDev, r.wholeDev) || d.d.UnifiedCUDA() && m.cudaSlack(g) < r.host {
				return false
			}
		}
	}
	need := r.cardPeak(d.pool)
	if st := r.grant; st != nil {
		if !st.Whole {
			need = clampBytes(st.Expected[d.d.ID])
		} else if peak, ok := st.WholePeaks[d.d.ID]; ok {
			need = clampBytes(peak)
		}
	}
	return d.d.Unified || d.pool != nil && m.slack(d.d.ID, g) >= need
}

// reclaimable reports a live lower-ranked movable backfill holder that r's
// head can stop immediately once real blockers finish.
func (p *pass) reclaimable(r *route, h *holder) bool {
	if !h.backfill {
		return false
	}
	_, ok := p.cause(r.j, h, false)
	return ok
}

// immovableInteractive reports a running open-ended interactive resident that
// r's job cannot preempt or rank-move. Lower-tier work that cannot fit beside
// it does not fence the machine's remaining room.
func (p *pass) immovableInteractive(r *route, h *holder) bool {
	if h.class() != "interactive" || h.stopping && !h.stopOverdue || !h.end.IsZero() {
		return false
	}
	_, movable := p.cause(r.j, h, false)
	return !movable
}

// When the host already fits, only holders on candidate devices can
// affect the remaining device shortage. Host memory can span all cards.
func (r *route) usesCandidateDevice(h *holder) bool {
	return slices.ContainsFunc(r.cands, func(d *device) bool {
		return slices.Contains(h.devices, d.d.ID)
	})
}

func (p *pass) interactiveResidents(r *route) []string {
	var ids []string
	deviceOnly := !r.j.v.LegacyPlan && r.m.fitsHost(r, p.releasable(r))
	for _, h := range r.m.holders {
		if deviceOnly && !r.usesCandidateDevice(h) {
			continue
		}
		if p.immovableInteractive(r, h) {
			if id := h.jobID(); id != "" && !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
	}
	slices.Sort(ids)
	return ids
}

// releasedBy marks every holder expected to end by until plus any lower-ranked
// movable backfill holder r's head will reclaim at its start.
func (p *pass) releasedBy(r *route, until time.Time) gone {
	ends := endedBy(until)
	return func(h *holder) bool { return ends(h) || p.reclaimable(r, h) }
}

// earliest is R3's t*: the first time S, plus the commitments of real blockers
// expected to end by then (and any reclaimable movable backfill), covers the
// route. If releasing only reclaimable backfill already makes r fit, earliest
// returns unknown so makeRoom reclaims them immediately instead of fencing.
func (p *pass) earliest(r *route) (time.Time, []string, gone, bool) {
	m := r.m
	reclaim := func(h *holder) bool { return p.reclaimable(r, h) }
	if _, ok := m.fit(r, reclaim); ok {
		return time.Time{}, nil, nil, false
	}
	for i, blocker := range m.holders {
		if blocker.end.IsZero() {
			break
		}
		if p.reclaimable(r, blocker) {
			continue
		}
		g := func(h *holder) bool { return h.pos <= i || p.reclaimable(r, h) }
		if cards, ok := m.fit(r, g); ok {
			return blocker.end, cards, g, true
		}
	}
	return time.Time{}, nil, nil, false
}

func (p *pass) take(r *route, cards []string) *holder {
	h := &holder{}
	p.hold(r, cards, h, true)
	p.trackStart(r, h)
	return h
}

// A replica preview shares the placement forecast with a grant, but
// cannot begin setup until the displaced attempt has actually released.
func (p *pass) trackStart(r *route, h *holder) {
	m := r.m
	m.started++
	h.backfill = r.backfill
	h.bound, h.bounded = r.upper(p.now)
	if r.est.Setup != contract.Unknown {
		h.start = p.now.Add(r.est.Setup)
		h.forecastEnd(r.est, p.now)
		h.timed = !r.j.v.LegacyPlan && len(h.devices) == 1 && !h.wholeDev &&
			r.est.DeviceTiming.Solo > 0 && r.est.DeviceTiming.Shared > 0
	}
	r.devices = h.devices
	r.j.started = r
	for _, id := range h.devices {
		if !r.j.v.LegacyPlan {
			p.forecastSharing(m, id)
		} else if !h.start.IsZero() && m.devicePeers(id, nil) == 2 {
			p.legacySharing(m, id, h)
		}
	}
	m.sortHolders()
}

// Replay the original transition when the second holder was admitted.
func (p *pass) legacySharing(m *machine, id string, added *holder) {
	for _, h := range m.holders {
		if h == added || len(h.devices) != 1 || h.devices[0] != id || h.wholeDev || !h.end.After(maxTime(p.now, added.start)) {
			continue
		}
		e := p.estimate(h.job, h.variantIndex(), m).OnDevices(h.devices)
		if e.DeviceTiming.Solo > 0 && e.DeviceTiming.Shared > 0 {
			h.forecastEnd(h.progress(e, added.start, true), p.now)
		}
	}
}

type placement struct {
	m     *machine
	h     *holder
	prior machineRoom
}

// Real and simulated placements spend the same room. Forecasts use
// the same charge without a setup permit. A peer can hold slots alone.
func (p *pass) hold(r *route, cards []string, h *holder, setup bool) placement {
	m := r.m
	charge := placement{m: m, h: h}
	p.countRunning(r.j.v, 1)
	if m == nil {
		h.job = r.j
		return charge
	}
	charge.prior = m.machineRoom
	if setup {
		m.setupFree--
	}
	charges := h.commit
	if charges == nil {
		charges = map[string]int64{}
	}
	clear(charges)
	r.charge(charges, cards)
	*h = holder{job: r.j, tier: r.j.rank.tier, commit: charges, ramHold: r.host, cores: r.cores, devices: cards,
		wholeDev: r.wholeDev, wholeHost: r.wholeHost, seq: m.started + 1, jobSlot: r.jobSlot}
	if m.volumes.space != nil {
		m.volumes = m.volumes.charge(r.writes)
	} else {
		m.disk -= r.scratch
	}
	for name, n := range h.commit {
		if pl := m.pools[name]; pl != nil {
			pl.slack -= n
		}
	}
	m.cpu -= h.cores
	if h.jobSlot {
		m.jobSlots--
	}
	m.holders = append(m.holders, h)
	return charge
}

func (p *pass) restore(spent ...placement) {
	for i := len(spent) - 1; i >= 0; i-- {
		c := &spent[i]
		p.countRunning(c.h.job.v, -1)
		if c.m != nil {
			for name, n := range c.h.commit {
				if pl := c.m.pools[name]; pl != nil {
					pl.slack += n
				}
			}
			c.m.machineRoom = c.prior
		}
	}
}

// release is the set of hs whose release beside what g already marks makes
// r fit, over each viable card set: holders on the other cards stay
// unless r is short of the host room they free. Between sets it takes
// the one whose most important holder is in the least important tier (MY-30:
// never a higher tier when lower ones free the room), then the fewest, then
// the one earliest in hs's order.
func (m *machine) release(r *route, g gone, hs []*holder) ([]*holder, bool) {
	if r.width == 0 {
		return m.releaseOn(r, g, hs)
	}
	pos := make(map[*holder]int, len(hs))
	for i, h := range hs {
		pos[h] = i
	}
	all := func(h *holder) bool {
		_, in := pos[h]
		return in || g != nil && g(h)
	}
	var best []*holder
	found := false
	on := *r
	for set := range r.cardSets(m.freeCards(r, all)) {
		on.cands = set
		got, ok := m.releaseOn(&on, g, hs)
		if ok && (!found || cmp.Or(cmp.Compare(top(best), top(got)), cmp.Compare(len(got), len(best)),
			slices.CompareFunc(got, best, func(a, b *holder) int { return pos[a] - pos[b] })) < 0) {
			best, found = got, true
		}
		if found && len(best) == 0 {
			break
		}
	}
	return best, found
}

// top is the most important tier in hs (the lowest number); none is below
// every tier.
func top(hs []*holder) int {
	t := math.MaxInt
	for _, h := range hs {
		t = min(t, h.tier)
	}
	return t
}

// releaseOn first limits displacement to the least important tiers that
// can supply the room. Within those tiers it drops every unnecessary member
// of the stop set. A shortage confined to one card can minimize the stop
// count by reclaiming the largest commitments first.
func (m *machine) releaseOn(r *route, g gone, hs []*holder) ([]*holder, bool) {
	out := map[*holder]bool{}
	freed := func(h *holder) bool { return out[h] || g != nil && g(h) }
	fits := func() bool { _, ok := m.fit(r, freed); return ok }
	if fits() {
		return nil, true
	}
	n := 0
	for n < len(hs) && !fits() {
		for t := hs[n].tier; n < len(hs) && hs[n].tier == t; n++ {
			out[hs[n]] = true
		}
	}
	if !fits() {
		return nil, false
	}
	clear(out)
	var set []*holder
	for _, h := range hs[:n] {
		if fits() {
			break
		}
		out[h] = true
		set = append(set, h)
	}
	for i := len(set) - 2; i >= 0; i-- {
		out[set[i]] = false
		if fits() {
			set = slices.Delete(set, i, i+1)
		} else {
			out[set[i]] = true
		}
	}
	if len(r.cands) == 1 && !r.wholeHost && r.guestRAM == "" && m.slack("ram", g) >= r.host && m.cores(g)+1e-9 >= r.cores {
		card := r.cands[0].d.ID
		on := slices.Clone(hs[:n])
		slices.SortStableFunc(on, func(a, b *holder) int {
			return cmp.Or(compareBool(b.wholeHost, a.wholeHost), cmp.Compare(b.commit[card], a.commit[card]))
		})
		clear(out)
		var fewer []*holder
		for _, h := range on {
			out[h] = true
			fewer = append(fewer, h)
			if len(fewer) >= len(set) {
				break
			}
			if fits() {
				slices.SortFunc(fewer, func(a, b *holder) int { return slices.Index(hs, a) - slices.Index(hs, b) })
				return fewer, true
			}
		}
	}
	return set, true
}

// fence keeps a machine's room for a head until its earliest start (R3).
// The room is the head's route under the one room model, fit: whatever
// lower-ranked work starts must leave the head able to fit at its start,
// on the devices it can use and the host room it needs, or be movable
// backfill reclaimed as soon as real blockers finish.
type fence struct {
	opening     *contract.Opening
	head        *job
	r           *route
	until       time.Time
	known       bool
	dur         time.Duration // the head's expected duration, for behind_higher's bound
	gone        map[*holder]bool
	realBlocker bool // at least one awaited holder is neither releasing nor movable backfill
	seq         int  // starts numbered after this are the fence's backfill
	need        map[string]int64
	cores       float64
}

// fenceFor builds the fence for a head on route r: g marks what will have
// released by its start.
func (m *machine) fenceFor(r *route, until time.Time, known bool, g gone) *fence {
	f := &fence{head: r.j, r: r, until: until, known: known && r.missing == nil, dur: r.est.Duration, gone: map[*holder]bool{},
		seq: m.started, need: r.need(r.devices), cores: r.cores}
	pending := func(h *holder) bool { return h.releasing() || h.backfill && !h.stopOverdue }
	for _, h := range m.holders {
		if g(h) {
			f.gone[h] = true
			if !pending(h) {
				f.realBlocker = true
			}
		}
	}
	if f.realBlocker {
		withoutBlockers := func(h *holder) bool { return f.gone[h] && pending(h) }
		_, alreadyReleasing := m.fit(r, withoutBlockers)
		f.realBlocker = !alreadyReleasing
	}
	return f
}

// released says whether h has released by the head's start: a holder from
// before the fence as the fence found it, a backfill when it is movable
// backfill or its upper bound ends before a known start.
func (f *fence) released(h *holder) bool {
	if h.seq > f.seq {
		return h.backfill || f.known && h.bounded && !h.bound.After(f.until)
	}
	return f.gone[h]
}

// Routine work can still use spare capacity during an environment build.
// A resident has no scheduled end and would owe a drain as soon as it loads.
func (f *fence) protects(j *job) bool {
	return f.head.rank.compare(j.rank) < 0 && (f.r.missing == nil || j.v.Replica)
}

func (p *pass) movableBackfill(r *route, f *fence, start time.Time) bool {
	if !r.fits || !f.realBlocker {
		return false
	}
	jv := r.j.v
	if r.j.rank.tier <= f.head.rank.tier || jv.Class == "production" || jv.Class == "interactive" {
		return false
	}
	// A movable borrower must also be eligible for reclaim.
	if !jv.Resumable && !permitsRestart(f.head.v, jv) {
		return false
	}
	if f.known {
		if jv.Resumable {
			if !f.until.After(start.Add(p.moveCost(jv, r.m.v.ID))) {
				return false
			}
		} else {
			if r.est.Duration != contract.Unknown && r.est.Setup != contract.Unknown {
				if start.Add(r.est.Setup + r.est.Duration).After(f.until) {
					return false
				}
			} else if !f.until.After(start.Add(r.m.v.Allowance)) {
				return false
			}
		}
	}
	return true
}
