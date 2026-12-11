package plan

import (
	"cmp"
	"iter"
	"maps"
	"math"
	"slices"
	"time"

	"mycelium/v7/contract"
)

// machine is one hypha's room during a pass (memory v2): per pool its slack
// S (free less every running attempt's hold, never above the ceiling less
// every commitment), CPU room by measured cores (MY-61), disk headroom
// above the floor (MY-58), its cards, the attempts holding it, and the
// fences heads keep on it.
type machine struct {
	v         *contract.MachineView
	pools     map[string]*pool
	cpu       float64
	jobSlots  int
	disk      int64 // smallest headroom above the floor over its volumes
	diskCeil  int64 // smallest total above the floor
	devices   []*device
	holders   []*holder // known ends first, earliest first; unknown ends last
	borrower  holder    // scratch room charged while checking a fence
	fences    []*fence
	block     *contract.Reason // the whole machine is withheld from new work
	scarcity  int
	openings  int
	started   int // this pass's starts here, numbering their holders
	cards     bool
	unified   bool
	startHeld bool
	atReserve bool
	released  bool // sample still includes RAM from a released attempt
}

type pool struct {
	ceil, slack int64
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
	job       *job // nil when the attempt's job is not in the snapshot
	a         *contract.RunningAttempt
	tier      int
	commit    map[string]int64 // pool -> max(E, high-water)
	cores     float64
	jobSlot   bool
	devices   []string
	wholeDev  bool
	wholeHost bool
	end       time.Time
	ends      bool
	stopping  bool
	backfill  bool // admitted as movable backfill behind a fence
	ramHold   int64
	over      int64 // RAM high-water past E (R4 order)
	pos       int
	seq       int       // this pass's start number on the machine; 0 for a live attempt
	bound     time.Time // a start's end at its duration's upper bound
	bounded   bool
}

func (p *pass) newMachine(mv *contract.MachineView) *machine {
	m := &machine{v: mv, pools: map[string]*pool{}, unified: mv.Inventory.Kind.MemoryLayout == "unified",
		jobSlots: max(0, mv.Inventory.DarwinJobSlots-len(mv.Sample.DarwinJobsUnavailable)), disk: math.MaxInt64, diskCeil: math.MaxInt64}
	for _, pl := range mv.Sample.Pools {
		m.pools[pl.Name] = &pool{ceil: clampBytes(pl.Ceiling()), slack: clampBytes(pl.FreeBytes) - clampBytes(pl.ReserveBytes)}
		m.startHeld = m.startHeld || pl.BlocksStart()
		m.atReserve = m.atReserve || pl.AtReserve()
	}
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
		m.disk = min(m.disk, int64(vol.FreeBytes)-int64(vol.FloorBytes))
		m.diskCeil = min(m.diskCeil, int64(vol.TotalBytes)-int64(vol.FloorBytes))
	}
	readings := map[contract.AttemptRef]*contract.AttemptReading{}
	for i := range mv.Sample.Attempts {
		readings[mv.Sample.Attempts[i].Ref] = &mv.Sample.Attempts[i]
	}
	// Release removes the commitment. Only a new pool reading can establish
	// how many bytes the allocator recovered.
	charged, unlisted := 0.0, 0.0
	commits := map[string]int64{}
	for i := range mv.Running {
		a := &mv.Running[i]
		h := &holder{job: p.jobs[a.Ref.Job], a: a, commit: map[string]int64{}, cores: a.Cores, devices: a.Devices, wholeDev: a.Whole, stopping: a.Stopping, backfill: a.Backfill}
		h.tier = p.s.Policy.Tier("", a.Class)
		if h.job != nil {
			h.tier = h.job.rank.tier
		}
		var variant *contract.Variant
		if h.job != nil && a.Variant >= 0 && a.Variant < len(h.job.v.Variants) {
			variant = &h.job.v.Variants[a.Variant]
		}
		// A tree that has exited can still hold result custody. Its account
		// has been returned or is already withheld by the cleanup sample.
		h.jobSlot = !a.Exited && m.usesDarwinJobSlot(h.job, variant) && !slices.Contains(mv.Sample.DarwinJobsUnavailable, a.Ref)
		if h.jobSlot {
			m.jobSlots--
		}
		reading := readings[a.Ref]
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
		}
		p.describe(m, h)
		m.holders = append(m.holders, h)
	}
	m.released = len(readings) > 0
	for name, pl := range m.pools {
		pl.slack = min(pl.slack, pl.ceil-commits[name])
		pl.reach = max(0, pl.slack+commits[name])
	}
	cores := float64(mv.Inventory.LogicalCPUs)
	if mv.Role == "interactive" && mv.Inventory.SliceCores > 0 {
		cores = min(cores, mv.Inventory.SliceCores) // a shared host lends only its slice
	}
	m.cpu = min(cores-charged, mv.Sample.FreeCPUs-unlisted)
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
	if h.a.UnconfirmedCustody || h.a.Inactive {
		return
	}
	if h.stopping {
		if m.v.Fresh && p.now.Before(h.a.ReleaseBy) {
			h.end, h.ends = h.a.ReleaseBy, true
		}
		return
	}
	e := p.estimate(h.job, vi, m)
	start := h.a.StartedAt
	if start.IsZero() {
		if e.Setup == contract.Unknown {
			return
		}
		start = p.now.Add(e.Setup)
	}
	if d := expectedRun(h.job.v, e); d != contract.Unknown {
		h.end, h.ends = later(start.Add(d), p.now), true
	}
}

func (h *holder) unconfirmedCustody() bool { return h.a != nil && h.a.UnconfirmedCustody }

func (h *holder) releasing(j *job) bool {
	return h.stopping && h.ends && (j.v.AbsoluteStartBy == nil || !h.end.After(*j.v.AbsoluteStartBy))
}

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

func later(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}

func (m *machine) sortHolders() {
	slices.SortStableFunc(m.holders, func(a, b *holder) int {
		return cmp.Or(compareBool(!a.ends, !b.ends), a.end.Compare(b.end))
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
	case m.pools["ram"] == nil || mv.Sample.MemoryStale:
		by := p.soon(m)
		r = p.reason(contract.ReasonMemoryReading, mv.ID, &by, "no current RAM reading")
	case mv.AwaitingRAM:
		by := p.soon(m)
		r = p.reason(contract.ReasonWaitingForRoom, mv.ID, &by, "awaiting a RAM reading after a memory stop")
		r.Clears, r.Next = "a new RAM reading arrives", "wait for the next memory reading"
	case m.released:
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

func endedBy(t time.Time) gone { return func(h *holder) bool { return h.ends && !h.end.After(t) } }

func every(*holder) bool { return true }

func (m *machine) ramCapacity() int64 {
	for _, p := range m.v.Sample.Pools {
		if p.Name == "ram" {
			return clampBytes(p.CapacityBytes - min(p.CapacityBytes, p.ReserveBytes))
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
	return s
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

// fits reports whether r fits on m with the holders g marks treated as
// released, without allocating or sorting a candidate card slice.
func (m *machine) fits(r *route, g gone) bool {
	if m.pools["ram"] == nil || m.slack("ram", g) < r.host || m.cores(g)+1e-9 < r.cores {
		return false
	}
	if r.jobSlot && m.darwinJobSlots(g) < 1 {
		return false
	}
	if r.guestRAM != "" && (m.pools[r.guestRAM] == nil || m.slack(r.guestRAM, g) < r.host) {
		return false
	}
	for _, h := range m.holders {
		if g != nil && g(h) {
			continue
		}
		if h.wholeHost || r.wholeHost {
			return false
		}
	}
	if r.width == 0 {
		return true
	}
	free := 0
	for _, d := range r.cands {
		if m.cardFree(d, r, g) {
			free++
			if free == r.width {
				return true
			}
		}
	}
	return false
}

// fit is memory v2's R1 with cores and cards: the route fits when its E
// fits S on every pool it needs, its cores fit, and it gets its cards, with
// the holders g marks treated as released. It returns the cards it gets.
func (m *machine) fit(r *route, g gone) ([]string, bool) {
	if !m.fits(r, g) {
		return nil, false
	}
	if r.width == 0 {
		return nil, true
	}
	if len(r.cands) == r.width {
		return cardIDs(r.cands), true
	}
	cards := m.freeCards(r, g)
	if len(cards) < r.width {
		return nil, false
	}
	return cardIDs(cards[:r.width]), true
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
	if len(cards) > r.width && len(cards) > 1 && !r.wholeDev {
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
func cardSets(cards []*device, width int) iter.Seq[[]*device] {
	return func(yield func([]*device) bool) {
		set := make([]*device, width)
		var walk func(int, int) bool
		walk = func(from, chosen int) bool {
			if chosen == width {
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

func (m *machine) cardFree(d *device, r *route, g gone) bool {
	for _, h := range m.holders {
		if (g == nil || !g(h)) && !contract.SharesDevice(h.wholeDev, r.wholeDev) && slices.Contains(h.devices, d.d.ID) {
			return false
		}
	}
	return d.d.Unified || d.pool != nil && m.slack(d.d.ID, g) >= r.cardPeak(d.pool)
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
	if h.class() != "interactive" || h.stopping || h.ends {
		return false
	}
	_, movable := p.cause(r.j, h, false)
	return !movable
}

func (p *pass) interactiveResidents(r *route) []string {
	var ids []string
	for _, h := range r.m.holders {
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
	return func(h *holder) bool {
		return h.ends && (!h.stopping || h.releasing(r.j)) && !h.end.After(until) || p.reclaimable(r, h)
	}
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
	for k := 1; k <= len(m.holders); k++ {
		if !m.holders[k-1].ends {
			break
		}
		if p.reclaimable(r, m.holders[k-1]) {
			continue
		}
		g := p.releasedBy(r, m.holders[k-1].end)
		if cards, ok := m.fit(r, g); ok {
			return later(m.holders[k-1].end, p.now), cards, g, true
		}
	}
	return time.Time{}, nil, nil, false
}

// take debits a route's room as a holder of this pass.
func (p *pass) take(j *job, r *route, cards []string) *holder {
	m := r.m
	m.started++
	h := r.holder(cards, p.now, m.started)
	h.job, h.tier = j, j.rank.tier
	m.hold(h)
	m.disk -= r.scratch
	if d := expectedRun(j.v, r.est); d != contract.Unknown && r.est.Setup != contract.Unknown {
		h.end, h.ends = p.now.Add(r.est.Setup).Add(d), true
	}
	m.sortHolders()
	r.devices = cards
	p.running[j.v.Project]++
	if j.v.Group != "" {
		p.group[j.v.Group]++
	}
	j.started = r
	return h
}

// holder is the room the route would hold on cards, started at start, as
// start number seq on its machine.
func (r *route) holder(cards []string, start time.Time, seq int) *holder {
	h := &holder{commit: r.need(cards), cores: r.cores, devices: cards, wholeDev: r.wholeDev, wholeHost: r.wholeHost, backfill: r.backfill, seq: seq, jobSlot: r.jobSlot}
	h.ramHold = h.commit["ram"]
	h.bound, h.bounded = r.upper(start)
	return h
}

// hold debits a holder's room; unhold gives back the last one held.
func (m *machine) hold(h *holder) {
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
}

func (m *machine) unhold(h *holder) {
	for name, n := range h.commit {
		if pl := m.pools[name]; pl != nil {
			pl.slack += n
		}
	}
	m.cpu += h.cores
	if h.jobSlot {
		m.jobSlots++
	}
	m.holders = m.holders[:len(m.holders)-1]
}

type releasePlan struct {
	victims    []*holder
	cards      []string
	claimed    map[*holder]bool
	until      time.Time
	ramSlack   int64
	coresSlack float64
}

func compareFloat(a, b float64) int {
	switch {
	case a+1e-9 < b:
		return -1
	case b+1e-9 < a:
		return 1
	default:
		return 0
	}
}

// planRelease chooses the release set over each viable card set: holders on
// other cards stay unless r is short of the host room they free. Between sets
// it takes the one whose most important new stop is in the least important
// tier (MY-30: zero new stops beats any new stop), then the fewest new stops,
// then the earliest in hs's order, then the earliest release time of the
// claimed forecasts, then the fewest claimed forecasts, then the smallest
// claimed release footprint (RAM, then cores) so other production work or
// non-delaying backfill gets the rest.
func (m *machine) planRelease(r *route, g gone, hs []*holder, admit func(*route, gone) bool) (releasePlan, bool) {
	if r.width == 0 {
		victims, ok := m.releaseOn(r, g, hs, admit)
		if !ok {
			return releasePlan{}, false
		}
		claimed, until, ramSlack, coresSlack := m.claimRelease(r, g, victims, admit)
		return releasePlan{victims: victims, claimed: claimed, until: until, ramSlack: ramSlack, coresSlack: coresSlack}, true
	}
	if best, ok := m.planZeroStop(r, g, admit); ok {
		return best, true
	}
	if len(hs) == 0 {
		return releasePlan{}, false
	}
	pos := make(map[*holder]int, len(hs))
	for i, h := range hs {
		pos[h] = i
	}
	all := func(h *holder) bool {
		_, in := pos[h]
		return in || g != nil && g(h)
	}
	avail := m.freeCards(r, all)
	if admit != nil {
		avail = m.unclaimedCards(r, avail, all)
	}
	if len(avail) < r.width {
		return releasePlan{}, false
	}
	var best releasePlan
	found := false
	on := *r
	for set := range cardSets(avail, r.width) {
		on.cands = set
		on.devices = cardIDs(set)
		got, ok := m.releaseOn(&on, g, hs, admit)
		if !ok {
			continue
		}
		victimCmp := 0
		if found {
			victimCmp = cmp.Or(
				cmp.Compare(top(best.victims), top(got)),
				cmp.Compare(len(got), len(best.victims)),
				slices.CompareFunc(got, best.victims, func(a, b *holder) int { return pos[a] - pos[b] }),
			)
			if victimCmp > 0 {
				continue
			}
		}
		claimed, until, ramSlack, coresSlack := m.claimRelease(&on, g, got, admit)
		cand := releasePlan{victims: got, cards: on.devices, claimed: claimed, until: until, ramSlack: ramSlack, coresSlack: coresSlack}
		if !found || cmp.Or(
			victimCmp,
			cand.until.Compare(best.until),
			cmp.Compare(len(cand.claimed), len(best.claimed)),
			cmp.Compare(cand.ramSlack, best.ramSlack),
			compareFloat(cand.coresSlack, best.coresSlack),
		) < 0 {
			best, found = cand, true
		}
	}
	return best, found
}

// planZeroStop finds the best card set needing zero new stops (using only
// forecasts in g). Scanning distinct forecast deadlines in ascending order
// finds the earliest feasible start first, and an exact bound on claim count
// and claimed footprint stops the search once the incumbent cannot be beaten.
func (m *machine) planZeroStop(r *route, g gone, admit func(*route, gone) bool) (releasePlan, bool) {
	base := *r
	if admit != nil {
		base.cands = m.unclaimedCards(r, r.cands, g)
		if len(base.cands) < r.width {
			return releasePlan{}, false
		}
	}
	if !m.fits(&base, g) {
		return releasePlan{}, false
	}
	deadlines := []time.Time{{}}
	for _, h := range m.holders {
		if g != nil && g(h) && h.ends {
			if len(deadlines) == 1 || !h.end.Equal(deadlines[len(deadlines)-1]) {
				deadlines = append(deadlines, h.end)
			}
		}
	}
	ramDeficit := max(int64(0), r.host-m.slack("ram", nil))
	coreDeficit := max(0.0, r.cores-m.cores(nil))
	on := base
	for idx, t := range deadlines {
		gt := func(h *holder) bool {
			return g != nil && g(h) && (!h.ends || idx > 0 && !h.end.After(t))
		}
		if !m.fits(&base, gt) {
			continue
		}
		avail := m.freeCards(&base, gt)
		if admit != nil {
			avail = m.unclaimedCards(&base, avail, gt)
		}
		if len(avail) < r.width {
			continue
		}
		var gtHolders []*holder
		for _, h := range m.holders {
			if gt(h) {
				gtHolders = append(gtHolders, h)
			}
		}
		type cardInfo struct {
			holders int
			ram     int64
			cores   float64
		}
		info := make(map[*device]cardInfo, len(avail))
		freeNow := 0
		for _, d := range avail {
			if m.cardFree(d, r, nil) {
				freeNow++
				continue
			}
			var ci cardInfo
			for _, h := range gtHolders {
				if slices.Contains(h.devices, d.d.ID) {
					ci.holders++
					ci.ram += h.commit["ram"]
					ci.cores += h.cores
				}
			}
			info[d] = ci
		}
		needHost := r.width == 1 && (ramDeficit > 0 || coreDeficit > 1e-9)
		coversHost := func(ci cardInfo) bool {
			return ci.ram >= ramDeficit && ci.cores+1e-9 >= coreDeficit
		}
		slices.SortStableFunc(avail, func(a, b *device) int {
			ia, ib := info[a], info[b]
			coverCmp := 0
			if needHost && ia.holders > 0 && ib.holders > 0 {
				coverCmp = compareBool(!coversHost(ia), !coversHost(ib))
			}
			return cmp.Or(
				cmp.Compare(ia.holders, ib.holders),
				coverCmp,
				cmp.Compare(ia.ram, ib.ram),
				compareFloat(ia.cores, ib.cores),
			)
		})
		minClaimed, minRAMSlack, minCoresSlack := m.zeroStopBound(r, avail, freeNow, gtHolders)

		var best releasePlan
		found := false
		for set := range cardSets(avail, r.width) {
			on.cands = set
			on.devices = cardIDs(set)
			if admit != nil && !admit(&on, gt) {
				continue
			}
			claimed, until, ramSlack, coresSlack := m.claimRelease(&on, gt, nil, admit)
			cand := releasePlan{cards: on.devices, claimed: claimed, until: until, ramSlack: ramSlack, coresSlack: coresSlack}
			if !found || cmp.Or(
				cand.until.Compare(best.until),
				cmp.Compare(len(cand.claimed), len(best.claimed)),
				cmp.Compare(cand.ramSlack, best.ramSlack),
				compareFloat(cand.coresSlack, best.coresSlack),
			) < 0 {
				best, found = cand, true
				if (idx == 0 && best.until.IsZero() || idx > 0 && !best.until.After(t)) &&
					len(best.claimed) <= minClaimed && best.ramSlack <= minRAMSlack && best.coresSlack <= minCoresSlack+1e-9 {
					return best, true
				}
			}
		}
		if found {
			return best, true
		}
	}
	return releasePlan{}, false
}

// unclaimedCards drops devices that higher-ranked release-claim fences make
// infeasible for r under g (either by exclusive device claim without a bypass
// or by exhausting the device's shared memory ledger). It also returns nil if
// the host-level release-claim ledger already refuses r independent of cards.
func (m *machine) unclaimedCards(r *route, cards []*device, g gone) []*device {
	var claims []*fence
	for _, f := range m.fences {
		if f.releaseClaim && f.head.rank.compare(r.j.rank) < 0 {
			claims = append(claims, f)
		}
	}
	if len(claims) == 0 {
		return cards
	}
	hostOnly := *r
	hostOnly.devices = nil
	if m.releaseClaimBlock(&hostOnly, g) != nil {
		return nil
	}
	released := func(h *holder) bool {
		return g != nil && g(h) || slices.ContainsFunc(claims, func(f *fence) bool { return f.gone[h] })
	}
	out := make([]*device, 0, len(cards))
	for _, d := range cards {
		blocked := false
		var claimedVRAM int64
		for _, f := range claims {
			if !f.known && !f.realBlocker &&
				f.r.width > 0 && len(f.r.cands) == f.r.width &&
				!contract.SharesDevice(f.r.wholeDev, r.wholeDev) &&
				slices.Contains(f.r.devices, d.d.ID) {
				blocked = true
				break
			}
			claimedVRAM += f.need[d.d.ID]
		}
		if !blocked && d.pool != nil && claimedVRAM > 0 {
			if m.slack(d.d.ID, released)-r.cardNeed(d) < claimedVRAM {
				blocked = true
			}
		}
		if !blocked {
			out = append(out, d)
		}
	}
	return out
}

// zeroStopBound returns sound lower bounds on len(claimed), ramSlack, and
// coresSlack for any zero-new-stop claim at the current deadline.
func (m *machine) zeroStopBound(r *route, avail []*device, freeNow int, gtHolders []*holder) (minClaimed int, minRAMSlack int64, minCoresSlack float64) {
	freeRAM := m.slack("ram", nil)
	freeCores := m.cores(nil)
	hostFitsNow := freeRAM >= r.host && freeCores+1e-9 >= r.cores && (!r.jobSlot || m.jobSlots >= 1) &&
		(r.guestRAM == "" || m.pools[r.guestRAM] != nil && m.slack(r.guestRAM, nil) >= r.host) &&
		!slices.ContainsFunc(m.holders, func(h *holder) bool { return h.wholeHost || r.wholeHost })

	availBlocked := make(map[string]bool, len(avail))
	for _, d := range avail {
		if !m.cardFree(d, r, nil) {
			availBlocked[d.d.ID] = true
		}
	}
	var rams []int64
	var cores []float64
	maxTouch := 0
	wholeCount := 0
	for _, h := range gtHolders {
		touch := 0
		for _, id := range h.devices {
			if availBlocked[id] {
				touch++
			}
		}
		maxTouch = max(maxTouch, touch)
		if h.wholeHost || r.wholeHost {
			wholeCount++
		}
		if !hostFitsNow || len(m.fences) > 0 || touch > 0 {
			rams = append(rams, h.commit["ram"])
			cores = append(cores, h.cores)
		}
	}
	slices.Sort(rams)
	slices.Sort(cores)

	kRAM := 0
	for have := freeRAM; have < r.host && kRAM < len(rams); kRAM++ {
		have += rams[len(rams)-1-kRAM]
	}
	kCores := 0
	for have := freeCores; have+1e-9 < r.cores && kCores < len(cores); kCores++ {
		have += cores[len(cores)-1-kCores]
	}
	kCards := 0
	if need := r.width - freeNow; need > 0 && maxTouch > 0 {
		kCards = (need + maxTouch - 1) / maxTouch
	}
	kOther := wholeCount
	if r.jobSlot && m.jobSlots < 1 {
		kOther = max(kOther, 1)
	}
	minClaimed = max(kRAM, kCores, kCards, kOther)
	var bottomRAM int64
	var bottomCores float64
	for i := 0; i < minClaimed && i < len(rams); i++ {
		bottomRAM += rams[i]
		bottomCores += cores[i]
	}
	return minClaimed, max(int64(0), freeRAM+bottomRAM-r.host), max(0.0, freeCores+bottomCores-r.cores)
}

// claimRelease computes a subset of g needed beside victims for r to fit and
// pass admit in polynomial time, optimizing in order:
//  1. earliest start (exact): binary search the sorted distinct deadlines in g
//     for the earliest cutoff t* where victims plus forecasts <= t* suffice;
//  2. mandatory reduction (exact): lock every forecast <= t* whose removal
//     breaks fit or admit;
//  3. fewest releases, then smallest total footprint (RAM, cores, card VRAM),
//     preferring later releases within t* so earlier releases remain free:
//     exact for k=1; for k>=2, largest-progress-first greedy cover over
//     remaining pool/core/slot deficits, then smallest-first redundancy pruning.
//
// With n = len(g), claimRelease performs at most ceil(log2(n+1)) + 4n + 2
// fit/admit checks and O(n^2) scoring work.
func (m *machine) claimRelease(r *route, g gone, victims []*holder, admit func(*route, gone) bool) (map[*holder]bool, time.Time, int64, float64) {
	in := make([]bool, len(m.holders))
	var allForecasts []*holder
	for _, h := range m.holders {
		if slices.Contains(victims, h) {
			in[h.pos] = true
		} else if g != nil && g(h) {
			allForecasts = append(allForecasts, h)
		}
	}
	claimed := func(h *holder) bool { return h.pos >= 0 && in[h.pos] }
	ok := func() bool {
		return m.fits(r, claimed) && (admit == nil || admit(r, claimed))
	}

	var forecasts []*holder
	if !ok() && len(allForecasts) > 0 {
		// 1. Exact earliest start cutoff t* via binary search on sorted deadlines.
		deadlines := []time.Time{{}}
		for _, h := range allForecasts {
			if h.ends {
				if len(deadlines) == 1 || !h.end.Equal(deadlines[len(deadlines)-1]) {
					deadlines = append(deadlines, h.end)
				}
			}
		}
		applyDeadline := func(idx int) {
			t := deadlines[idx]
			forecasts = forecasts[:0]
			for _, h := range allForecasts {
				if !h.ends || idx > 0 && !h.end.After(t) {
					in[h.pos] = true
					forecasts = append(forecasts, h)
				} else {
					in[h.pos] = false
				}
			}
		}
		lo, hi := 0, len(deadlines)-1
		for lo < hi {
			mid := (lo + hi) / 2
			applyDeadline(mid)
			if ok() {
				hi = mid
			} else {
				lo = mid + 1
			}
		}
		applyDeadline(lo)

		// 2. Partition into strictly mandatory forecasts and optional forecasts.
		var optional []*holder
		for _, h := range forecasts {
			in[h.pos] = false
			if ok() {
				optional = append(optional, h)
			}
			in[h.pos] = true
		}
		for _, h := range optional {
			in[h.pos] = false
		}

		// 3. Fewest releases, then smallest total over optional forecasts.
		if len(optional) > 0 && !ok() {
			cardVRAM := func(h *holder) int64 {
				var total int64
				for _, d := range r.cands {
					if !d.d.Unified {
						total += h.commit[d.d.ID]
					}
				}
				return total
			}
			slices.SortStableFunc(optional, func(a, b *holder) int {
				return cmp.Or(
					cmp.Compare(a.commit["ram"], b.commit["ram"]),
					compareFloat(a.cores, b.cores),
					cmp.Compare(cardVRAM(a), cardVRAM(b)),
					compareBool(!a.ends, !b.ends),
					b.end.Compare(a.end),
					cmp.Compare(a.pos, b.pos),
				)
			})

			// Exact k=1 check: smallest single optional holder that covers the need.
			covered := false
			for _, h := range optional {
				in[h.pos] = true
				if ok() {
					covered = true
					break
				}
				in[h.pos] = false
			}
			if !covered {
				picked := m.greedyCover(r, optional, in, claimed, admit != nil, ok)
				// For k >= 3, drop any redundant holder smallest-first, preferring
				// to free earlier releases on equal footprint. (No single holder
				// sufficed above, so k == 2 has no redundant member.)
				if len(picked) > 2 {
					slices.SortStableFunc(picked, func(a, b *holder) int {
						return cmp.Or(
							cmp.Compare(a.commit["ram"], b.commit["ram"]),
							compareFloat(a.cores, b.cores),
							cmp.Compare(cardVRAM(a), cardVRAM(b)),
							compareBool(!a.ends, !b.ends),
							a.end.Compare(b.end),
							cmp.Compare(a.pos, b.pos),
						)
					})
					for _, h := range picked {
						in[h.pos] = false
						if !ok() {
							in[h.pos] = true
						}
					}
				}
			}
		}
	}

	releases := make(map[*holder]bool, len(victims))
	for _, h := range m.holders {
		if in[h.pos] {
			releases[h] = true
		}
	}
	var until time.Time
	for _, h := range forecasts {
		if in[h.pos] && h.ends {
			until = later(until, h.end)
		}
	}
	return releases, until, m.slack("ram", claimed) - r.host, m.cores(claimed) - r.cores
}

type poolDeficit struct {
	pool string
	rem  int64
}

// greedyCover adds optional holders (sorted smallest-footprint first) until
// ok() holds, picking at each step the holder making the largest capped
// normalized progress across all remaining pool, core, and job-slot deficits
// (breaking equal-progress ties in favor of the smallest footprint).
func (m *machine) greedyCover(r *route, optional []*holder, in []bool, claimed gone, checkClaims bool, ok func() bool) []*holder {
	var ownPools []poolDeficit
	addPool := func(dst *[]poolDeficit, name string, need int64, g gone) {
		if def := need - m.slack(name, g); def > 0 {
			*dst = append(*dst, poolDeficit{pool: name, rem: def})
		}
	}
	addPool(&ownPools, "ram", r.host, claimed)
	if r.guestRAM != "" {
		addPool(&ownPools, r.guestRAM, r.host, claimed)
	}
	for _, d := range r.cands {
		if !d.d.Unified && d.pool != nil {
			addPool(&ownPools, d.d.ID, r.cardPeak(d.pool), claimed)
		}
	}
	ownCores := max(0.0, r.cores-m.cores(claimed))
	ownSlots := 0
	if r.jobSlot {
		ownSlots = max(0, 1-m.darwinJobSlots(claimed))
	}

	var ledgerPools []poolDeficit
	var ledgerCores float64
	var ledgerSlots int
	var inClaims []bool
	if checkClaims {
		var claims []*fence
		for _, f := range m.fences {
			if f.releaseClaim && f.head.rank.compare(r.j.rank) < 0 {
				claims = append(claims, f)
			}
		}
		if len(claims) > 0 {
			inClaims = make([]bool, len(m.holders))
			for _, f := range claims {
				for h := range f.gone {
					if h.pos >= 0 {
						inClaims[h.pos] = true
					}
				}
			}
			released := func(h *holder) bool { return h.pos >= 0 && (in[h.pos] || inClaims[h.pos]) }
			totals := r.need(r.devices)
			totalCores := r.cores
			totalSlots := 0
			if r.jobSlot {
				totalSlots++
			}
			for _, f := range claims {
				for pool, bytes := range f.need {
					totals[pool] += bytes
				}
				totalCores += f.cores
				if f.jobSlot {
					totalSlots++
				}
			}
			for _, pool := range slices.Sorted(maps.Keys(totals)) {
				addPool(&ledgerPools, pool, totals[pool], released)
			}
			ledgerCores = max(0.0, totalCores-m.cores(released))
			ledgerSlots = max(0, totalSlots-m.darwinJobSlots(released))
		}
	}

	used := make([]bool, len(optional))
	picked := make([]*holder, 0, len(optional))
	for len(picked) < len(optional) {
		best := -1
		bestScore := -1.0
		fallback := -1
		for i, h := range optional {
			if used[i] {
				continue
			}
			fallback = i // optional is ascending by footprint, so last unused is largest
			var score float64
			for _, p := range ownPools {
				if p.rem > 0 {
					if c := h.commit[p.pool]; c > 0 {
						score += float64(min(c, p.rem)) / float64(p.rem)
					}
				}
			}
			if ownCores > 1e-9 && h.cores > 0 {
				score += min(h.cores, ownCores) / ownCores
			}
			if ownSlots > 0 && h.jobSlot {
				score += 1.0 / float64(ownSlots)
			}
			if len(inClaims) > 0 && !inClaims[h.pos] {
				for _, p := range ledgerPools {
					if p.rem > 0 {
						if c := h.commit[p.pool]; c > 0 {
							score += float64(min(c, p.rem)) / float64(p.rem)
						}
					}
				}
				if ledgerCores > 1e-9 && h.cores > 0 {
					score += min(h.cores, ledgerCores) / ledgerCores
				}
				if ledgerSlots > 0 && h.jobSlot {
					score += 1.0 / float64(ledgerSlots)
				}
			}
			if score > bestScore+1e-9 {
				best, bestScore = i, score
			}
		}
		if best < 0 || bestScore <= 1e-9 {
			best = fallback
		}
		if best < 0 {
			break
		}
		used[best] = true
		h := optional[best]
		in[h.pos] = true
		picked = append(picked, h)
		for i := range ownPools {
			if ownPools[i].rem > 0 {
				ownPools[i].rem = max(int64(0), ownPools[i].rem-h.commit[ownPools[i].pool])
			}
		}
		ownCores = max(0.0, ownCores-h.cores)
		if ownSlots > 0 && h.jobSlot {
			ownSlots--
		}
		if len(inClaims) > 0 && !inClaims[h.pos] {
			for i := range ledgerPools {
				if ledgerPools[i].rem > 0 {
					ledgerPools[i].rem = max(int64(0), ledgerPools[i].rem-h.commit[ledgerPools[i].pool])
				}
			}
			ledgerCores = max(0.0, ledgerCores-h.cores)
			if ledgerSlots > 0 && h.jobSlot {
				ledgerSlots--
			}
		}
		if ok() {
			break
		}
	}
	return picked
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
func (m *machine) releaseOn(r *route, g gone, hs []*holder, admit func(*route, gone) bool) ([]*holder, bool) {
	out := make([]bool, len(m.holders))
	freed := func(h *holder) bool { return h.pos >= 0 && out[h.pos] || g != nil && g(h) }
	fits := func() bool {
		return m.fits(r, freed) && (admit == nil || admit(r, freed))
	}
	if fits() {
		return nil, true
	}
	n := 0
	for n < len(hs) && !fits() {
		for t := hs[n].tier; n < len(hs) && hs[n].tier == t; n++ {
			out[hs[n].pos] = true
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
		out[h.pos] = true
		set = append(set, h)
	}
	for i := len(set) - 2; i >= 0; i-- {
		out[set[i].pos] = false
		if fits() {
			set = slices.Delete(set, i, i+1)
		} else {
			out[set[i].pos] = true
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
			out[h.pos] = true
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

// awaited is what a head of unknown start waits for, and it gives r the
// cards it gets then: every holder expected to end (or reclaimable backfill),
// and the fewest non-interactive holders of unknown end, in holder order,
// whose release makes it fit.
func (p *pass) awaited(r *route) gone {
	m := r.m
	ends := func(h *holder) bool { return h.ends && (!h.stopping || h.releasing(r.j)) || p.reclaimable(r, h) }
	var unbounded []*holder
	for _, h := range m.holders {
		if !ends(h) && !h.stopping && !h.unconfirmedCustody() && !p.immovableInteractive(r, h) {
			unbounded = append(unbounded, h)
		}
	}
	rp, _ := m.planRelease(r, ends, unbounded, nil)
	g := func(h *holder) bool { return ends(h) || slices.Contains(rp.victims, h) }
	r.devices, _ = m.fit(r, g)
	return g
}

// fence keeps a machine's room for a head until its earliest start (R3).
// The room is the head's route under the one room model, fit: whatever
// lower-ranked work starts must leave the head able to fit at its start,
// on the devices it can use and the host room it needs, or be movable
// backfill reclaimed as soon as real blockers finish.
type fence struct {
	head         *job
	r            *route
	until        time.Time
	known        bool
	dur          time.Duration // the head's expected duration, for behind_higher's bound
	gone         map[*holder]bool
	realBlocker  bool // at least one awaited holder is a live non-stopping, non-backfill blocker
	releaseClaim bool // selected room actively being assembled for a waiter
	seq          int  // starts numbered after this are the fence's backfill
	need         map[string]int64
	cores        float64
	jobSlot      bool
}

// releaseClaimBlock charges the selected room of every higher-ranked release
// claim to one ledger. A holder's future release adds room just once even
// when several claims depend on it. The individual fences still enforce
// each head's own earlier start and exact card set.
func (m *machine) releaseClaimBlock(r *route, g gone) *fence {
	var claims []*fence
	for _, f := range m.fences {
		if f.releaseClaim && f.head.rank.compare(r.j.rank) < 0 {
			claims = append(claims, f)
		}
	}
	if len(claims) == 0 {
		return nil
	}
	released := func(h *holder) bool {
		return g != nil && g(h) || slices.ContainsFunc(claims, func(f *fence) bool { return f.gone[h] })
	}
	remaining := r.need(r.devices)
	for pool, bytes := range remaining {
		remaining[pool] = m.slack(pool, released) - bytes
	}
	cores := m.cores(released) - r.cores
	slots := m.darwinJobSlots(released)
	if r.jobSlot {
		slots--
	}
	for _, f := range claims {
		for pool, bytes := range f.need {
			left, ok := remaining[pool]
			if !ok {
				left = m.slack(pool, released)
			}
			if left < bytes {
				return f
			}
			remaining[pool] = left - bytes
		}
		cores -= f.cores
		if cores < -1e-9 {
			return f
		}
		if f.jobSlot {
			slots--
			if slots < 0 {
				return f
			}
		}
	}
	return nil
}

// fenceFor builds the fence for a head on route r: g marks what will have
// released by its start.
func (m *machine) fenceFor(r *route, until time.Time, known bool, g gone) *fence {
	f := &fence{head: r.j, r: r, until: until, known: known, dur: r.est.Duration, gone: map[*holder]bool{},
		seq: m.started, need: r.need(r.devices), cores: r.cores, jobSlot: r.jobSlot}
	for _, h := range m.holders {
		if g(h) {
			f.gone[h] = true
			if !h.stopping && !h.backfill {
				f.realBlocker = true
			}
		}
	}
	if f.realBlocker {
		withoutBlockers := func(h *holder) bool { return f.gone[h] && (h.stopping || h.backfill) }
		f.realBlocker = !m.fits(r, withoutBlockers)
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

// admits decides whether lower-ranked route r may start beside fence f:
//  1. time-disjoint: r's upper bound ends before f's known start;
//  2. room-disjoint: f's head still fits at its start beside r;
//  3. movable backfill: while a real non-stopping blocker holds f, a movable
//     (resumable or preemptible) route that fits now borrows the idle room
//     and is reclaimed immediately once real blockers finish.
func (f *fence) admits(p *pass, r *route, start time.Time, g gone) (ok, asBackfill bool) {
	if f.known && r.endsBy(start, f.until) {
		return true, false
	}
	m := r.m
	h := &m.borrower
	charges := h.commit
	if charges == nil {
		charges = map[string]int64{}
	}
	clear(charges)
	r.charge(charges, r.devices)
	*h = holder{commit: charges, cores: r.cores, devices: r.devices, wholeDev: r.wholeDev, wholeHost: r.wholeHost, pos: -1, seq: m.started + 1, jobSlot: r.jobSlot}
	released := f.released
	if f.releaseClaim && g != nil {
		// Compare future claims in the same ledger. On an exact start g is
		// nil, so each higher claim must still fit on its own releases.
		released = func(other *holder) bool { return f.released(other) || other != h && g(other) }
	}
	m.hold(h)
	roomOK := m.fits(f.r, released)
	m.unhold(h)
	if roomOK {
		return true, false
	}
	if p.movableBackfill(r, f, start) {
		return true, true
	}
	return false, false
}

func (p *pass) movableBackfill(r *route, f *fence, start time.Time) bool {
	if !r.fits || !f.realBlocker {
		return false
	}
	jv := r.j.v
	if preemptsLower(jv.Class) || jv.PlannedStops >= 2 {
		return false
	}
	if !jv.Resumable && !jv.Preemptible {
		return false
	}
	if f.known {
		if jv.Resumable {
			if !f.until.After(start.Add(p.routeMoveCost(r))) {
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
