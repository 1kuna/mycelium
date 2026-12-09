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
// every commitment), CPU room by measured cores (MY-61), disk headroom
// above the floor (MY-58), its cards, the attempts holding it, and the
// fences heads keep on it.
type machine struct {
	v         *contract.MachineView
	pools     map[string]*pool
	cpu       float64
	disk      int64 // smallest headroom above the floor over its volumes
	diskCeil  int64 // smallest total above the floor
	devices   []*device
	holders   []*holder // known ends first, earliest first; unknown ends last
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

type pool struct{ ceil, slack int64 }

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
		disk: math.MaxInt64, diskCeil: math.MaxInt64}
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
	e := p.estimate(h.job, vi, m)
	start := h.a.StartedAt
	if start.IsZero() {
		if e.Setup == contract.Unknown {
			return
		}
		start = p.now.Add(e.Setup)
	}
	if h.a.Class != "interactive" && e.Duration != contract.Unknown {
		// An attempt past its expected end is expected any moment.
		// Interactive jobs are long-lived servers whose end is open-ended.
		h.end, h.ends = later(start.Add(e.Duration), p.now), true
	}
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

func (h *holder) resumable() bool {
	if h.a != nil {
		return h.a.Resumable
	}
	if h.job != nil {
		return h.job.v.Resumable
	}
	return false
}

// singleCardReach is the largest single compatible discrete card's live reach,
// mirroring learn.singleCardReach when Estimate fell back to no-history defaults.
func (m *machine) singleCardReach(platform string) uint64 {
	pools := make(map[string]contract.Pool, len(m.v.Sample.Pools))
	for _, pl := range m.v.Sample.Pools {
		pools[pl.Name] = pl
	}
	var reach uint64
	for _, d := range m.devices {
		if d.d.Platform != platform || d.d.Unified {
			continue
		}
		card := d.d.MemoryBytes
		if pl, ok := pools[d.d.ID]; ok {
			avail := pl.FreeBytes
			for _, a := range m.v.Sample.Attempts {
				avail += a.Footprint[d.d.ID]
			}
			avail -= min(avail, pl.ReserveBytes)
			if avail > 0 {
				card = min(avail, pl.Ceiling())
			} else {
				card = pl.Ceiling()
			}
		}
		reach = max(reach, card)
	}
	return reach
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
	case m.pools["ram"] == nil || mv.Sample.MemoryStale:
		by := p.soon(m)
		r = p.reason(contract.ReasonMachineSilent, mv.ID, &by, "no memory reading")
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

func firstK(k int) gone { return func(h *holder) bool { return h.pos < k } }

func endedBy(t time.Time) gone { return func(h *holder) bool { return h.ends && !h.end.After(t) } }

func every(*holder) bool { return true }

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

// fit is memory v2's R1 with cores and cards: the route fits when its E
// fits S on every pool it needs, its cores fit, and it gets its cards, with
// the holders g marks treated as released. It returns the cards it gets.
func (m *machine) fit(r *route, g gone) ([]string, bool) {
	if m.pools["ram"] == nil || m.slack("ram", g) < r.host || m.cores(g)+1e-9 < r.cores {
		return nil, false
	}
	if r.guestRAM != "" && (m.pools[r.guestRAM] == nil || m.slack(r.guestRAM, g) < r.host) {
		return nil, false
	}
	for _, h := range m.holders {
		if g != nil && g(h) {
			continue
		}
		if h.wholeHost || r.wholeHost {
			return nil, false
		}
	}
	if r.width == 0 {
		return nil, true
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
	return d.d.Unified || d.pool != nil && m.slack(d.d.ID, g) >= r.card
}

// reclaimable reports a live lower-ranked movable backfill holder that r's
// head can stop immediately once real blockers finish.
func (p *pass) reclaimable(r *route, h *holder) bool {
	if !h.backfill || h.stopping || h.a == nil || h.job == nil {
		return false
	}
	if h.a.Class == "production" && r.j.v.Class != "production" || p.guarded(h) {
		return false
	}
	return r.j.rank.compare(h.job.rank) < 0
}

// immovableInteractive reports a running open-ended interactive resident that
// r's job cannot preempt or rank-move. Lower-tier work that cannot fit beside
// it does not fence the machine's remaining room.
func (p *pass) immovableInteractive(r *route, h *holder) bool {
	if h.class() != "interactive" || h.stopping || h.ends {
		return false
	}
	if h.tier > r.j.rank.tier {
		return false
	}
	if h.resumable() && h.job != nil && below(h.job.rank, r.j.rank) {
		return false
	}
	return true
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
		return h.ends && !h.end.After(until) || p.reclaimable(r, h)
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
		g := func(h *holder) bool { return h.pos < k || p.reclaimable(r, h) }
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
	if j.v.Class != "interactive" && r.est.Duration != contract.Unknown && r.est.Setup != contract.Unknown {
		h.end, h.ends = p.now.Add(r.est.Setup+r.est.Duration), true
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
	h := &holder{commit: r.need(cards), cores: r.cores, devices: cards, wholeDev: r.wholeDev, wholeHost: r.wholeHost, backfill: r.backfill, seq: seq}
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
	m.holders = append(m.holders, h)
}

func (m *machine) unhold(h *holder) {
	for name, n := range h.commit {
		if pl := m.pools[name]; pl != nil {
			pl.slack += n
		}
	}
	m.cpu += h.cores
	m.holders = m.holders[:len(m.holders)-1]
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
	for set := range cardSets(m.freeCards(r, all), r.width) {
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

// releaseOn is the set of hs whose release beside what g already marks
// makes r fit on its candidate cards, in release's order: its most
// important holder in the least important tier (hs is in stop order, least
// important tier first, so those tiers are a prefix of it), then the
// fewest. The prefix of those that first fits, less each member r fits
// without, is minimal; when r lacks only card room, the fewest of the
// holders on its cards (the only ones whose release frees card room, and
// few, since each holds some of it) is searched for, first in hs's order.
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
	if r.v.Cards == 0 || m.slack("ram", g) < r.host || m.cores(g)+1e-9 < r.cores {
		return set, true
	}
	var on []*holder
	for _, h := range hs[:n] {
		if slices.ContainsFunc(r.cands, func(d *device) bool { return slices.Contains(h.devices, d.d.ID) }) {
			on = append(on, h)
		}
	}
	for k := 1; k < len(set); k++ {
		at := make([]int, k)
		for i := range at {
			at[i] = i
		}
		for k <= len(on) {
			clear(out)
			for _, x := range at {
				out[on[x]] = true
			}
			if fits() {
				got := make([]*holder, k)
				for i, x := range at {
					got[i] = on[x]
				}
				return got, true
			}
			i := k - 1
			for i >= 0 && at[i] == len(on)-k+i {
				i--
			}
			if i < 0 {
				break
			}
			at[i]++
			for j := i + 1; j < k; j++ {
				at[j] = at[j-1] + 1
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
	ends := func(h *holder) bool { return h.ends || p.reclaimable(r, h) }
	var unbounded []*holder
	for _, h := range m.holders {
		if !ends(h) && !p.immovableInteractive(r, h) {
			unbounded = append(unbounded, h)
		}
	}
	set, _ := m.release(r, ends, unbounded)
	g := func(h *holder) bool { return ends(h) || slices.Contains(set, h) }
	r.devices, _ = m.fit(r, g)
	return g
}

// fence keeps a machine's room for a head until its earliest start (R3).
// The room is the head's route under the one room model, fit: whatever
// lower-ranked work starts must leave the head able to fit at its start,
// on the devices it can use and the host room it needs, or be movable
// backfill reclaimed as soon as real blockers finish.
type fence struct {
	head        *job
	r           *route
	until       time.Time
	known       bool
	dur         time.Duration // the head's expected duration, for behind_higher's bound
	gone        map[*holder]bool
	realBlocker bool // at least one awaited holder is a live non-stopping, non-backfill blocker
	seq         int  // starts numbered after this are the fence's backfill
	need        map[string]int64
	cores       float64
}

// fenceFor builds the fence for a head on route r: g marks what will have
// released by its start.
func (m *machine) fenceFor(r *route, until time.Time, known bool, g gone) *fence {
	f := &fence{head: r.j, r: r, until: until, known: known, dur: r.est.Duration, gone: map[*holder]bool{},
		seq: m.started, need: r.need(r.devices), cores: r.cores}
	for _, h := range m.holders {
		if g(h) {
			f.gone[h] = true
			if !h.stopping && !h.backfill {
				f.realBlocker = true
			}
		}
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
//   1. time-disjoint: r's upper bound ends before f's known start;
//   2. room-disjoint: f's head still fits at its start beside r;
//   3. movable backfill: while a real non-stopping blocker holds f, a movable
//      (resumable or preemptible) route that fits now borrows the idle room
//      and is reclaimed immediately once real blockers finish.
func (f *fence) admits(p *pass, r *route, start time.Time) (ok, asBackfill bool) {
	if f.known && r.endsBy(start, f.until) {
		return true, false
	}
	m := r.m
	h := r.holder(r.devices, start, m.started+1)
	h.bounded = false // it doesn't end by the head's start
	h.backfill = false
	m.hold(h)
	_, roomOK := m.fit(f.r, f.released)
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
