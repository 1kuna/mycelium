package plan

import (
	"cmp"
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
	v        *contract.MachineView
	pools    map[string]*pool
	cpu      float64
	disk     int64 // smallest headroom above the floor over its volumes
	diskCeil int64 // smallest total above the floor
	devices  []*device
	holders  []*holder // known ends first, earliest first; unknown ends last
	fences   []*fence
	block    *contract.Reason // the whole machine is withheld from new work
	scarcity int
	openings int
	cards    bool
	unified  bool
}

type pool struct{ ceil, slack int64 }

type device struct {
	d     *contract.Device
	pool  *pool // nil on a unified machine: its memory is the RAM pool
	ceil  int64
	reach int64 // the card with nothing of Mycelium's on it: free plus attempt footprints, at most ceil
	off   string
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
	over      int64 // largest high-water past E on any pool (R4 order)
	pos       int
}

func (p *pass) newMachine(mv *contract.MachineView) *machine {
	m := &machine{v: mv, pools: map[string]*pool{}, unified: mv.Inventory.Kind.MemoryLayout == "unified",
		disk: math.MaxInt64, diskCeil: math.MaxInt64}
	for _, pl := range mv.Sample.Pools {
		m.pools[pl.Name] = &pool{ceil: int64(pl.CapacityBytes - min(pl.KeepBytes, pl.CapacityBytes)), slack: int64(pl.FreeBytes)}
	}
	for i := range mv.Inventory.Devices {
		d := &mv.Inventory.Devices[i]
		dev := &device{d: d, pool: m.pools[d.ID], ceil: int64(d.MemoryBytes), off: mv.DevicesOff[d.ID]}
		if dev.pool != nil {
			dev.ceil = dev.pool.ceil
		}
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
	// An attempt the sample lists but the queue no longer holds released
	// after the sample was taken (exact release, proven by its worker): its
	// footprint is free now, not other programs' use. The next sample shows
	// the same room.
	live := map[contract.AttemptRef]bool{}
	for _, a := range mv.Running {
		live[a.Ref] = true
	}
	for ref, r := range readings {
		if !live[ref] {
			for name, fp := range r.Footprint {
				if pl := m.pools[name]; pl != nil {
					pl.slack += int64(fp)
				}
			}
		}
	}
	// A whole card takes its reach, as a first run takes the host's: the
	// driver's own few MiB never come free, so the full capacity never fits.
	for _, d := range m.devices {
		if d.pool == nil {
			continue
		}
		d.reach = d.pool.slack
		for _, a := range mv.Running {
			if r := readings[a.Ref]; r != nil {
				d.reach += int64(r.Footprint[d.d.ID])
			}
		}
		d.reach = min(d.reach, d.ceil)
	}
	charged, unlisted := 0.0, 0.0
	commits := map[string]int64{}
	for i := range mv.Running {
		a := &mv.Running[i]
		h := &holder{job: p.jobs[a.Ref.Job], a: a, commit: map[string]int64{}, cores: a.Cores, devices: a.Devices, stopping: a.Stopping}
		h.tier = p.s.Policy.Tier("", a.Class)
		if h.job != nil {
			h.tier = h.job.rank.tier
		}
		reading := readings[a.Ref]
		for name, e := range a.Expected {
			// A listed attempt holds max(E, high-water) - footprint and
			// commits max(E, high-water); one the sample doesn't list yet
			// holds and commits its whole E (memory v2 R1).
			hold, commit := int64(e), int64(e)
			if reading != nil {
				fp, hw := int64(reading.Footprint[name]), int64(reading.HighWater[name])
				commit = max(int64(e), hw)
				hold = max(0, commit-fp)
				h.over = max(h.over, hw-int64(e))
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
// cards or host whole and when it is expected to end.
func (p *pass) describe(m *machine, h *holder) {
	for name, c := range h.commit {
		for _, d := range m.devices {
			if d.d.ID == name && d.pool != nil && c >= d.reach {
				h.wholeDev = true
			}
		}
	}
	if h.job == nil {
		return
	}
	vi := h.a.Variant
	if vi < 0 || vi >= len(h.job.v.Variants) {
		return
	}
	v := &h.job.v.Variants[vi]
	h.wholeDev = h.wholeDev || v.Exclusive && v.Cards > 0
	h.wholeHost = v.Exclusive && v.Cards == 0
	e := p.estimate(h.job, vi, m)
	start := h.a.StartedAt
	if start.IsZero() {
		if e.Setup == contract.Unknown {
			return
		}
		start = p.now.Add(e.Setup)
	}
	if e.Duration != contract.Unknown {
		// An attempt past its expected end is expected any moment.
		h.end, h.ends = later(start.Add(e.Duration), p.now), true
	}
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
	case m.pools["ram"] == nil:
		by := p.soon(m)
		r = p.reason(contract.ReasonMachineSilent, mv.ID, &by, "no memory reading")
	case (mv.Sample.Owner.Personal || mv.Inventory.Chassis == "laptop") && !mv.Lending:
		r = p.reason(contract.ReasonOwnerBusy, mv.ID, nil, "lending is off")
	case mv.Role == "interactive" && mv.Sample.Owner.Pressure:
		r = p.reason(contract.ReasonOwnerBusy, mv.ID, nil, "owner pressure")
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
	for _, h := range m.holders {
		if g != nil && g(h) {
			continue
		}
		if h.wholeHost || r.wholeHost {
			return nil, false
		}
	}
	if r.v.Cards == 0 {
		return nil, true
	}
	var picked []string
	for _, d := range r.cands {
		if m.cardFree(d, r, g) {
			picked = append(picked, d.d.ID)
			if len(picked) == r.v.Cards {
				return picked, true
			}
		}
	}
	return nil, false
}

func (m *machine) cardFree(d *device, r *route, g gone) bool {
	for _, h := range m.holders {
		if (g == nil || !g(h)) && (h.wholeDev || r.wholeDev) && slices.Contains(h.devices, d.d.ID) {
			return false
		}
	}
	return d.pool == nil || m.slack(d.d.ID, g) >= r.cardNeed(d)
}

// earliest is R3's t*: the first time S, plus the commitments of attempts
// expected to end by then, covers the route. An unknown duration never ends.
func (m *machine) earliest(r *route, now time.Time) (time.Time, []string, bool) {
	for k := 0; k <= len(m.holders); k++ {
		if k > 0 && !m.holders[k-1].ends {
			break
		}
		if cards, ok := m.fit(r, firstK(k)); ok {
			if k == 0 {
				return now, cards, true
			}
			return later(m.holders[k-1].end, now), cards, true
		}
	}
	return time.Time{}, nil, false
}

// take debits a route's room as a holder of this pass.
func (p *pass) take(j *job, r *route, cards []string) *holder {
	m := r.m
	h := &holder{job: j, tier: j.rank.tier, commit: r.need(cards), cores: r.cores, devices: cards,
		wholeDev: r.wholeDev, wholeHost: r.wholeHost}
	for name, n := range h.commit {
		if pl := m.pools[name]; pl != nil {
			pl.slack -= n
		}
	}
	m.cpu -= r.cores
	m.disk -= r.scratch
	if e := r.est; e.Duration != contract.Unknown && e.Setup != contract.Unknown {
		h.end, h.ends = p.now.Add(e.Setup+e.Duration), true
	}
	m.holders = append(m.holders, h)
	m.sortHolders()
	r.devices = cards
	for _, f := range m.fences {
		if f.head.rank.compare(j.rank) < 0 {
			f.consume(r, p.now)
		}
	}
	p.running[j.v.Project]++
	if j.v.Group != "" {
		p.group[j.v.Group]++
	}
	j.started = r
	return h
}

// fence keeps a machine's room for a head until its earliest start (R3).
type fence struct {
	head    *job
	until   time.Time
	known   bool
	dur     time.Duration // the head's expected duration, for behind_higher's bound
	need    map[string]int64
	cores   float64
	at      map[string]int64 // S per fenced pool at until
	coresAt float64
	whole   bool
}

// fenceFor builds the fence for a head on route r: g marks what will have
// released by its start.
func (m *machine) fenceFor(r *route, until time.Time, known bool, g gone) *fence {
	f := &fence{head: r.j, until: until, known: known, dur: r.est.Duration, need: r.need(r.devices),
		cores: r.cores, at: map[string]int64{}, coresAt: m.cores(g), whole: r.wholeHost}
	for name := range f.need {
		f.at[name] = m.slack(name, g)
	}
	return f
}

// admits is EASY backfill past a fence: a lower-ranked route may take room
// when its duration's upper bound ends before the head's start, or when the
// room at the head's start, less its own needs, still covers the head.
// Unknown durations backfill by room only.
func (f *fence) admits(r *route, start time.Time) bool {
	if f.known && r.endsBy(start, f.until) {
		return true
	}
	if f.whole || r.wholeHost {
		return false
	}
	for name, n := range r.need(r.devices) {
		if fn, ok := f.need[name]; ok && f.at[name]-n < fn {
			return false
		}
	}
	return f.cores <= 0 || f.coresAt-r.cores+1e-9 >= f.cores
}

// consume charges a started backfill that will still run at the head's start.
func (f *fence) consume(r *route, now time.Time) {
	if f.known && r.endsBy(now, f.until) {
		return
	}
	for name, n := range r.need(r.devices) {
		if _, ok := f.need[name]; ok {
			f.at[name] -= n
		}
	}
	f.coresAt -= r.cores
}
