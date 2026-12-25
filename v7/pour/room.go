package pour

import (
	"cmp"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// machine is one computer's room during a pass: what is measured free, less
// what the work already there is still expected to grow into.
type machine struct {
	v       *contract.MachineView
	i       int
	pools   map[string]*pool
	cards   []*card
	cores   float64 // most it lends
	idle    float64 // cores nothing uses, and those lent; negative once more is asked than it has
	lent    float64 // of idle, what work there uses beyond its charge
	slots   int     // plain macOS job accounts left
	setups  int     // launches its worker will still prepare at once
	disk    disk
	base    disk // before this pass's starts
	holds   []*hold
	claims  []*claim
	queued  map[bool]time.Duration // work waiting for it, on its GPUs or not
	wanted  map[bool]bool          // work waits for it that nobody can say when it fits
	block   *contract.Reason       // nothing new may start here now
	broken  *broken
	build   build
	empty   int64                 // RAM there would be with none of this work there
	short   bool                  // memory is at the reserve
	under   bool                  // and below it
	noSpare bool                  // it has no GPU server ready for the next job
	failing time.Time             // since when its worker finds none
	asOf    time.Time             // when a forecast looks at it, if later than now
	tight   bool                  // too short of something for any start until work leaves
	coming  int64                 // RAM kept for work on its way here
	lagged  bool                  // the reading still includes an attempt that has gone
	large   int64                 // what a job of unknown size may turn out to take; zero when nothing says
	agreed  bool                  // its starts were weighed when they were planned
	took    []contract.UnsizedRun // jobs of unknown size there, smallest first; those that run have no end
	likes   map[*job]sizes
}

type pool struct {
	free, cap int64
	cache     int64  // part of free that is any file cache (unified CUDA)
	reclaim   int64  // part of free that is file cache its worker can't free (unified CUDA)
	advice    string // what lets its worker free that
}

type card struct {
	d    *contract.Device
	pool *pool // nil when its memory is the machine's RAM
	off  string
	full bool // its worker measured that more work adds nothing
}

// goneTier is behind every job: work that has left, and is only still in the
// machine's reading.
var goneTier = contract.BuildTier(true, "", "") + 1

// hold is work that takes room: running, started by this pass, or on its way.
type hold struct {
	j      *job                     // nil when its job is not in the snapshot
	a      *contract.RunningAttempt // nil for this pass's starts
	r      *route                   // nil when its variant is unknown
	need   map[string]int64
	cores  float64
	devs   []string
	whole  bool // its cards
	host   bool // the whole machine
	slot   bool
	tier   int
	start  time.Time         // when its command started or will
	begins time.Time         // the same, but still what was forecast once that has passed
	end    time.Time         // best guess; zero for work that never ends by itself
	sure   time.Time         // when a hard limit ends it; zero without one
	likely time.Time         // when it is done going by its past runs, for one that is only tried
	brief  bool              // it is done before the room gathered here is ready
	leaves bool              // its stop is under way and on time
	stuck  bool              // nobody can say when it will be gone
	over   int64             // RAM used past what it was granted
	wants  *float64          // cores it would use now if it never waited for one; nil when nobody knows
	read   bool              // it is measured, and how fast it grows
	rate   float64           // bytes of RAM it takes each second
	grows  int64             // RAM it is still expected to take
	known  map[string]uint64 // the size its guess has turned out to have
	beside string            // the job whose gathering it was let in beside, to stay
	back   bool              // started to be put back when a bigger job is ready
	disk   uint64            // what it gives back there once it has gone
}

func (h *hold) id() string {
	switch {
	case h.a != nil:
		return h.a.Ref.Job
	case h.j != nil:
		return h.j.v.ID
	}
	return ""
}

type gone func(*hold) bool

func by(t time.Time) gone {
	return func(h *hold) bool { return h.leaves || !h.end.IsZero() && !h.end.After(t) }
}

func leaving(h *hold) bool { return h.leaves }

// serves says whether someone is waiting on h's work now. A job tried in less
// room than it is said to need never runs beside it.
func (h *hold) serves() bool {
	class := ""
	switch {
	case h.a != nil:
		class = h.a.Class
	case h.j != nil:
		class = h.j.v.Class
	}
	return class == "production" || class == "interactive"
}

func clamp(b uint64) int64 { return int64(min(b, math.MaxInt64)) }

func lentCores(m *contract.MachineView) float64 {
	n := float64(m.Inventory.LogicalCPUs)
	if m.Role == "interactive" && m.Inventory.SliceCores > 0 {
		n = min(n, m.Inventory.SliceCores)
	}
	return n
}

func (p *pass) newMachine(v *contract.MachineView, i int) *machine {
	m := &machine{v: v, i: i, large: p.typical.large, pools: map[string]*pool{}, queued: map[bool]time.Duration{}, wanted: map[bool]bool{}, cores: lentCores(v)}
	m.tight = v.Sample.Fill.Verdict == contract.FillLess
	for _, pl := range v.Sample.Pools {
		m.pools[pl.Name] = &pool{cap: clamp(pl.Ceiling()), free: clamp(pl.FreeBytes) - clamp(pl.AdmissionReserve()),
			reclaim: clamp(pl.OthersCache()), cache: clamp(min(pl.ReclaimableBytes, pl.FreeBytes)), advice: pl.CacheAdvice}
		m.short, m.under = m.short || pl.AtReserve(), m.under || pl.AtReserve() && pl.FreeBytes < pl.AdmissionReserve()
		if pl.NoGPUServer {
			m.noSpare, m.failing = true, pl.NoGPUServerSince
		}
		m.tight = m.tight || pl.BlocksStart()
	}
	for i := range v.Inventory.Devices {
		d := &v.Inventory.Devices[i]
		if d.Platform == "cpu" {
			continue
		}
		c := &card{d: d, pool: m.pools[d.ID], off: v.DevicesOff[d.ID], full: v.Sample.Fill.Verdict == contract.FillHold && v.Sample.Fill.Limit == d.ID}
		if c.off == "" && d.Fault != "" {
			c.off = "device fault: " + d.Fault
		}
		m.cards = append(m.cards, c)
	}
	slices.SortFunc(m.cards, func(a, b *card) int { return strings.Compare(a.d.ID, b.d.ID) })
	m.disk = newDisk(v)
	m.slots = max(0, v.Inventory.DarwinJobSlots-len(v.Sample.DarwinJobsUnavailable)-v.Sample.DarwinJobsTaken)
	m.setups = contract.SetupLimit(v.SetupPermits)
	m.build.active = v.ActiveBuilds()
	if v.BuildRAM > 0 {
		m.setups-- // a canceled installer keeps its permit until it exits
	}
	p.account(m)
	m.dropCopies()
	m.empty = m.free("ram", func(*hold) bool { return true })
	m.base = m.disk
	m.block = p.blockOf(m)
	m.broken = p.brokenSetups(m)
	m.tally()
	return m
}

// account charges the work already there. A reading replaces a promise: an
// attempt holds what it was granted or has used, whichever is more, and one
// whose size was only a guess holds what it uses plus as much growth again
// as its rate predicts.
func (p *pass) account(m *machine) {
	v := m.v
	readings := map[contract.AttemptRef]*contract.AttemptReading{}
	for i := range v.Sample.Attempts {
		readings[v.Sample.Attempts[i].Ref] = &v.Sample.Attempts[i]
	}
	used, unread, lent := 0.0, 0.0, 0.0
	total, unlisted := map[string]int64{}, map[string]int64{}
	for i := range v.Running {
		a := &v.Running[i]
		rd := readings[a.Ref]
		delete(readings, a.Ref)
		if a.Exited && !a.Inactive && rd == nil {
			continue // its processes are gone; only its result is still being settled
		}
		h := &hold{a: a, j: p.jobs[a.Ref.Job], need: map[string]int64{}, devs: a.Devices, whole: a.Whole, back: a.Backfill, beside: a.LetInBy, disk: m.disk.private[a.Ref]}
		if a.Exited {
			h.disk = 0 // on its way: see MachineView.DiskLeaving
		}
		if h.j != nil && h.j.v.SetupDisk != nil && !a.Exited {
			for key, size := range h.j.v.SetupDisk.Cache {
				if m.disk.have[key] { // in use, so none of what eviction frees
					m.disk.coming[key] = max(size, m.disk.coming[key])
				}
			}
		}
		ran := p.now.Sub(a.StartedAt)
		h.known = a.Known
		if h.known == nil && a.Guessed && !a.Whole && h.j != nil && a.Variant >= 0 && a.Variant < len(h.j.v.Variants) {
			if r := p.price(h.j, a.Variant, m); r.never == "" && !r.guessed { // answered since, by a run like it
				h.known = map[string]uint64{}
				for name, n := range r.need(a.Devices) {
					h.known[name] = uint64(n)
				}
			}
		}
		for name, e := range a.Expected {
			n, answered := h.known[name]
			if answered {
				e = n
			}
			need, held := clamp(e), clamp(e)
			if rd != nil {
				foot, peak := clamp(rd.Footprint[name]), clamp(rd.HighWater[name])
				if g, ok := rd.Growth[name]; ok && a.Guessed && !a.Launching && !slices.Contains(a.Stated, name) {
					if !answered && foot > 0 { // one that has taken nothing yet says nothing
						// As much again as it has is the most its past can promise.
						need = foot + min(foot, int64(max(0, g)*ran.Seconds()))
						if need-foot > foot/2 { // still climbing: it may well take what it was given
							need = max(need, clamp(e))
						}
					}
					need = max(need, foot)
					if name == "ram" {
						h.read, h.rate, h.grows = true, max(0, g), need-foot
					}
				}
				need = max(need, foot, peak)
				held = need - foot
				if name == "ram" {
					h.over = max(0, peak-clamp(a.Expected[name]))
				}
			} else {
				unlisted[name] += need
			}
			h.need[name] = need
			total[name] += need
			if pl := m.pools[name]; pl != nil {
				pl.free -= held
			}
		}
		h.cores = a.Cores
		settled := rd != nil && !a.Launching && ran > v.Allowance
		switch {
		case a.Paused:
			h.cores = 0
		case settled && (rd.Cores > 0 || rd.Wants != nil):
			h.cores = rd.Cores
		case settled && rd.CPUSeconds > 0:
			h.cores = rd.CPUSeconds / ran.Seconds()
		case rd == nil && !a.Exited:
			unread += a.Cores
		}
		if settled && !a.Paused {
			// Cores a command was lent beyond its charge go to new work.
			beyond := func(n float64) float64 { return max(0, min(n, float64(a.Threads))-a.Cores) }
			spare := beyond(h.cores)
			h.cores -= spare
			lent += spare
			if rd.Wants != nil {
				wants := *rd.Wants - beyond(*rd.Wants)
				h.wants = &wants
			}
		}
		used += h.cores
		m.holds = append(m.holds, h)
		p.describe(m, h)
	}
	// Work that has just gone is still in the reading. Its room is on its way.
	m.lagged = len(readings) > 0
	for _, ref := range slices.SortedFunc(maps.Keys(readings), func(a, b contract.AttemptRef) int {
		return cmp.Or(strings.Compare(a.Job, b.Job), cmp.Compare(a.Attempt, b.Attempt))
	}) {
		h := &hold{need: map[string]int64{}, cores: readings[ref].Cores, tier: goneTier, leaves: true, end: p.soon(m)}
		for name, n := range readings[ref].Footprint {
			h.need[name] = clamp(n)
		}
		m.holds = append(m.holds, h)
		used += h.cores
	}
	if ram := m.pools["ram"]; ram != nil && v.BuildRAM > 0 {
		total["ram"] += clamp(v.BuildRAM)
		ram.free -= clamp(v.BuildRAM)
	}
	for name, pl := range m.pools {
		now, bare := pl.free-pl.reclaim, pl.free-pl.cache
		pl.free = min(pl.free, pl.cap-total[name])
		if room, ok := v.Sample.Fill.Room[name]; ok {
			pl.free = min(pl.free, clamp(room)-unlisted[name])
		}
		pl.reclaim, pl.cache = max(0, pl.free-now), max(0, pl.free-bare)
	}
	m.idle = min(m.cores-used, v.Sample.FreeCPUs+lent-unread)
	m.lent = m.idle - min(m.cores-used, v.Sample.FreeCPUs-unread)
	if len(m.holds) == 0 && m.cores == 1 && v.Sample.FreeCPUs > 0 {
		m.idle = 1 // one core is never measured wholly free
	}
	// Work on its way here holds its place until it lands.
	for _, o := range p.s.Machines {
		for i := range o.Running {
			a := &o.Running[i]
			// Until its old machine has let go: one that is gone or late may
			// never do so, and then the job queues for this room like any other.
			if j := p.jobs[a.Ref.Job]; a.StopTo == v.ID && o.ID != v.ID && j != nil && !j.waits() && !o.Silent && o.Fresh && (a.ReleaseBy.IsZero() || a.ReleaseBy.After(p.now)) {
				for name, e := range a.Expected {
					if pl := m.pools[name]; name == "ram" && pl != nil {
						pl.free -= clamp(e)
						m.coming += clamp(e)
					}
				}
				m.idle -= a.Cores
			}
		}
	}
}

// overdrawn says whether the RAM m's work was granted, or has used where that
// is more, no longer fits there.
func (m *machine) overdrawn() bool {
	i := slices.IndexFunc(m.v.Sample.Pools, func(pl contract.Pool) bool { return pl.Name == "ram" })
	if i < 0 {
		return false
	}
	pl := &m.v.Sample.Pools[i]
	free, most := clamp(pl.FreeBytes)-clamp(pl.AdmissionReserve())-clamp(m.v.BuildRAM), clamp(pl.Ceiling())-clamp(m.v.BuildRAM)
	for _, h := range m.holds {
		e, ok := h.a.Expected["ram"]
		if !ok {
			continue
		}
		all, rest := e, e
		for _, rd := range m.v.Sample.Attempts {
			if rd.Ref == h.a.Ref {
				all, rest = rd.MemoryCharge("ram", e)
			}
		}
		free, most = free-clamp(rest), most-clamp(all)
	}
	return min(free, most) < 0
}

// describe finds what a live attempt is and when it should end.
func (p *pass) describe(m *machine, h *hold) {
	a, now := h.a, p.now
	h.tier = contract.JobTier(a.Class, "")
	h.stuck = a.UnconfirmedCustody
	if a.Stopping {
		by := a.ReleaseBy
		if by.IsZero() {
			by = now.Add(p.leaves(h) + m.v.Allowance)
		}
		h.leaves, h.stuck = !h.stuck && by.After(now), h.stuck || !by.After(now)
		h.end = by
	}
	if a.Launching && !a.Exited {
		m.setups--
	}
	if h.j != nil {
		h.tier = h.j.tier
		h.back = h.back || h.j.v.Spare // an added engine only ever borrows room
		if r := h.j.v.Running; r != nil && r.Ref == a.Ref {
			h.j.on = h
		}
		if a.Variant >= 0 && a.Variant < len(h.j.v.Variants) {
			h.r = p.price(h.j, a.Variant, m)
			h.host = h.r.host
			if !a.Exited {
				w := writesOf(h.j.v, h.r.v, m.v, a, m.disk.private[a.Ref])
				for key, size := range w.shared { // granted, but not reserved yet
					if !m.disk.have[key] && m.disk.coming[key] == 0 {
						m.disk.copies[key] = copying{a.Ref, size}
					}
				}
				m.disk, h.disk = m.disk.spend(w), contract.AddBytes(h.disk, w.state)
			}
		}
	}
	h.slot = !a.Exited && (h.r == nil || h.r.slot) && m.v.Inventory.DarwinJobSlots > 0 && !slices.Contains(m.v.Sample.DarwinJobsUnavailable, a.Ref)
	if h.slot {
		m.slots--
	}
	if h.stuck {
		h.end = time.Time{}
		return
	}
	if h.leaves {
		return
	}
	h.start = a.StartedAt.Add(-a.RunBeforeReport)
	h.begins = h.start
	if a.Launching {
		h.begins = later(a.StartedAt, a.ForecastStart)
		if h.start = a.ForecastStart; h.start.Before(now) {
			h.start = now
		}
	}
	h.end = p.endOf(h)
	if h.j != nil {
		h.sure = p.hardEnd(h)
	}
}

// serves reports work that runs until it is told to stop.
func serves(v *contract.JobView) bool {
	return v.Replica || v.ResidentStage || v.Class == "interactive" && v.WallTime == 0
}

// used says whether people or agents work on m themselves. Jobs there slow
// them down, so it is the last choice.
func (m *machine) used() bool { return m.v.Role == "interactive" }

// endOf guesses when work ends. With no history, or once it has outlasted
// its history, the best guess is that it runs as long again as it has.
func (p *pass) endOf(h *hold) time.Time {
	ran := max(0, p.now.Sub(h.start))
	left := max(ran, p.typical.run-ran)
	if h.j != nil {
		v := h.j.v
		if serves(v) {
			return time.Time{}
		}
		if h.r != nil && h.r.known && h.r.run > ran {
			left = h.r.run - ran
		}
		if v.WallTime > 0 && !v.Resumable {
			left = min(left, max(p.typical.beat, v.WallTime-ran))
		}
	}
	return later(p.now, h.start).Add(max(left, p.typical.beat))
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func (m *machine) free(name string, g gone) int64 {
	pl := m.pools[name]
	if pl == nil {
		return 0
	}
	n := pl.free
	if g != nil {
		for _, h := range m.holds {
			if g(h) {
				n += h.need[name]
			}
		}
	}
	return n
}

// fit says whether r has room on its machine once the work g marks has left,
// and on which cards. Memory is a cliff, so it has to fit. Cores are not: see
// gains.
func (m *machine) fit(r *route, g gone) ([]string, bool) {
	ram := m.pools["ram"]
	if ram == nil || m.free("ram", g) < max(r.ram, min(r.opening, m.empty)) || r.guest != "" && m.free(r.guest, g) < r.ram ||
		r.launch > 0 && m.launchRoom(r, g) < min(r.launch, m.empty) {
		return nil, false
	}
	if r.build {
		return nil, true
	}
	slots, crowd, limit := m.slots, 1, r.j.v.PlacementCost.HostLimit()
	for _, h := range m.holds {
		if g != nil && g(h) {
			if h.slot {
				slots++
			}
			continue
		}
		if h.host || r.host || r.squeezed && h.serves() {
			return nil, false
		}
		crowd++
		if h.j != nil {
			if n := h.j.v.PlacementCost.HostLimit(); n > 0 && (limit == 0 || n < limit) {
				limit = n
			}
		}
	}
	if r.slot && slots < 1 || limit > 0 && crowd > limit || !m.gains(r, g) || m.crowdsLaunch(r, g) || !m.agreed && !(m.bears(r, g) && m.widens(r, g)) {
		return nil, false
	}
	if r.width == 0 {
		return nil, true
	}
	devs := m.chooseCards(r, g)
	return devs, devs != nil
}

// bears says whether what someone is waiting on keeps its room even if every
// job of unknown size beside it turns out large, as one like it may have. More
// such work starts whatever others may take: should memory run short, what it
// outranks goes back, and stopping that beforehand would cost it for nothing.
func (m *machine) bears(r *route, g gone) bool {
	left, room := m.free("ram", g)-r.ram, m.lends(g)
	serves, guess := false, r.guessed
	if guess {
		left -= max(0, m.reach(r.j, room)-r.ram)
	}
	for _, h := range m.holds {
		switch {
		case g != nil && g(h):
		case h.serves():
			serves = true
		case h.guesses():
			guess = true
			left -= max(0, max(m.reach(h.j, room), m.like(h.j).usual)-h.need["ram"])
		}
	}
	return !serves || !guess || urgent(r.j) || left >= 0
}

// widens says whether one more job of unknown size may start. What others have
// used says little about it, unless they are like it. The first starts alone.
// It climbs before those that start after it, so it is the warning: each time
// it has stayed level for as long as news of it may take, one more joins. So
// does one for each like it that ended without trouble. Those that climb hold
// others back only by what they could still take while r runs. Unless there is
// room for that, another joins once there is news of the last and a reading
// after it, and only if all of them fit once they get as large as the largest
// of those like them is on its way to.
// Beside what someone waits on, only the same work counts as like it.
// Work is never stopped to hurry this along: what g marks still counts.
func (m *machine) widens(r *route, g gone) bool {
	if !r.guessed || urgent(r.j) {
		return true
	}
	left, there, now := m.free("ram", g)-r.ram, 0, later(m.v.Sample.At, m.asOf)
	serves := false
	var oldest, last time.Time
	starts, unheard, late := now.Add(r.ready), 0, 0
	takes := 0.0 // what those that climb may still take while r runs
	for _, h := range m.holds {
		if !h.guesses() {
			serves = serves || h.serves() && (g == nil || !g(h))
			continue
		}
		if !h.begins.Before(starts.Add(m.word())) {
			continue // it only has a place kept for later, and will hear of r
		}
		there++
		last = later(last, h.start)
		if starts.Before(m.news(h)) {
			unheard++
		} else if h.a != nil && h.a.Launching && !h.begins.After(m.v.Sample.At) {
			late++ // its setup overran, so it may begin any moment
		}
		if oldest.IsZero() || h.start.Before(oldest) {
			oldest = h.start
		}
		if h.climbs() {
			if takes += max(0, h.rate*r.stays.Seconds()-float64(h.grows)); now.Sub(h.start) < 2*m.word() {
				takes = math.Inf(1) // two readings show how fast it climbs
			}
			left -= max(0, m.like(h.j).most-h.need["ram"])
		}
	}
	if there == 0 {
		return true
	}
	climb := takes > max(0, float64(m.free("ram", g)-r.ram))
	ended, next := 0, oldest
	for i := len(m.v.Unsized) - 1; i >= 0; i-- {
		x := &m.v.Unsized[i]
		if x.Over || next.Sub(x.End) > m.word() {
			break // trouble, or a pause longer than news may take, starts it over
		}
		if x.Start.Before(next) {
			next = x.Start
		}
		if x.Well && (x.Work == r.j.v.Work || !serves && alike(r.j, x)) {
			ended++
		}
	}
	switch {
	case left < 0 && climb:
		return false
	case there <= ended:
		return true
	case climb:
		return now.Sub(last) >= 2*m.word()
	}
	if serves {
		return unheard+late == 0
	}
	return unheard == 0 || unheard < there-unheard
}

// word is how long news of how a job does at first may take, and news when
// that of h has come.
func (m *machine) word() time.Duration    { return max(m.v.Allowance, time.Second) }
func (m *machine) news(h *hold) time.Time { return h.begins.Add(m.word()) }

// alike says whether x tells how large j may get: it is the same work, or
// ran since j began to wait.
func alike(j *job, x *contract.UnsizedRun) bool {
	return !x.Start.Before(j.v.Queued) || x.Work == j.v.Work
}

// sizes is what jobs of unknown size there say about another like them.
type sizes struct {
	usual int64 // what nearly every one of them took, or is on its way to
	most  int64 // the most one that runs now is on its way to
	told  bool  // there are enough to tell nearly every one from the largest
}

// like is what those like j say: the same work, or started since j began to
// wait. So one large job among many small ones does not make each of them wait
// for that much, nor does one that was there before they came.
func (m *machine) like(j *job) sizes {
	if j == nil || urgent(j) { // production starts whatever others took
		return sizes{}
	}
	s, ok := m.likes[j]
	if !ok && m.likes != nil {
		var took []int64
		for i := range m.took {
			if x := &m.took[i]; alike(j, x) {
				took = append(took, clamp(x.RAM))
				if x.End.IsZero() {
					s.most = max(s.most, clamp(x.RAM))
				}
			}
		}
		if len(took) > 0 {
			s.usual, s.told = took[ninth(len(took))], ninth(len(took)) < len(took)-1
		}
		m.likes[j] = s
	}
	return s
}

// tally puts the sizes of jobs of unknown size, ended or not, in order.
func (m *machine) tally() {
	m.took, m.likes = slices.Clone(m.v.Unsized), map[*job]sizes{}
	for _, h := range m.holds {
		if h.read && h.guesses() {
			x := contract.UnsizedRun{Start: h.start, RAM: uint64(h.need["ram"])}
			if h.j != nil {
				x.Work = h.j.v.Work
			}
			m.took = append(m.took, x)
		}
	}
	slices.SortStableFunc(m.took, func(a, b contract.UnsizedRun) int { return cmp.Compare(a.RAM, b.RAM) })
}

// climbs says whether h, whose size nobody knew, still grows: at its present
// pace it gains at least half its size again in the time it has run.
func (h *hold) climbs() bool { return h.read && h.grows > (h.need["ram"]-h.grows)/2 }

// lends is the RAM there for all but what serves someone.
func (m *machine) lends(g gone) int64 {
	return m.free("ram", func(h *hold) bool { return g != nil && g(h) || !h.serves() })
}

// reach is how large j may get there if nobody knows: as large as nearly every
// job like it once enough of those are there to tell, as nearly any job until
// then, or all of room. No less than one like it that runs is on its way to.
func (m *machine) reach(j *job, room int64) int64 {
	switch s := m.like(j); {
	case s.told:
		return min(room, max(s.usual, s.most))
	case m.large > 0:
		return min(room, max(m.large, s.most))
	}
	return room
}

// guesses says whether nobody knows yet how much memory h will take.
func (h *hold) guesses() bool {
	if h.a != nil {
		return h.a.Guessed && h.known == nil
	}
	return h.r != nil && h.r.guessed
}

// gains says whether adding r's use of the processors is worth it. While
// cores sit unused more work raises the machine's output, up to the point
// where it would take more from the work already there than it adds. Work it
// outranks shares its cores with it, which only slows that work. It may never
// slow work that outranks it. A GPU job is worth its cores: its GPU would
// otherwise sit still. A job that lost its machine doesn't wait for a core: it
// shares those that work of its own rank or lower uses, but not with others
// that came this way, or one machine could get all that another had.
func (m *machine) gains(r *route, g gone) bool {
	idle, outranked := m.gets(r.j, m.spare(g), g), slices.ContainsFunc(m.holds, func(h *hold) bool { return (g == nil || !g(h)) && h.tier < r.j.tier })
	want := min(r.cores, m.cores)
	if r.j.v.CutOff {
		left := m.cores
		for _, h := range m.holds {
			if (h.tier < r.j.tier || h.cutOff()) && (g == nil || !g(h)) {
				left -= h.asks()
			}
		}
		if want <= left+1e-9 {
			return true
		}
	}
	if least := float64(r.v.MinCPUCores); least > 0 && idle+1e-9 < min(least, m.cores) {
		return false
	}
	sated := m.sated("cpu") && idle <= m.idle // measured with the work that is there now
	if want <= idle+1e-9 {
		return r.width > 0 || !sated
	}
	if outranked {
		return false
	}
	below := m.below(r.j.tier, g)
	room := m.gets(r.j, m.spare(g)+below, g) // stopping what it outranks would add nothing to this
	if r.width > 0 || want <= room+1e-9 {
		return true
	}
	busy := m.cores - room
	return room > 0 && (below > 0 || !sated) && room >= busy*(want-room)/(busy+want)
}

// below is how many cores work ranked under tier uses, once the work g marks
// is gone.
func (m *machine) below(tier int, g gone) float64 {
	n := 0.0
	for _, h := range m.holds {
		if h.tier > tier && (g == nil || !g(h)) {
			n += h.cores
		}
	}
	return n
}

// gets is how many of n cores j would get if it started once the work g marks
// is gone. Work there that ranks as high takes the cores it waits for first,
// so there are no more than if nothing it outranks were there, and cores that
// are lent go to work only once. Nothing waits for a core that nobody uses now.
// Work that someone waits on starts all the same.
func (m *machine) gets(j *job, n float64, g gone) float64 {
	if urgent(j) {
		return n
	}
	left := m.cores
	for _, h := range m.holds {
		if h.tier <= j.tier && (g == nil || !g(h)) {
			left -= h.asks()
		}
	}
	return min(n, max(m.idle-m.lent, left))
}

// asks is how many cores h uses, or would if it didn't have to wait for them.
func (h *hold) asks() float64 {
	switch {
	case h.wants != nil:
		return *h.wants
	case h.a != nil && !h.a.Paused: // it has hardly had a processor yet, so what it used says nothing
		return max(h.cores, h.a.Cores)
	}
	return h.cores
}

// cutOff says whether h's job came here because its machine went silent.
func (h *hold) cutOff() bool {
	return h.a != nil && h.a.CutOff || h.a == nil && h.j != nil && h.j.v.CutOff
}

// spare is how many cores are unused once the work g marks is gone.
func (m *machine) spare(g gone) float64 {
	n := m.idle
	for _, h := range m.holds {
		if g != nil && g(h) {
			n += h.cores
		}
	}
	return n
}

// launches is how many more launches its worker would prepare once the work g
// marks is gone: each of those still launching gives its place back.
func (m *machine) launches(g gone) int {
	n := m.setups
	for _, h := range m.holds {
		if g(h) && (h.a == nil && h.j != nil && h.j.start == h || h.a != nil && h.a.Launching && !h.a.Exited) {
			n++
		}
	}
	return n
}

func (m *machine) sated(limit string) bool {
	f := m.v.Sample.Fill
	return f.Verdict == contract.FillHold && f.Limit == limit
}

// crowdsLaunch protects a CUDA launch on a unified machine: until its command
// starts, its worker needs RAM that is free at once or that it can free itself.
func (m *machine) crowdsLaunch(r *route, g gone) bool {
	ram := m.pools["ram"]
	if ram.reclaim == 0 || m.atOnce(g) >= r.ram {
		return false
	}
	for _, c := range m.cards {
		if !c.d.UnifiedCUDA() || m.peers(c, g) < 2 {
			continue
		}
		for _, h := range m.holds {
			if (h.a == nil || h.a.Launching) && slices.Contains(h.devs, c.d.ID) && (g == nil || !g(h)) {
				return true
			}
		}
	}
	return false
}

// noServer says whether r would find no GPU server to start on.
func (m *machine) noServer(r *route) bool {
	return m.noSpare && !r.j.v.NoGPUServer && contract.UsesGPUServer(r.j.v.Class, r.whole) && slices.ContainsFunc(r.cards, func(c *card) bool { return c.d.UnifiedCUDA() })
}

// fails says whether that has lasted.
func (m *machine) fails(now time.Time, r *route) bool {
	return m.noSpare && now.Sub(m.failing) >= serverTries && m.noServer(r)
}

// bare is the RAM that is free without freeing any cache.
func (m *machine) bare() int64 {
	ram := m.pools["ram"]
	if ram == nil {
		return 0
	}
	return ram.free - ram.cache
}

// ungrown is the RAM running work was granted beyond what it is counted for
// here. The worker still sets it aside when it checks a launch.
func (m *machine) ungrown(g gone) (n int64) {
	for _, h := range m.holds {
		if h.a != nil && (g == nil || !g(h)) {
			n += max(0, clamp(h.a.Expected["ram"])-h.need["ram"])
		}
	}
	return n
}

// uncached says whether the worker would let r launch as things stand, with no
// cache freed. Only on a card that others use too must its RAM be wholly free.
func (m *machine) uncached(r *route) bool {
	room := m.bare()
	if len(r.cards) > 0 && !slices.ContainsFunc(r.cards, func(c *card) bool { return m.peers(c, nil) > 0 }) {
		room = m.free("ram", nil)
	}
	return r.ram+m.ungrown(nil) <= room
}

// atOnce is the RAM that is free or that the worker can free before a launch.
// It is counted as the worker will, or it would refuse what is started here.
func (m *machine) atOnce(g gone) int64 {
	ram := m.pools["ram"]
	if ram == nil {
		return 0
	}
	return m.free("ram", g) - ram.reclaim - m.ungrown(g)
}

// launchRoom is the RAM that r could launch into, counted as the worker does
// when it checks the launch.
func (m *machine) launchRoom(r *route, g gone) int64 {
	if m.atOnceFor(r, g) {
		return m.atOnce(g)
	}
	return m.free("ram", g) - m.ungrown(g)
}

// atOnceFor says whether r's RAM has to be free at once: others are on its card.
func (m *machine) atOnceFor(r *route, g gone) bool {
	return slices.ContainsFunc(r.cards, func(c *card) bool { return c.d.UnifiedCUDA() && m.peers(c, g) > 0 })
}

// aside is the usable RAM here that is not room for h's launch.
func (m *machine) aside(h *hold) int64 {
	itself := func(o *hold) bool { return o == h }
	for _, pl := range m.v.Sample.Pools {
		if pl.Name == "ram" {
			return clamp(pl.Launches(m.atOnceFor(h.r, itself))) - m.launchRoom(h.r, itself)
		}
	}
	return 0
}

func (m *machine) peers(c *card, g gone) int {
	n := 0
	for _, h := range m.holds {
		if slices.Contains(h.devs, c.d.ID) && (g == nil || !g(h)) {
			n++
		}
	}
	return n
}

// cardFits says whether r can use c beside what stays on it.
func (m *machine) cardFits(c *card, r *route, g gone) bool {
	peers, risk, customers, serves := 0, r.run, r.j.v.Class == "production", false
	for _, h := range m.holds {
		if !slices.Contains(h.devs, c.d.ID) || g != nil && g(h) {
			continue
		}
		risk += max(0, h.end.Sub(h.start))
		customers = customers || h.a != nil && h.a.Class == "production" || h.j != nil && h.j.v.Class == "production"
		serves = serves || h.serves()
		if peers++; !contract.SharesDevice(h.whole, r.whole) || h.r != nil && !h.r.sharesWell() {
			return false
		}
	}
	if peers > 0 {
		if r.guessed && (c.d.Platform == "xpu" || serves && c.pool != nil) {
			return false // one that runs out of memory there can take the others with it
		}
		// A fault takes everything on the card with it, so sharing has to
		// gain more than that loses. Production shares until a shared run has
		// faulted more than runs alone do, and then waits for proof.
		s := r.est.Sharing
		if customers && s.Loss() > 0 && !s.Safe() || s.Loss()*float64(risk) >= float64(r.run) && s.Loss() > 0 {
			return false
		}
		if c.full || !r.sharesWell() || c.d.UnifiedCUDA() && m.atOnce(g) < r.ram {
			return false
		}
	}
	if c.pool == nil {
		return c.d.Unified
	}
	free := m.free(c.d.ID, g)
	if r.rest { // nothing says how much it needs: it gets a card to itself until measured
		return peers == 0 && free >= max(1, r.leastCard)
	}
	return free >= r.card
}

// sharesWell is false once measured runs show that two at a time on one card
// take longer than one after the other.
func (r *route) sharesWell() bool {
	d := r.est.DeviceTiming
	return d.Solo == 0 || d.Shared == 0 || d.Shared < 2*d.Solo
}

// chooseCards prefers a card no bigger job is waiting for, then the first to be free, then the least busy, then the tightest that fits.
func (m *machine) chooseCards(r *route, g gone) []string {
	type choice struct {
		id     string
		wanted bool
		at     time.Time // when what is there now has gone
		peers  int
		free   int64
	}
	var fits []choice
	for _, c := range r.cards {
		if c.off == "" && m.cardFits(c, r, g) {
			wanted := slices.ContainsFunc(m.claims, func(cl *claim) bool { return slices.Contains(cl.devs, c.d.ID) })
			var at time.Time
			for _, h := range m.holds {
				if g != nil && g(h) && (h.need[c.d.ID] > 0 || slices.Contains(h.devs, c.d.ID)) {
					at = later(at, h.end)
				}
			}
			fits = append(fits, choice{c.d.ID, wanted, at, m.peers(c, g), m.free(c.d.ID, g)})
		}
	}
	if len(fits) < r.width {
		return nil
	}
	slices.SortStableFunc(fits, func(a, b choice) int {
		return cmp.Or(falseFirst(a.wanted, b.wanted), a.at.Compare(b.at), cmp.Compare(a.peers, b.peers), cmp.Compare(a.free, b.free))
	})
	set := make([]string, 0, r.width)
	var walk func(int) []string
	walk = func(from int) []string {
		if len(set) == r.width {
			ids := slices.Sorted(slices.Values(set))
			if r.allows(ids) {
				return ids
			}
			return nil
		}
		for i := from; i <= len(fits)-(r.width-len(set)); i++ {
			set = append(set, fits[i].id)
			if ids := walk(i + 1); ids != nil {
				return ids
			}
			set = set[:len(set)-1]
		}
		return nil
	}
	return walk(0)
}

func falseFirst(a, b bool) int {
	switch {
	case a == b:
		return 0
	case b:
		return -1
	}
	return 1
}

// add charges r on its machine. The returned hold can be dropped again.
func (m *machine) add(r *route, devs []string, start time.Time) *hold {
	h := &hold{j: r.j, r: r, need: r.need(devs), cores: min(r.cores, m.cores), devs: devs, whole: r.whole, host: r.host, slot: r.slot, tier: r.j.tier, start: start, begins: start}
	m.restore(h)
	return h
}

func (m *machine) restore(h *hold) {
	m.charge(h, 1)
	m.holds = append(m.holds, h)
}

func (m *machine) drop(h *hold) {
	m.charge(h, -1)
	m.holds = slices.DeleteFunc(m.holds, func(o *hold) bool { return o == h })
}

func (m *machine) charge(h *hold, sign int64) {
	for name, n := range h.need {
		if pl := m.pools[name]; pl != nil {
			pl.free -= sign * n
		}
	}
	m.idle -= float64(sign) * h.cores
	if h.slot {
		m.slots -= int(sign)
	}
}

// need is what r reserves in each pool on the cards it gets.
func (r *route) need(devs []string) map[string]int64 {
	n := map[string]int64{"ram": r.ram}
	if r.guest != "" {
		n[r.guest] = r.ram
	}
	for _, c := range r.cards {
		if c.pool == nil || !slices.Contains(devs, c.d.ID) {
			continue
		}
		switch {
		case r.whole:
			n[c.d.ID] = clamp(c.d.MemoryBytes)
		case r.rest:
			n[c.d.ID] = max(1, r.m.free(c.d.ID, nil))
		default:
			n[c.d.ID] = r.card
		}
	}
	return n
}
