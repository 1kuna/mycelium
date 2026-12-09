package plan

import (
	"cmp"
	"math"
	"slices"
	"time"

	"mycelium/v7/contract"
)

// route is one way a job can run: one variant on one machine.
type route struct {
	j         *job
	m         *machine
	vi        int
	v         *contract.Variant
	est       contract.Estimate
	host      int64 // E on RAM
	card      int64 // E per card
	cores     float64
	scratch   int64
	wholeDev  bool
	wholeHost bool
	cands     []*device // cards it may use, in ID order
	ruled     string    // the machine can never run this variant: why
	block     *contract.Reason
	devices   []string // its cards now, or at its earliest start
	fits      bool
	fence     *fence // a higher-ranked head's fence refuses it
	start     time.Time
	known     bool // start is known
	prepare   bool
}

func (r *route) open() bool      { return r.ruled == "" && r.block == nil }
func (r *route) startable() bool { return r.open() && r.fits && r.fence == nil }

func (r *route) cardNeed(d *device) int64 {
	if r.wholeDev {
		return d.ceil
	}
	return r.card
}

// need is the room the route reserves: E on RAM and on each discrete card.
func (r *route) need(cards []string) map[string]int64 {
	n := map[string]int64{"ram": r.host}
	for _, id := range cards {
		for _, d := range r.cands {
			if d.d.ID == id && d.pool != nil {
				n[id] = r.cardNeed(d)
			}
		}
	}
	return n
}

// endsBy reports that the route, started at start, ends before until even
// at its duration's upper bound.
func (r *route) endsBy(start, until time.Time) bool {
	end, ok := r.upper(start)
	return ok && !end.After(until)
}

// upper is the route's end, started at start, at its duration's upper bound.
func (r *route) upper(start time.Time) (time.Time, bool) {
	e := r.est
	if e.Duration == contract.Unknown || e.Spread == contract.Unknown || e.Setup == contract.Unknown {
		return time.Time{}, false
	}
	return start.Add(e.Setup + e.Duration + e.Spread), true
}

// routes evaluates every variant of a job on every machine.
func (p *pass) routes(j *job) []*route {
	out := make([]*route, 0, len(p.machines)*len(j.v.Variants))
	for _, m := range p.machines {
		for vi := range j.v.Variants {
			out = append(out, p.evaluate(j, vi, m))
		}
	}
	return out
}

func (p *pass) evaluate(j *job, vi int, m *machine) *route {
	v := &j.v.Variants[vi]
	return p.evaluateVariant(j, vi, m, v, p.estimate(j, vi, m))
}

func (p *pass) evaluateVariant(j *job, vi int, m *machine, v *contract.Variant, e contract.Estimate) *route {
	r := &route{j: j, m: m, vi: vi, v: v, est: e}
	if r.ruled = ruleOut(j.v, v, m); r.ruled != "" {
		return r
	}
	r.host = clampBytes(r.est.PeakHost)
	r.cores = r.est.Cores
	if r.cores <= 0 {
		r.cores = float64(v.CPUCores)
	}
	r.scratch = clampBytes(v.MinScratch)
	r.wholeHost = v.Exclusive && v.Cards == 0
	r.wholeDev = v.Cards > 0 && (v.Exclusive || r.est.PeakCard == contract.WholeCard)
	if !r.wholeDev {
		r.card = clampBytes(r.est.PeakCard)
	}
	switch ram := m.pools["ram"]; {
	case ram != nil && r.host > ram.ceil:
		r.ruled = "too small for its expected peak"
	case r.cores > float64(m.v.Inventory.LogicalCPUs):
		r.ruled = "too few cores"
	case r.scratch > m.diskCeil:
		r.ruled = "too little disk above the floor"
	}
	if r.ruled != "" {
		return r
	}
	var off string
	if v.Cards > 0 {
		live := 0
		for _, d := range m.devices {
			if d.d.Platform != v.Target.Platform || d.d.MemoryBytes < v.MinDeviceBytes || (j.v.PinDevice != "" && d.d.ID != j.v.PinDevice) ||
				!r.wholeDev && !d.d.Unified && d.ceil < r.card {
				continue
			}
			r.cands = append(r.cands, d)
			if d.off == "" {
				live++
			} else if off == "" {
				off = d.off
			}
		}
		if len(r.cands) == 0 {
			r.ruled = "no card can meet its device requirements"
			return r
		}
		if live == 0 {
			b := p.reason(contract.ReasonMachineOff, m.v.ID, nil, off)
			r.block = &b
		}
		r.cands = slices.DeleteFunc(r.cands, func(d *device) bool { return d.off != "" })
		if live > 0 && !slices.ContainsFunc(r.cands, func(d *device) bool { return d.d.Unified || d.pool != nil }) {
			by := p.soon(m)
			b := p.reason(contract.ReasonMachineSilent, m.v.ID, &by, "no memory reading")
			r.block = &b
		}
		r.cands = m.uncontestedFirst(j, r.cands)
	}
	if m.block != nil {
		r.block = m.block
	}
	if r.block != nil {
		return r
	}
	if m.disk < r.scratch {
		by := p.soon(m)
		b := p.reason(contract.ReasonWaitingForRoom, m.v.ID, &by, "disk above the floor: the sweep frees rebuildable entries")
		r.block = &b
		return r
	}
	r.prepare = !contract.Prepared(*v, m.v.Ready)
	var g gone // what has released by the route's start
	if cards, ok := m.fit(r, nil); ok {
		r.fits, r.devices, r.start, r.known = true, cards, p.now, true
	} else if r.start, r.devices, g, r.known = m.earliest(r, p.now); !r.known {
		cards, reach := m.fit(r, every)
		if !reach {
			b := p.reason(contract.ReasonOwnerBusy, m.v.ID, nil, "other programs on the machine use the room it needs")
			r.block = &b
			return r
		}
		r.devices, g = cards, every
	}
	r.fence = p.fenceOf(r, g)
	return r
}

// fenceOf is the first higher-ranked head's fence that refuses r. Before it
// is refused, r tries every other card it can hold at its start, and
// takes the first every fence admits (MY-70): a card no head needs serves it
// as well as one a head is due to get.
func (p *pass) fenceOf(r *route, g gone) *fence {
	m := r.m
	start := r.startOr(p.soon(m))
	first := r.refusingFence(start)
	if first == nil || r.v.Cards == 0 {
		return first
	}
	tried := r.devices
	for _, d := range r.cands {
		if slices.Contains(tried, d.d.ID) || !m.cardFree(d, r, g) {
			continue
		}
		r.devices = []string{d.d.ID}
		if r.refusingFence(start) == nil {
			return nil
		}
	}
	r.devices = tried
	return first
}

func (r *route) refusingFence(start time.Time) *fence {
	for _, f := range r.m.fences {
		if f.head.rank.compare(r.j.rank) < 0 && !f.admits(r, start) {
			return f
		}
	}
	return nil
}

// uncontestedFirst orders cards so the ones fewer higher-ranked heads here
// can use come first: lower-ranked work leaves heads the cards they need
// when another card serves it as well.
func (m *machine) uncontestedFirst(j *job, cands []*device) []*device {
	if len(m.fences) == 0 || len(cands) < 2 {
		return cands
	}
	heads := func(d *device) int {
		n := 0
		for _, f := range m.fences {
			if f.head.rank.compare(j.rank) < 0 && slices.Contains(f.r.cands, d) {
				n++
			}
		}
		return n
	}
	slices.SortStableFunc(cands, func(a, b *device) int { return cmp.Compare(heads(a), heads(b)) })
	return cands
}

func (r *route) startOr(t time.Time) time.Time {
	if r.known {
		return r.start
	}
	return t
}

func clampBytes(b uint64) int64 { return int64(min(b, math.MaxInt64)) }

// ruleOut is the hard-fact veto list that rules a machine out for a variant
// for good (spec §2.4 item 2), or, for a failed qualification check, until a
// fingerprint, the digest or an explicit check decides it again. Withheld machines (off, silent, lending off,
// owner pressure, a short disk) are blocks, not rule-outs.
func ruleOut(jv *contract.JobView, v *contract.Variant, m *machine) string {
	inv := &m.v.Inventory
	switch {
	case !v.Target.Matches(inv.Kind):
		return "no variant for " + inv.Kind.OS + "/" + inv.Kind.Arch
	case jv.PinHost != "" && jv.PinHost != m.v.ID:
		return "pinned to another host"
	case jv.Allowed != nil && !slices.Contains(jv.Allowed, m.v.ID):
		return "not on the allow-list"
	case slices.Contains(jv.Excluded, m.v.ID):
		return "excluded"
	case v.MinHostBytes > inv.RAMBytes:
		return "too little memory"
	case v.MinCPUCores > inv.LogicalCPUs:
		return "too few cores"
	case (v.Isolation == "sandboxed" || v.Isolation == "ci") && len(inv.Sandbox) == 0:
		return "no sandbox"
	case jv.ResumeTargets != nil && !slices.ContainsFunc(jv.ResumeTargets, func(t contract.ExecutionTarget) bool { return t.On(inv.Kind) == v.Target.On(inv.Kind) }):
		return "its checkpoint can't resume on this target"
	}
	for _, t := range v.Tools {
		if !slices.Contains(inv.Tools, t) {
			return "missing tool " + t
		}
	}
	if !jv.Recheck && v.Extension != "" && slices.Contains(m.v.Ready, contract.FailedKey(*v)) {
		return "the qualification check of extension " + cmp.Or(jv.Extension, v.Extension) + " failed on " + contract.VariantKey(*v) +
			": fix the extension or the machine, then run myce extension check"
	}
	return ""
}

// estimate is core's estimate for the route, or the no-history estimate
// the design's table gives when core has none.
func (p *pass) estimate(j *job, vi int, m *machine) contract.Estimate {
	if e, ok := j.v.Estimates[contract.RouteKey{Variant: vi, Machine: m.v.ID}]; ok {
		return e
	}
	v := &j.v.Variants[vi]
	e := contract.Estimate{Duration: contract.Unknown, Spread: contract.Unknown, Success: 1, Cores: float64(v.CPUCores),
		SaveTime: contract.Unknown, PeakHost: v.FirstRunHost}
	switch {
	case m.unified && v.Cards > 0:
		e.PeakHost += v.FirstRunDevice
	case v.Cards > 0:
		e.PeakCard = contract.WholeCard
	}
	e.DeclaredHost = e.PeakHost > 0
	if !contract.Prepared(*v, m.v.Ready) {
		e.Setup = contract.Unknown
	}
	return e
}

// cost is a route's place in the one objective, T = wait + setup +
// duration / success.
type cost struct {
	t, fixed, dur, spread time.Duration
	s                     float64
	fixedKnown            bool
}

func (p *pass) cost(r *route) cost {
	wait := time.Duration(0)
	switch {
	case r.fence != nil:
		wait = contract.Unknown
		if r.fence.known && r.fence.dur != contract.Unknown {
			wait = max(0, r.fence.until.Add(r.fence.dur).Sub(p.now))
		}
	case !r.fits && r.known:
		wait = r.start.Sub(p.now)
	case !r.fits:
		wait = contract.Unknown
	}
	e := r.est
	c := cost{t: e.T(wait), dur: e.Duration, s: e.Success, spread: contract.Unknown}
	if e.Setup != contract.Unknown && wait != contract.Unknown {
		c.fixed, c.fixedKnown = wait+e.Setup, true
	}
	if e.Spread != contract.Unknown && e.Success > 0 {
		c.spread = time.Duration(float64(e.Spread) / e.Success)
	}
	return c
}

// clearlyBetter is the evidence rule: two routes whose T differ by less than
// their combined spread tie. With both durations unknown, one route is
// clearly better only when it is no worse in its known fixed part (wait plus
// setup) and in success, and better in one: then it wins for any duration.
func clearlyBetter(a, b cost) bool {
	if a.t != contract.Unknown && b.t != contract.Unknown {
		if a.spread == contract.Unknown || b.spread == contract.Unknown || a.spread > math.MaxInt64-b.spread {
			return false
		}
		return b.t-a.t > a.spread+b.spread
	}
	if a.dur == contract.Unknown && b.dur == contract.Unknown && a.fixedKnown && b.fixedKnown {
		return a.fixed <= b.fixed && a.s > b.s || a.fixed < b.fixed && a.s >= b.s
	}
	return false
}

// best takes the routes no other route is clearly better than, and breaks
// the tie by today's order. why says what decided it.
func (p *pass) best(rs []*route) (*route, string) {
	costs := make([]cost, len(rs))
	for i, r := range rs {
		costs[i] = p.cost(r)
	}
	var b *route
	dominated := 0
	for i, r := range rs {
		beaten := false
		for k := range rs {
			if k != i && clearlyBetter(costs[k], costs[i]) {
				beaten = true
				break
			}
		}
		if beaten {
			dominated++
			continue
		}
		if b == nil || p.tie(r, b) < 0 {
			b = r
		}
	}
	switch {
	case len(rs) == 1:
		return b, "only route"
	case dominated == len(rs)-1:
		return b, "expected first to an accepted result"
	}
	why := "tie"
	for _, r := range rs {
		if r != b {
			if c, name := p.tieKey(b, r); c < 0 && name != "" {
				why = "tie: " + name
				break
			}
		}
	}
	return b, why
}

func (p *pass) tie(a, b *route) int {
	c, _ := p.tieKey(a, b)
	return c
}

// tieKey is today's order (spec §2.4 item 4), after starting now beats
// waiting: fewer jobs whose only opening is there, least scarce machine
// (MY-18), CPU work off card machines, a warm input cache, an existing
// environment, the smaller machine, then the machine ID and the variant order.
func (p *pass) tieKey(a, b *route) (int, string) {
	if c := compareBool(!a.startable(), !b.startable()); c != 0 {
		return c, "starts now"
	}
	if c := cmp.Compare(a.m.openings, b.m.openings); c != 0 {
		return c, "fewer jobs whose only opening is there"
	}
	if c := cmp.Compare(a.m.scarcity, b.m.scarcity); c != 0 {
		return c, "least scarce machine"
	}
	if c := compareBool(a.v.Cards == 0 && a.m.cards, b.v.Cards == 0 && b.m.cards); c != 0 {
		return c, "CPU work off card machines"
	}
	if c := cmp.Compare(cold(a), cold(b)); c != 0 {
		return c, "warm cache"
	}
	if c := compareBool(a.prepare, b.prepare); c != 0 {
		return c, "existing environment"
	}
	if c := cmp.Compare(a.m.v.Inventory.RAMBytes, b.m.v.Inventory.RAMBytes); c != 0 {
		return c, "smaller machine"
	}
	if c := compareStrings(a.m.v.ID, b.m.v.ID); c != 0 {
		return c, "machine ID"
	}
	return cmp.Compare(a.vi, b.vi), "variant order"
}

// cold counts the job's input cache keys the route's machine lacks.
func cold(r *route) int {
	n := 0
	for _, k := range r.j.v.Inputs {
		if !slices.Contains(r.m.v.Cached, k) {
			n++
		}
	}
	return n
}
