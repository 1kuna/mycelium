// Package learn folds ended attempts into the one estimate per (work,
// variant, machine) the planner prices routes with (design-proposal.md,
// "Never stuck: one estimate, one objective", and memory v2's R5 and R6).
//
// Build is pure: observations in, an Estimator out. No benchmark, probe or
// forecast feeds it (MY-49); only attempts that ended for a job or machine
// cause teach it. Planned and cancelled ends teach nothing.
package learn

import (
	"cmp"
	"maps"
	"math"
	"slices"
	"time"

	"mycelium/v7/contract"
)

// horizon is memory v2's window of 20 clean runs (the window's maximum
// covers the next run 95% of the time). Every other term decays over the
// same horizon, so one number says how far back the estimate looks: each
// newer observation of a key weighs the older ones by 1 - 1/horizon.
const horizon = 20

const decay = 1 - 1.0/horizon

// moments is a decayed weighted mean and variance.
type moments struct{ w, w2, s1, s2 float64 }

func (m *moments) add(x float64) {
	m.w = m.w*decay + 1
	m.w2 = m.w2*decay*decay + 1
	m.s1 = m.s1*decay + x
	m.s2 = m.s2*decay + x*x
}

func (m *moments) known() bool { return m != nil && m.w > 0 }

func (m *moments) mean() float64 { return m.s1 / m.w }

// samples is the effective sample count, w^2 / sum of squared weights.
func (m *moments) samples() float64 { return m.w * m.w / m.w2 }

// spread includes the uncertainty of the mean itself (mean/sqrt(n)), so a
// single sample's spread is the sample, as the design asks.
func (m *moments) spread() float64 {
	mean := m.mean()
	return math.Sqrt(max(0, m.s2/m.w-mean*mean) + mean*mean/m.samples())
}

// route is everything learned for one work and variant in one scope: one
// job on one machine (a job's own attempts outrank its kind's), one
// machine, or one platform (the variant's OS, arch and backend plus the
// machine's memory layout).
type route struct {
	run, cores, save moments
	ok, ends         float64             // decayed accepted and attributed ends
	setup            map[string]*moments // machine scope: by fingerprint; platform scope: by machine
}

// window is memory v2's per-pool expected peak state for one work on one
// platform family.
type window struct {
	peaks  []uint64 // last horizon clean accepted peaks, oldest first
	raised uint64   // R5: 2 x max(peak, E) after a stop over E or a kernel kill
	from   uint64   // max(peak, E) that the raise doubled
}

func (w *window) e() uint64 {
	var e uint64
	for _, p := range w.peaks {
		e = max(e, p)
	}
	return e
}

func (w *window) addPeak(bytes uint64) {
	w.peaks = append(w.peaks, bytes)
	if len(w.peaks) > horizon {
		w.peaks = w.peaks[1:]
	}
}

type estimator struct {
	routes   map[string]*route
	windows  map[string]*window
	siblings map[string]*window // work|family|pool -> clean peaks across siblings of same command + env
	firsts   map[string][]uint64 // family|pool -> each work's first clean peak (R6 step 5)
	rate     map[string]*ratio   // machine -> staging bytes over setup seconds
	staged   map[contract.WorkKey]*moments
}

type ratio struct{ bytes, secs float64 }

// Build folds observations into an Estimator. Observations dated after now
// are not facts yet and are left out.
func Build(obs []contract.Observation, now time.Time) contract.Estimator {
	e := &estimator{routes: map[string]*route{}, windows: map[string]*window{}, siblings: map[string]*window{},
		firsts: map[string][]uint64{}, rate: map[string]*ratio{}, staged: map[contract.WorkKey]*moments{}}
	sorted := make([]*contract.Observation, 0, len(obs))
	for i := range obs {
		if !obs[i].At.After(now) {
			sorted = append(sorted, &obs[i])
		}
	}
	slices.SortStableFunc(sorted, func(a, b *contract.Observation) int {
		return a.At.Compare(b.At) // equal timestamps keep commit order
	})
	seen := map[string]bool{}
	for _, o := range sorted {
		e.fold(o, seen)
	}
	return e
}

func (e *estimator) route(k string) *route {
	r := e.routes[k]
	if r == nil {
		r = &route{setup: map[string]*moments{}}
		e.routes[k] = r
	}
	return r
}

func (r *route) addSetup(key string, d time.Duration) {
	m := r.setup[key]
	if m == nil {
		m = &moments{}
		r.setup[key] = m
	}
	m.add(d.Seconds())
}

func jobKey(job, variant, machine string) string {
	return job + "\x00" + variant + "\x00j:" + machine
}

func machineKey(w contract.WorkKey, variant, machine string) string {
	return string(w) + "\x00" + variant + "\x00m:" + machine
}

func platformKey(w contract.WorkKey, variant, layout string) string {
	return string(w) + "\x00" + variant + "\x00p:" + layout
}

func family(variant, layout string) string { return variant + "/" + layout }

func (e *estimator) fold(o *contract.Observation, seen map[string]bool) {
	if o.Outcome != contract.OutcomeAccepted && o.Outcome != contract.OutcomeJobFault && o.Outcome != contract.OutcomeHostFault {
		return // planned and cancelled ends teach nothing
	}
	layout := o.Platform.MemoryLayout
	exact, plat := e.route(machineKey(o.Work, o.Variant, o.Machine)), e.route(platformKey(o.Work, o.Variant, layout))
	accepted := o.Outcome == contract.OutcomeAccepted
	scopes := []*route{exact, plat}
	if o.Job != "" {
		scopes = append(scopes, e.route(jobKey(o.Job, o.Variant, o.Machine)))
	}
	for _, r := range scopes {
		r.ok, r.ends = r.ok*decay, r.ends*decay+1
		if accepted {
			r.ok++
			r.run.add(o.Run.Seconds())
			if o.CPUCores > 0 {
				r.cores.add(o.CPUCores)
			}
		}
		if o.SaveSeconds > 0 {
			r.save.add(o.SaveSeconds)
		}
	}
	// Setup is staging plus build and check: the build part is learned per
	// route, staging as the machine's rate (bytes over staging time).
	if build := o.Setup - o.Staging; accepted && build > 0 {
		exact.addSetup(o.Fingerprint, build)
		plat.addSetup(o.Machine, build)
	}
	if o.StagedBytes > 0 && o.Staging > 0 {
		r := e.rate[o.Machine]
		if r == nil {
			r = &ratio{}
			e.rate[o.Machine] = r
		}
		r.bytes, r.secs = r.bytes*decay+float64(o.StagedBytes), r.secs*decay+o.Staging.Seconds()
	}
	st := e.staged[o.Work]
	if st == nil {
		st = &moments{}
		e.staged[o.Work] = st
	}
	st.add(float64(o.StagedBytes))
	if o.MemoryWork == "" {
		return // the execution recipe was not recorded and cannot be recovered
	}
	fam := family(o.Variant, layout)
	for pool, pk := range o.Peaks {
		k := string(o.MemoryWork) + "\x00" + fam + "\x00" + pool
		w := e.windows[k]
		if w == nil {
			w = &window{}
			e.windows[k] = w
		}
		switch {
		case accepted && pk.Clean:
			w.addPeak(pk.Bytes)
			w.raised, w.from = 0, 0
			if o.Work != "" {
				sk := string(o.Work) + "\x00" + fam + "\x00" + pool
				sw := e.siblings[sk]
				if sw == nil {
					sw = &window{}
					e.siblings[sk] = sw
				}
				sw.addPeak(pk.Bytes)
			}
			fk := string(cmp.Or(o.Work, o.MemoryWork)) + "\x00" + fam + "\x00" + pool
			if !seen[fk] {
				seen[fk] = true
				e.firsts[fam+"\x00"+pool] = append(e.firsts[fam+"\x00"+pool], pk.Bytes)
			}
		case !accepted && (pk.Killed || o.Outcome == contract.OutcomeJobFault && pk.OverE):
			w.from = max(pk.Bytes, pk.Expected)
			if pk.Expected == 0 { // historical observations did not carry the grant
				w.from = max(w.from, w.current())
			}
			w.raised = w.from + min(w.from, ^uint64(0)-w.from)
		}
	}
}

// current is the E a stop is measured against: the raise while it stands,
// else the window's maximum.
func (w *window) current() uint64 {
	if w.raised > 0 {
		return w.raised
	}
	return w.e()
}

// Estimate answers the one estimate for a route. Each term takes the exact
// machine's evidence when it has any, then the same work and variant on the
// same platform, then the no-history value the design's table gives.
func (e *estimator) Estimate(job string, work, memoryWork contract.WorkKey, v contract.Variant, m contract.MachineView) contract.Estimate {
	kind := m.Inventory.KindFor(v.Target)
	vk := contract.VariantKeyOn(v, kind)
	layout := kind.MemoryLayout
	own, exact, plat := e.routes[jobKey(job, vk, m.ID)], e.routes[machineKey(work, vk, m.ID)], e.routes[platformKey(work, vk, layout)]
	pick := func(has func(*route) bool) *route {
		for _, r := range []*route{own, exact, plat} {
			if r != nil && has(r) {
				return r
			}
		}
		return nil
	}
	out := contract.Estimate{Duration: contract.Unknown, Spread: contract.Unknown, Success: 1,
		Cores: float64(v.CPUCores), SaveTime: contract.Unknown}
	if r := pick(func(r *route) bool { return r.run.known() }); r != nil {
		out.Duration, out.Spread, out.Samples = secs(r.run.mean()), secs(r.run.spread()), r.run.samples()
	}
	if r := pick(func(r *route) bool { return r.ends > 0 }); r != nil {
		// One virtual success is the prior: no history is 1, and a route
		// that only failed is costlier but never priced out of reach.
		out.Success = (r.ok + 1) / (r.ends + 1)
	}
	if r := pick(func(r *route) bool { return r.cores.known() }); r != nil {
		out.Cores = r.cores.mean()
	}
	if r := pick(func(r *route) bool { return r.save.known() }); r != nil {
		out.SaveTime = secs(r.save.mean())
	}
	out.Setup = e.setup(work, v, m, exact, plat)
	fam := family(vk, layout)
	out.PeakHost, out.HostSource = e.peak(memoryWork, work, fam, "ram", poolMax(m, "ram", m.Inventory.RAMBytes), poolReach(m, "ram", m.Inventory.RAMBytes), firstRunHost(v, layout), true)
	out.DeclaredHost = out.HostSource == contract.MemoryDeclared
	if v.Cards > 0 && layout != "unified" {
		out.PeakCard, out.CardSource = e.peak(memoryWork, work, fam, "card", deviceReach(m, v), singleCardReach(m, v), max(v.FirstRunDevice, v.MinDeviceBytes), false)
	}
	return out
}

func secs(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// setup is zero for a prepared route apart from staging (the work's usual
// staged bytes over the machine's measured staging rate). An unprepared
// route costs its measured setup on this machine since its fingerprint,
// else its mean on the other machines of the platform, else it is unknown.
// A fingerprint change resets the machine's own term: its evidence is keyed
// by fingerprint and never returns through the platform.
func (e *estimator) setup(work contract.WorkKey, v contract.Variant, m contract.MachineView, exact, plat *route) time.Duration {
	var staging time.Duration
	if st, r := e.staged[work], e.rate[m.ID]; st.known() && st.mean() > 0 && r != nil && r.bytes > 0 {
		staging = secs(st.mean() / (r.bytes / r.secs))
	}
	if contract.Prepared(v, m.Ready) {
		return staging
	}
	if exact != nil {
		if s := exact.setup[m.Inventory.Fingerprint]; s.known() {
			return staging + secs(s.mean())
		}
	}
	var w, s1 float64
	if plat != nil {
		for _, machine := range slices.Sorted(maps.Keys(plat.setup)) { // sorted: float sums stay deterministic
			if s := plat.setup[machine]; machine != m.ID {
				w, s1 = w+s.w, s1+s.s1
			}
		}
	}
	if w > 0 {
		return staging + secs(s1/w)
	}
	return contract.Unknown
}

// peak is the unified evidence ladder for one pool:
//  1. exact-recipe raise after a proven memory stop or kernel kill, capped at
//     maxCap when the cap still exceeds what ended the attempt (R5);
//  2. exact-recipe clean window maximum (learned);
//  3. sibling clean window maximum across the same command and environment (sibling);
//  4. declared first-run size (declared);
//  5. platform family median (RAM only, capped at live reach);
//  6. cold unknown live reach (capacity: live RAM reach, or one compatible
//     discrete card's live reach — never sharding before a measurement exists).
func (e *estimator) peak(memoryWork, work contract.WorkKey, fam, pool string, maxCap, reach, typed uint64, useMedian bool) (uint64, contract.MemorySource) {
	if w := e.windows[string(memoryWork)+"\x00"+fam+"\x00"+pool]; w != nil {
		if w.raised > 0 {
			if capped := min(w.raised, maxCap); capped > w.from {
				return capped, contract.MemoryDoubled
			}
			return w.raised, contract.MemoryDoubled
		}
		if len(w.peaks) > 0 {
			return w.e(), contract.MemoryLearned
		}
	}
	if work != "" {
		if sw := e.siblings[string(work)+"\x00"+fam+"\x00"+pool]; sw != nil && len(sw.peaks) > 0 {
			return sw.e(), contract.MemorySibling
		}
	}
	if typed > 0 {
		return typed, contract.MemoryDeclared
	}
	if useMedian {
		if f := e.firsts[fam+"\x00"+pool]; len(f) > 0 {
			s := slices.Clone(f)
			slices.Sort(s)
			med := s[len(s)/2]
			if reach > 0 {
				med = min(med, reach)
			}
			return med, contract.MemoryMedian
		}
	}
	return reach, contract.MemoryCapacity
}

func firstRunHost(v contract.Variant, layout string) uint64 {
	if layout == "unified" && v.Cards > 0 {
		device := max(v.FirstRunDevice, v.MinDeviceBytes)
		return v.FirstRunHost + min(device, ^uint64(0)-v.FirstRunHost)
	}
	return v.FirstRunHost
}

// deviceReach caps a failed estimate at the largest balanced footprint the
// variant could get on this machine, even if its previous run used one card.
func deviceReach(m contract.MachineView, v contract.Variant) uint64 {
	var capacities []uint64
	for _, d := range m.Inventory.Devices {
		if d.Platform == v.Target.Platform && !d.Unified {
			capacities = append(capacities, d.MemoryBytes)
		}
	}
	slices.Sort(capacities)
	var reach uint64
	for i, capacity := range slices.Backward(capacities) {
		width := uint64(len(capacities) - i)
		reach = max(reach, min(capacity, ^uint64(0)/width)*width)
		if !v.Shardable {
			break
		}
	}
	return reach
}

// singleCardReach is the largest single compatible discrete card's live
// reach (available card memory plus listed footprints, capped at ceiling).
// Cold unknown discrete GPU work defaults to one card's reach so it fits an
// idle card with driver overhead and never shards before a measurement exists.
func singleCardReach(m contract.MachineView, v contract.Variant) uint64 {
	pools := make(map[string]contract.Pool, len(m.Sample.Pools))
	for _, p := range m.Sample.Pools {
		pools[p.Name] = p
	}
	var reach uint64
	for _, d := range m.Inventory.Devices {
		if d.Platform != v.Target.Platform || d.Unified {
			continue
		}
		card := d.MemoryBytes
		if p, ok := pools[d.ID]; ok {
			avail := p.FreeBytes
			for _, a := range m.Sample.Attempts {
				avail += a.Footprint[d.ID]
			}
			avail -= min(avail, p.ReserveBytes)
			if avail > 0 {
				card = min(avail, p.Ceiling())
			} else {
				card = p.Ceiling()
			}
		}
		reach = max(reach, card)
	}
	return reach
}

// poolMax is the pool's admission ceiling (capacity less reserve and owners'
// peak), used to cap R5 raises without letting transient free-memory dips
// make a machine appear permanently too small.
func poolMax(m contract.MachineView, name string, or uint64) uint64 {
	for _, p := range m.Sample.Pools {
		if p.Name == name {
			return p.Ceiling()
		}
	}
	return or
}

// poolReach is the pool's live reach: available memory plus listed attempt
// footprints, less reserve and bounded by the ceiling after the owners' peak.
func poolReach(m contract.MachineView, name string, or uint64) uint64 {
	for _, p := range m.Sample.Pools {
		if p.Name == name {
			reach := p.FreeBytes
			for _, a := range m.Sample.Attempts {
				reach += a.Footprint[name]
			}
			return min(reach-min(reach, p.ReserveBytes), p.Ceiling())
		}
	}
	return or
}
