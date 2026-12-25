// Package learn folds attempts and builds into one estimate per (work,
// variant, machine) the planner prices routes with (design-proposal.md,
// "Never stuck: one estimate, one objective", and memory v2's R5 and R6).
//
// Build is pure: a learned State and observations in, an Estimator out. No benchmark, probe or
// forecast feeds it (MY-49). Only job or machine causes and completed
// background builds teach it. Planned and cancelled ends teach nothing.
package learn

import (
	"cmp"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
)

// horizon is memory v2's window of 20 clean runs (the window's maximum
// covers the next run 95% of the time). Every other term decays over the
// same horizon, so one number says how far back the estimate looks: each
// newer observation of a key weighs the older ones by 1 - 1/horizon.
const horizon = 20

const decay = 1 - 1.0/horizon

// moments is a decayed weighted mean and variance.
type moments struct {
	W  float64 `json:"w"`
	W2 float64 `json:"w2"`
	S1 float64 `json:"s1"`
	S2 float64 `json:"s2"`
}

func (m *moments) add(x float64) {
	m.addWeighted(x, 1)
}

func (m *moments) addWeighted(x, weight float64) {
	m.W = m.W*decay + weight
	m.W2 = m.W2*decay*decay + weight*weight
	m.S1 = m.S1*decay + weight*x
	m.S2 = m.S2*decay + weight*x*x
}

func (m *moments) known() bool { return m != nil && m.W > 0 }

func (m *moments) mean() float64 { return m.S1 / m.W }

// samples is the effective sample count, w^2 / sum of squared weights.
func (m *moments) samples() float64 { return m.W * m.W / m.W2 }

// spread includes the uncertainty of the mean itself (mean/sqrt(n)), so a
// single sample's spread is the sample, as the design asks.
func (m *moments) spread() float64 {
	return m.spreadFor(m.samples())
}

func (m *moments) spreadFor(samples float64) float64 {
	mean := m.mean()
	return math.Sqrt(max(0, m.S2/m.W-mean*mean) + mean*mean/samples)
}

// route is everything learned for one work and variant in one scope: one
// job on one machine (a job's own attempts outrank its kind's), one
// machine, or one platform (the variant's OS, arch and backend plus the
// machine's memory layout).
type route struct {
	Comparisons []comparison `json:"comparisons,omitempty"`
	Device      *deviceRuns  `json:"device,omitempty"`
	Run         moments      `json:"run"`
	Cores       moments      `json:"cores"`
	Save        moments      `json:"save"`
	OK          float64      `json:"ok"`   // decayed accepted ends
	Ends        float64      `json:"ends"` // decayed attributed ends
	Setup       setupTimes   `json:"setup,omitempty"`
	Prepared    setupTimes   `json:"prepared,omitempty"`
	Retained    setupTimes   `json:"retained,omitempty"`
}

// Keep timing and validity together. A replacement proof starts a fresh
// sample for that card set. Older folded records have no Run yet.
type comparison struct {
	contract.Comparison
	Run    moments    `json:"run,omitzero"`
	Device deviceRuns `json:"device,omitzero"`
}

// Keep two decayed summaries per exact work/machine route. A short
// overlap contributes proportionally less evidence of contention.
type deviceRuns struct {
	Fingerprint  string
	Solo, Shared moments
}

func (d *deviceRuns) observe(o *contract.Observation) {
	if o.DeviceOverlap == nil || o.Run <= 0 || *o.DeviceOverlap < 0 || *o.DeviceOverlap > o.Run {
		return
	}
	if d.Fingerprint != o.Fingerprint {
		*d = deviceRuns{Fingerprint: o.Fingerprint}
	}
	if *o.DeviceOverlap == 0 {
		d.Solo.add(o.Run.Seconds())
	} else {
		d.Shared.addWeighted(o.Run.Seconds(), float64(*o.DeviceOverlap)/float64(o.Run))
	}
}

// The Linux CUDA probe includes the physical UUID between model and
// driver. Keep the full fingerprint for hardware invalidation, but compare
// models and drivers when deciding whether one host's cards are alike.
func deviceClass(d contract.Device) string {
	if d.Platform == "cuda" {
		model, rest, ok := strings.Cut(d.Fingerprint, " GPU-")
		if _, driver, found := strings.Cut(rest, " driver "); ok && found && model != "" && driver != "" {
			return model + " driver " + driver
		}
	}
	return d.Fingerprint
}

// Host-level summaries cannot distinguish contention from different cards.
func comparableCards(devices []contract.Device, platform string) bool {
	var first *contract.Device
	for i := range devices {
		d := &devices[i]
		if d.Platform != platform {
			continue
		}
		if first == nil {
			first = d
		} else if d.Fingerprint == "" || deviceClass(*first) != deviceClass(*d) || first.MemoryBytes != d.MemoryBytes || first.Unified != d.Unified {
			return false
		}
	}
	return true
}

func (d *deviceRuns) timing(fingerprint string) contract.DeviceTiming {
	if d == nil || d.Fingerprint != fingerprint || !d.Solo.known() || !d.Shared.known() {
		return contract.DeviceTiming{}
	}
	solo, shared := d.Solo.mean(), d.Shared.mean()
	// Equal tiny weights have the same effective count as full runs.
	// Limit confidence to the accumulated equivalent fully shared runs.
	spread := d.Shared.spreadFor(min(d.Shared.samples(), d.Shared.W))
	if shared-solo <= d.Solo.spread()+spread {
		return contract.DeviceTiming{}
	}
	return contract.DeviceTiming{Solo: secs(solo), Shared: secs(shared), SoloSpread: secs(d.Solo.spread()), SharedSpread: secs(spread)}
}

// window is memory v2's per-pool expected peak state for one work on one
// platform family.
type window struct {
	Peaks  []uint64 `json:"peaks,omitempty"`  // last horizon clean accepted peaks, oldest first
	Raised uint64   `json:"raised,omitempty"` // R5: 2 x max(peak, E) after a stop over E or a kernel kill
	From   uint64   `json:"from,omitempty"`   // max(peak, E) that the raise doubled
	Runs   uint64   `json:"runs,omitempty"`   // of a kind: jobs that ended well, over all pools (runsOf)
	Since  uint64   `json:"since,omitempty"`  // of a kind: that count when it was raised
}

// runsOf names the count of a kind's jobs that ended well which speaks for a
// variant: one for every way it runs as written, and each rebuilt form's own,
// since another maker's card says nothing about what a form needs.
func runsOf(variant string) string {
	if contract.WrittenKey(variant) {
		return ""
	}
	return variant
}

// kindNeeds is the most a kind of work has needed lately. A stop for memory
// shows only that one of the kind needs more, so what it adds halves with
// each job of the kind that has ended well since (runsOf).
func (w *window) kindNeeds(runs uint64) uint64 {
	return max(w.e(), w.Raised>>min(runs-min(runs, w.Since), 63))
}

func (w *window) e() uint64 {
	var e uint64
	for _, p := range w.Peaks {
		e = max(e, p)
	}
	return e
}

func (w *window) addPeak(bytes uint64) {
	w.Peaks = append(w.Peaks, bytes)
	if len(w.Peaks) > horizon {
		w.Peaks = w.Peaks[1:]
	}
}

type ratio struct {
	Bytes float64 `json:"bytes"`
	Secs  float64 `json:"secs"`
}

// PoolPeaks is the largest clean accepted peak of one work, per pool.
type PoolPeaks struct {
	RAM  uint64 `json:"ram,omitempty"`
	Card uint64 `json:"card,omitempty"`
}

// State is everything the queue learns from attempts and builds. Folding an
// observation into it is final: the raw record can then expire (7-day
// record retention) without changing any estimate. Build starts from a
// State and folds the observations still retained after it.
type State struct {
	Builds   map[string]lately              `json:"build_times,omitempty"` // buildKey -> what its last builds took
	Routes   map[string]*route              `json:"routes,omitempty"`
	Windows  map[string]*window             `json:"windows,omitempty"`
	Siblings map[string]*window             `json:"siblings,omitempty"` // work|family|pool -> clean peaks across siblings of same command + env
	Kinds    map[string]*window             `json:"kinds,omitempty"`    // program|family|pool -> clean peaks across a kind of work
	Firsts   map[string][]uint64            `json:"firsts,omitempty"`   // family|pool -> each work's first clean peak (R6 step 5)
	Seen     map[string]bool                `json:"seen,omitempty"`     // works already in Firsts
	Rate     map[string]*ratio              `json:"rate,omitempty"`     // machine -> staging bytes over setup seconds
	Staged   map[contract.WorkKey]*moments  `json:"staged,omitempty"`
	Sizes    map[string]uint64              `json:"sizes,omitempty"`    // input nobody gave a size -> the bytes it came to
	Forms    map[string]contract.FormResult `json:"forms,omitempty"`    // formKey -> the newest verdict
	NoGuest  map[string]string              `json:"no_guest,omitempty"` // guestKey -> why a guest couldn't run it
	Sharing  map[string]contract.Sharing    `json:"sharing,omitempty"`  // GPU platform -> device faults alone and shared
	// Readers outside the estimator: the portability report's clean peaks
	// and each machine's interruption count (host faults and planned ends).
	CleanPeaks    map[contract.WorkKey]PoolPeaks `json:"clean_peaks,omitempty"`
	Interruptions map[string]int                 `json:"interruptions,omitempty"`
	Folded        int64                          `json:"folded"` // observations folded so far
}

func (s *State) init() {
	if s.Routes == nil {
		s.Routes = map[string]*route{}
	}
	if s.Windows == nil {
		s.Windows = map[string]*window{}
	}
	if s.Siblings == nil {
		s.Siblings = map[string]*window{}
	}
	if s.Kinds == nil {
		s.Kinds = map[string]*window{}
	}
	if s.Firsts == nil {
		s.Firsts = map[string][]uint64{}
	}
	if s.Seen == nil {
		s.Seen = map[string]bool{}
	}
	if s.Rate == nil {
		s.Rate = map[string]*ratio{}
	}
	if s.Staged == nil {
		s.Staged = map[contract.WorkKey]*moments{}
	}
	if s.Builds == nil {
		s.Builds = map[string]lately{}
	}
	if s.Sizes == nil {
		s.Sizes = map[string]uint64{}
	}
	if s.NoGuest == nil {
		s.NoGuest = map[string]string{}
	}
	if s.Forms == nil {
		s.Forms = map[string]contract.FormResult{}
	}
	if s.CleanPeaks == nil {
		s.CleanPeaks = map[contract.WorkKey]PoolPeaks{}
	}
	if s.Interruptions == nil {
		s.Interruptions = map[string]int{}
	}
}

// Clone is a deep copy; a nil State clones to an empty one.
func (s *State) Clone() *State {
	out := &State{}
	if s != nil {
		out.Folded = s.Folded
		out.Builds = maps.Clone(s.Builds) // add never changes one in place
		out.Sharing = maps.Clone(s.Sharing)
		out.Routes = make(map[string]*route, len(s.Routes))
		for k, r := range s.Routes {
			c := *r
			c.Comparisons = slices.Clone(r.Comparisons)
			c.Setup = maps.Clone(r.Setup)
			c.Prepared = maps.Clone(r.Prepared)
			c.Retained = maps.Clone(r.Retained)
			if r.Device != nil {
				device := *r.Device
				c.Device = &device
			}
			out.Routes[k] = &c
		}
		cloneWindows := func(in map[string]*window) map[string]*window {
			o := make(map[string]*window, len(in))
			for k, w := range in {
				c := *w
				c.Peaks = slices.Clone(w.Peaks)
				o[k] = &c
			}
			return o
		}
		out.Windows, out.Siblings, out.Kinds = cloneWindows(s.Windows), cloneWindows(s.Siblings), cloneWindows(s.Kinds)
		out.Firsts = make(map[string][]uint64, len(s.Firsts))
		for k, f := range s.Firsts {
			out.Firsts[k] = slices.Clone(f)
		}
		out.Seen = maps.Clone(s.Seen)
		out.Rate = make(map[string]*ratio, len(s.Rate))
		for k, r := range s.Rate {
			r := *r
			out.Rate[k] = &r
		}
		out.Staged = make(map[contract.WorkKey]*moments, len(s.Staged))
		for k, m := range s.Staged {
			m := *m
			out.Staged[k] = &m
		}
		out.Sizes = maps.Clone(s.Sizes)
		out.Forms = maps.Clone(s.Forms)
		out.NoGuest = maps.Clone(s.NoGuest)
		out.CleanPeaks = maps.Clone(s.CleanPeaks)
		out.Interruptions = maps.Clone(s.Interruptions)
	}
	out.init()
	return out
}

// Fold adds observations to the state in time order (equal timestamps keep
// commit order). A job's own routes only price that job's next attempt, so
// they are dropped once live reports the job is gone or finished.
func (s *State) Fold(obs []contract.Observation, live func(job string) bool) {
	s.init()
	sorted := make([]*contract.Observation, len(obs))
	for i := range obs {
		sorted[i] = &obs[i]
	}
	slices.SortStableFunc(sorted, func(a, b *contract.Observation) int { return a.At.Compare(b.At) })
	for _, o := range sorted {
		s.fold(o)
		s.Folded++
		if o.Form == nil && (o.Outcome == contract.OutcomeHostFault || o.Outcome == contract.OutcomePlanned) {
			s.Interruptions[o.Machine]++
		}
		if o.Outcome == contract.OutcomeAccepted && o.Work != "" {
			p := s.CleanPeaks[o.Work]
			if pk := o.Peaks["ram"]; pk.Clean {
				p.RAM = max(p.RAM, pk.Bytes)
			}
			if pk := o.Peaks["card"]; pk.Clean {
				p.Card = max(p.Card, pk.Bytes)
			}
			if p != (PoolPeaks{}) {
				s.CleanPeaks[o.Work] = p
			}
		}
	}
	if live == nil {
		return
	}
	for k := range s.Routes {
		if job, scoped := jobOf(k); scoped && !live(job) {
			delete(s.Routes, k)
		}
	}
}

// Build folds the observations retained after prior into an Estimator.
// Observations dated after now are not facts yet and are left out. prior
// is never modified.
func Build(prior *State, obs []contract.Observation, now time.Time) contract.Estimator {
	e := &estimator{State: prior.Clone()}
	sorted := make([]*contract.Observation, 0, len(obs))
	for i := range obs {
		if !obs[i].At.After(now) {
			sorted = append(sorted, &obs[i])
		}
	}
	slices.SortStableFunc(sorted, func(a, b *contract.Observation) int {
		return a.At.Compare(b.At) // equal timestamps keep commit order
	})
	for _, o := range sorted {
		e.fold(o)
	}
	usual := map[string]lately{}
	e.elsewhere = map[string]map[string]lately{}
	for _, k := range slices.Sorted(maps.Keys(e.Builds)) {
		if parts := strings.Split(k, "\x00"); len(parts) == 3 {
			here := buildKey(parts[0], parts[1], "")
			usual[here] = append(usual[here], e.Builds[k]...)
			if e.elsewhere[parts[2]] == nil {
				e.elsewhere[parts[2]] = map[string]lately{}
			}
			e.elsewhere[parts[2]][parts[0]] = append(e.elsewhere[parts[2]][parts[0]], e.Builds[k]...)
		}
	}
	e.usual = make(map[string]build, len(usual))
	for here, all := range usual {
		e.usual[here] = build{all.middle(), len(all)}
	}
	return e
}

type estimator struct {
	*State
	usual     map[string]build             // machine and fingerprint -> the middle of all its builds
	elsewhere map[string]map[string]lately // recipe -> machine -> its builds there
}

// build is how many seconds a build takes, going by that many of them.
type build struct {
	seconds float64
	of      int
}

// lately is how many seconds the last horizon builds took, oldest first. Their
// middle stands for all: a few on a slow network don't move it.
type lately []float64

func (l lately) add(seconds float64) lately {
	return append(slices.Clone(l[max(0, len(l)-horizon+1):]), seconds)
}

func (l lately) middle() float64 { return slices.Sorted(slices.Values(l))[(len(l)-1)/2] }

// buildTime prices building r on m: what it took there, what it takes other
// machines, or what m's builds usually take.
func (e *estimator) buildTime(m *contract.MachineView, r *contract.EnvironmentRecipe) (seconds float64, ok bool) {
	took := e.Builds[buildKey(m.ID, m.Inventory.Fingerprint, r.Key)]
	if len(took) == 0 {
		for machine, there := range e.elsewhere[r.Key] {
			if machine != m.ID { // not what it took before its fingerprint changed
				took = append(took, there...)
			}
		}
	}
	if len(took) == 0 {
		usual := e.usual[buildKey(m.ID, m.Inventory.Fingerprint, "")]
		return usual.seconds, usual.of > 0
	}
	return took.middle(), true
}

// setupSure is how long building what v's launch lacks on m takes, going by
// more than one build there: by itself, one may have been an odd one.
func (e *estimator) setupSure(ephemeral bool, v contract.Variant, m contract.MachineView) time.Duration {
	total := 0.0
	for _, r := range v.LaunchBuilds(ephemeral, &m) {
		took := e.usual[buildKey(m.ID, m.Inventory.Fingerprint, "")]
		if own := e.Builds[buildKey(m.ID, m.Inventory.Fingerprint, r.Key)]; len(own) > 0 {
			took = build{own.middle(), len(own)}
		}
		if took.of < 2 {
			return 0
		}
		total += took.seconds
	}
	return secs(total)
}

func (s *State) built(o *contract.Observation, recipe string, took time.Duration) {
	k := buildKey(o.Machine, o.Fingerprint, recipe)
	s.Builds[k] = s.Builds[k].add(took.Seconds())
}

func (s *State) route(k string) *route {
	r := s.Routes[k]
	if r == nil {
		r = &route{}
		s.Routes[k] = r
	}
	return r
}

// Machine routes key setup by fingerprint, platform routes by machine.
type setupTimes map[string]moments

func (r *route) setupTimes(prepared, retained bool) setupTimes {
	if r == nil {
		return nil
	}
	if retained {
		return r.Retained
	}
	if prepared {
		return r.Prepared
	}
	return r.Setup
}

func (times *setupTimes) add(key string, d time.Duration) {
	if *times == nil {
		*times = setupTimes{}
	}
	m := (*times)[key]
	m.add(d.Seconds())
	(*times)[key] = m
}

const jobScope = "\x00j:"

func jobKey(job, variant, machine string) string {
	return job + "\x00" + variant + jobScope + machine
}

// jobOf reports the job of a job-scoped route key.
func jobOf(k string) (string, bool) {
	if !strings.Contains(k, jobScope) {
		return "", false
	}
	job, _, _ := strings.Cut(k, "\x00")
	return job, true
}

func machineKey(w contract.WorkKey, variant, machine string) string {
	return string(w) + "\x00" + variant + "\x00m:" + machine
}

func buildKey(machine, fingerprint, recipe string) string {
	return machine + "\x00" + fingerprint + "\x00" + recipe
}

func platformKey(w contract.WorkKey, variant, layout string) string {
	return string(w) + "\x00" + variant + "\x00p:" + layout
}

// formKey names one form of one kind of work, whose identity includes its
// project. Every machine of the variant's kind shares the verdict, and each
// version of the translation has its own.
func formKey(w contract.WorkKey, variant, from, version string) string {
	return string(w) + "\x00" + variant + "\x00" + from + "\x00" + version
}

func family(variant, layout string) string { return variant + "/" + layout }

// A mismatch stays closed even if an overlapping attempt succeeds.
// A change during a run displaces a pass, including after rollback.
// Put new proofs last so an unpinned shard trial can find its latest key.
func (r *route) comparison(o *contract.Observation) *comparison {
	c := o.Comparison
	next := comparison{Comparison: c}
	for i := len(r.Comparisons) - 1; i >= 0; i-- {
		old := &r.Comparisons[i]
		if !slices.Equal(old.Devices, c.Devices) {
			continue
		}
		if c.Failed != nil {
			next = *old // keep the actual verdict and timing
		} else if old.Fingerprint == c.Fingerprint && !old.Invalidated {
			if !old.Matched || c.Matched && !c.Invalidated {
				return old
			}
		}
		r.Comparisons = slices.Delete(r.Comparisons, i, i+1)
		break
	}
	if c.Failed != nil {
		// A concurrent trial may have finished since submission. Only
		// the revision actually used can recover this failed command.
		next.Failed = c.Failed
	} else {
		next.Trial, next.Timing = o.Job, nil
	}
	r.Comparisons = append(r.Comparisons, next)
	return &r.Comparisons[len(r.Comparisons)-1]
}

func (s *State) fold(o *contract.Observation) {
	if f := o.Form; f != nil {
		key := formKey(f.Program, o.Variant, f.From, f.Version)
		s.Forms[key] = s.Forms[key].Then(*f, o.At)
	}
	if o.NoGuest != "" {
		s.NoGuest[guestKey(o.Program, o.Guest)] = o.NoGuest
	}
	if o.BuildRecipe != "" {
		s.built(o, o.BuildRecipe, o.Setup)
		return
	}
	if o.Outcome != contract.OutcomeAccepted && o.Outcome != contract.OutcomeJobFault && o.Outcome != contract.OutcomeHostFault {
		s.foldStopped(o)
		return // a requested end says nothing about time or success
	}
	s.foldSharing(o)
	layout := o.Platform.MemoryLayout
	exact, plat := s.route(machineKey(o.Work, o.Variant, o.Machine)), s.route(platformKey(o.Work, o.Variant, layout))
	accepted := o.Outcome == contract.OutcomeAccepted
	// A matching output still counts as a success when the implementation
	// changed, but its elapsed time cannot price either implementation.
	timed := accepted && !o.Comparison.Invalidated
	if o.Comparison.Fingerprint != "" || o.Comparison.Failed != nil {
		proof := exact.comparison(o)
		if proof.Matched && timed && o.Run > 0 {
			proof.Run.add(o.Run.Seconds())
			proof.Device.observe(o)
		}
	} else if accepted && o.DeviceOverlap != nil {
		if exact.Device == nil {
			exact.Device = &deviceRuns{}
		}
		exact.Device.observe(o)
	}
	scopes := []*route{exact, plat}
	if o.Job != "" {
		scopes = append(scopes, s.route(jobKey(o.Job, o.Variant, o.Machine)))
	}
	for _, r := range scopes {
		r.OK, r.Ends = r.OK*decay, r.Ends*decay+1
		if accepted {
			r.OK++
			if o.CPUCores > 0 {
				r.Cores.add(o.CPUCores)
			}
		}
		if timed {
			r.Run.add(o.Run.Seconds())
		}
		if o.SaveSeconds > 0 {
			r.Save.add(o.SaveSeconds)
		}
	}
	// Attaching a prepared environment and starting sidecars still cost time.
	// Keep those samples separate from launches that had to build or qualify.
	if launch := o.Setup - o.Staging; o.Built != "" && launch > 0 && o.Outcome != contract.OutcomeHostFault {
		s.built(o, o.Built, launch)
	}
	if o.Fetched != "" {
		s.Sizes[o.Fetched] = o.FetchedBytes
	}
	if launch := o.Setup - o.Staging; timed && launch > 0 {
		if o.ReadyEnvironment {
			exact.Retained.add(o.Fingerprint, launch)
			plat.Retained.add(o.Machine, launch)
		} else if o.Prepared {
			exact.Prepared.add(o.Fingerprint, launch)
			plat.Prepared.add(o.Machine, launch)
		} else {
			exact.Setup.add(o.Fingerprint, launch)
			plat.Setup.add(o.Machine, launch)
		}
	}
	if o.StagedBytes > 0 && o.Staging > 0 {
		r := s.Rate[o.Machine]
		if r == nil {
			r = &ratio{}
			s.Rate[o.Machine] = r
		}
		r.Bytes, r.Secs = r.Bytes*decay+float64(o.StagedBytes), r.Secs*decay+o.Staging.Seconds()
	}
	st := s.Staged[o.Work]
	if st == nil {
		st = &moments{}
		s.Staged[o.Work] = st
	}
	st.add(float64(o.StagedBytes))
	if o.MemoryWork == "" {
		return // the execution recipe was not recorded and cannot be recovered
	}
	fam := family(o.Variant, layout)
	var kind *window
	if o.Program != "" {
		if kind = windowOf(s.Kinds, o.Program, runsOf(o.Variant), ""); accepted {
			kind.Runs++
		}
	}
	for pool, pk := range o.Peaks {
		short := !accepted && (pk.Killed || o.Outcome == contract.OutcomeJobFault && pk.OverE) // it was stopped for wanting more
		if pk.Killed && o.Outcome == contract.OutcomeHostFault && pk.Expected > 0 && pk.Bytes <= pk.Expected {
			short = false // it kept to its size, and the machine ran out all the same
		}
		past, raised := pk.Outgrew(), contract.AddBytes(max(pk.Bytes, pk.Expected), max(pk.Bytes, pk.Expected))
		if kind != nil {
			w := windowOf(s.Kinds, o.Program, fam, pool)
			if accepted && pk.Clean {
				w.addPeak(pk.Bytes)
				if pk.Bytes >= w.From {
					w.Raised, w.From = 0, 0
				}
			} else if short && raised > w.kindNeeds(kind.Runs) {
				w.From, w.Raised, w.Since = past, raised, kind.Runs
			}
		}
		w := windowOf(s.Windows, o.MemoryWork, fam, pool)
		switch {
		case accepted && pk.Clean:
			w.addPeak(pk.Bytes)
			w.Raised, w.From = 0, 0
			if o.Work != "" {
				windowOf(s.Siblings, o.Work, fam, pool).addPeak(pk.Bytes)
			}
			fk := string(cmp.Or(o.Work, o.MemoryWork)) + "\x00" + fam + "\x00" + pool
			if !s.Seen[fk] {
				s.Seen[fk] = true
				s.Firsts[fam+"\x00"+pool] = append(s.Firsts[fam+"\x00"+pool], pk.Bytes)
			}
		case short:
			if pk.Expected == 0 { // historical observations did not carry the grant
				past = max(past, w.current())
				raised = contract.AddBytes(past, past)
			}
			w.From, w.Raised = past, raised
		}
	}
}

// foldSharing counts device faults alone and beside another process. How a
// command itself ended says nothing about the card.
func (s *State) foldSharing(o *contract.Observation) {
	parts := strings.Split(o.Variant, "/")
	if o.DeviceOverlap == nil || o.Run <= 0 || o.Outcome == contract.OutcomeJobFault || len(parts) < 3 || parts[2] == "cpu" {
		return
	}
	if s.Sharing == nil {
		s.Sharing = map[string]contract.Sharing{}
	}
	c, fault := s.Sharing[parts[2]], 0.0
	if o.Outcome == contract.OutcomeHostFault {
		fault = 1
	}
	if *o.DeviceOverlap > 0 {
		c.Shared, c.SharedFaults = c.Shared+1, c.SharedFaults+fault
	} else {
		c.Alone, c.AloneFaults = c.Alone+1, c.AloneFaults+fault
	}
	s.Sharing[parts[2]] = c
}

// foldStopped learns memory from a run that was asked to end. It might
// still have grown, so its peak counts only when it passed the job's charge.
// This holds for a model engine too: one released before it did much work
// can peak far below what the next one will need.
func (s *State) foldStopped(o *contract.Observation) {
	if !o.Stopped || o.MemoryWork == "" {
		return
	}
	fam := family(o.Variant, o.Platform.MemoryLayout)
	for pool, pk := range o.Peaks {
		if !pk.Clean || pk.Expected == 0 || pk.Bytes <= pk.Expected {
			continue
		}
		w := windowOf(s.Windows, o.MemoryWork, fam, pool)
		if pk.Bytes > w.Raised {
			w.addPeak(pk.Bytes)
			w.Raised, w.From = 0, 0
		}
	}
}

func windowKey(work contract.WorkKey, fam, pool string) string {
	return string(work) + "\x00" + fam + "\x00" + pool
}

// lookup finds a window without building its key: every estimate asks for several.
func lookup(windows map[string]*window, work contract.WorkKey, fam, pool string) *window {
	var room [256]byte
	k := append(append(append(append(append(room[:0], work...), 0), fam...), 0), pool...)
	return windows[string(k)]
}

func windowOf(windows map[string]*window, work contract.WorkKey, fam, pool string) *window {
	k := windowKey(work, fam, pool)
	if windows[k] == nil {
		windows[k] = &window{}
	}
	return windows[k]
}

// current is the E a stop is measured against: the raise while it stands,
// else the window's maximum.
func (w *window) current() uint64 {
	if w.Raised > 0 {
		return w.Raised
	}
	return w.e()
}

// Met reports whether anything was learned of this job itself in form v.
func (e *estimator) Met(input contract.EstimateInput, v contract.Variant, m contract.MachineView) bool {
	kind := m.Inventory.KindFor(v.Target)
	vk := contract.VariantKeyOn(v, kind)
	if e.Routes[jobKey(input.Job, vk, m.ID)] != nil || e.Routes[platformKey(input.Work, vk, kind.MemoryLayout)] != nil {
		return true
	}
	fam := family(vk, kind.MemoryLayout)
	for _, pool := range []string{"ram", "card"} {
		if lookup(e.Windows, input.MemoryWork, fam, pool) != nil || lookup(e.Siblings, input.Work, fam, pool) != nil {
			return true
		}
	}
	return false
}

// Refused answers for one form of one kind of work under one translation.
func (e *estimator) Refused(r contract.RebuiltBy) string {
	return e.Forms[formKey(r.Program, r.Form, "", r.Version)].Refused
}

// Unsuited answers for a program, whose code is part of what it is known by.
func (e *estimator) Unsuited(program contract.WorkKey) string {
	return e.NoGuest[guestKey(program, contract.GuestVersion)]
}

func guestKey(program contract.WorkKey, version int) string {
	return string(program) + "\x00" + strconv.Itoa(version)
}

// Estimate answers the one estimate for a route. Each term takes the exact
// machine's evidence when it has any, then the same work and variant on the
// same platform, then the no-history value the design's table gives.
func (e *estimator) Estimate(input contract.EstimateInput, v contract.Variant, m contract.MachineView) contract.Estimate {
	if size, ok := e.unsized(input.Unsized); ok && input.UnsizedDownload {
		input.MissingBytes = contract.AddBytes(input.MissingBytes, size)
		input.UnsizedDownload, input.CompleteSizes = false, true
	}
	job, work, memoryWork := input.Job, input.Work, input.MemoryWork
	kind := m.Inventory.KindFor(v.Target)
	vk := contract.VariantKeyOn(v, kind)
	layout := kind.MemoryLayout
	own, exact, plat := e.Routes[jobKey(job, vk, m.ID)], e.Routes[machineKey(work, vk, m.ID)], e.Routes[platformKey(work, vk, layout)]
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
	if v.Form != nil {
		lane, _ := m.Inventory.Lane(v.Target)
		version := ""
		if v.Form.Kind == contract.FormGPU { // the machine's own translation is what would run
			version = cmp.Or(m.Inventory.FormVersion, anygpu.Version())
		}
		f := e.Forms[formKey(cmp.Or(input.Program, work), vk, lane.From, version)]
		out.FormLeft, out.Refused, out.TryAfter = f.Left(), f.Refused, f.After
	}
	if exact != nil && len(exact.Comparisons) > 0 {
		current := m.Inventory.ComparisonFingerprint(v)
		for _, proof := range exact.Comparisons {
			c := proof.Comparison
			if current != "" && c.Fingerprint == current && !c.Invalidated {
				c.Trial, c.Failed = "", nil
				if proof.Run.known() {
					c.Timing = &contract.RunTiming{Duration: secs(proof.Run.mean()), Spread: secs(proof.Run.spread()), Samples: proof.Run.samples()}
					if len(c.Devices) == 1 && !v.Exclusive {
						c.Timing.DeviceTiming = proof.Device.timing(m.Inventory.Fingerprint)
					}
				}
				out.Comparisons = append(out.Comparisons, c)
			} else if job == "" {
				out.Superseded = append(out.Superseded, c)
			}
		}
	}
	if r := pick(func(r *route) bool { return r.Run.known() }); r != nil {
		out.Duration, out.Spread, out.Samples = secs(r.Run.mean()), secs(r.Run.spread()), r.Run.samples()
	}
	if r := pick(func(r *route) bool { return r.Ends > 0 }); r != nil {
		// One virtual success is the prior: no history is 1, and a route
		// that only failed is costlier but never priced out of reach.
		out.Success = (r.OK + 1) / (r.Ends + 1)
	}
	if r := pick(func(r *route) bool { return r.Cores.known() }); r != nil {
		out.Cores = r.Cores.mean()
	}
	if r := pick(func(r *route) bool { return r.Save.known() }); r != nil {
		out.SaveTime = secs(r.Save.mean())
	}
	if exact != nil && len(exact.Comparisons) == 0 && exact.Device != nil && v.Cards == 1 && !v.Exclusive && comparableCards(m.Inventory.Devices, v.Target.Platform) {
		out.DeviceTiming = exact.Device.timing(m.Inventory.Fingerprint)
	}
	if v.Cards > 0 {
		out.Sharing = e.Sharing[v.Target.Platform]
	}
	out.Setup, out.SetupSure = e.setup(input, v, m, exact, plat), e.setupSure(input.Ephemeral, v, m)
	out.MissingBytes = input.MissingBytes
	if r := e.Rate[m.ID]; r != nil && r.Secs > 0 {
		out.FetchRate = r.Bytes / r.Secs
	}
	fam := family(vk, layout)
	host, device := v.DeclaredMemory(layout)
	out.PeakHost, out.HostSource = e.peak(memoryWork, work, fam, "ram", poolMax(m, "ram", m.Inventory.RAMBytes), poolReach(m, "ram", m.Inventory.RAMBytes), host, true)
	if out.PeakHost < v.MinHostBytes {
		out.PeakHost, out.HostSource = v.MinHostBytes, contract.MemoryMinimum
	}
	out.DeclaredHost = out.HostSource == contract.MemoryDeclared
	if input.Program != "" && len(e.Kinds) > 0 {
		var ended uint64
		if kind := lookup(e.Kinds, input.Program, "", ""); kind != nil {
			out.KindRuns = kind.Runs
		}
		if kind := lookup(e.Kinds, input.Program, runsOf(vk), ""); kind != nil {
			ended = kind.Runs
		}
		if w := lookup(e.Kinds, input.Program, fam, "ram"); w != nil {
			out.KindHost = w.kindNeeds(ended)
			if w.Raised > 0 {
				out.KindPast = w.From
			}
		}
		if w := lookup(e.Kinds, input.Program, fam, "card"); w != nil {
			out.KindCard = w.kindNeeds(ended)
		}
	}
	if w := lookup(e.Windows, memoryWork, fam, "ram"); w != nil && out.HostSource == contract.MemoryDoubled {
		out.HostPast = w.From
	}
	if v.Cards > 0 && layout != "unified" {
		out.PeakCard, out.CardSource = e.peak(memoryWork, work, fam, "card", deviceReach(m, v), 0, device, false)
		if w := lookup(e.Windows, memoryWork, fam, "card"); w != nil && out.CardSource == contract.MemoryDoubled {
			out.CardPast = w.From
		}
	}
	return out
}

// unsized is what these inputs came to when they were last downloaded.
func (e *estimator) unsized(keys []string) (total uint64, ok bool) {
	for _, key := range keys {
		size, known := e.Sizes[key]
		if !known {
			return 0, false
		}
		total = contract.AddBytes(total, size)
	}
	return total, len(keys) > 0
}

func secs(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// Price missing inputs at the machine's measured staging rate. Fall back
// to the work's usual staging volume for unknown manifests. An unprepared
// route costs its measured setup on this machine since its fingerprint, else
// what its missing environments take to build, else its mean on the other
// machines of the platform, else it is unknown.
// A fingerprint change resets the machine's own term: its evidence is keyed
// by fingerprint and never returns through the platform.
func (e *estimator) setup(input contract.EstimateInput, v contract.Variant, m contract.MachineView, exact, plat *route) time.Duration {
	var staging time.Duration
	bytes := float64(input.MissingBytes)
	if !input.CompleteSizes {
		st := e.Staged[input.Work]
		// A warm run or one whose entire measured volume is already
		// cached cannot price a new, unsized cache miss.
		if input.UnsizedDownload && (!st.known() || st.mean() <= float64(input.CachedBytes)) {
			return contract.Unknown
		}
		if st.known() {
			bytes = max(bytes, st.mean()-float64(input.CachedBytes))
		}
	}
	r := e.Rate[m.ID]
	if (input.MissingBytes > 0 || input.UnsizedDownload) && (r == nil || r.Bytes <= 0 || r.Secs <= 0) {
		return contract.Unknown
	}
	if bytes > 0 && r != nil && r.Bytes > 0 {
		staging = secs(bytes / (r.Bytes / r.Secs))
		if staging < 0 {
			return contract.Unknown
		}
	}
	// A prewarm can serve many commands. Price each missing recipe once
	// on this worker, then price the launch as it will be after publication.
	if v.HasEnvironment() {
		m.Ready = slices.Clip(m.Ready)
		for {
			r := v.MissingBeforeGrant(input.Ephemeral, &m, m.Ready)
			if r == nil || !v.ReusesRecipe(r, input.Ephemeral, &m) {
				break
			}
			took, ok := e.buildTime(&m, r)
			if !ok {
				return contract.Unknown
			}
			d := secs(took)
			if d < 0 || d >= contract.Unknown-staging {
				return contract.Unknown
			}
			staging += d
			m.Ready = append(m.Ready, r.Key)
		}
	}
	prepared := v.Prepared(input.Ephemeral, &m)
	// Old prepared observations can include attempt-private builds when a
	// different job had this lock cached. Their run times remain usable.
	retained := prepared && v.HasEnvironment()
	addLaunch := func(seconds float64) time.Duration {
		d := secs(seconds)
		if d < 0 || d >= contract.Unknown-staging {
			return contract.Unknown
		}
		return staging + d
	}
	builds := v.LaunchBuilds(input.Ephemeral, &m)
	if len(builds) == 1 && v.Extension == "" {
		if took := e.Builds[buildKey(m.ID, m.Inventory.Fingerprint, builds[0].Key)]; len(took) > 0 {
			return addLaunch(took.middle())
		}
	}
	if s := exact.setupTimes(prepared, retained)[m.Inventory.Fingerprint]; s.known() {
		return addLaunch(s.mean())
	}
	if len(builds) > 0 && v.Extension == "" {
		total, known := 0.0, true
		for _, r := range builds {
			took, ok := e.buildTime(&m, r)
			total, known = total+took, known && ok
		}
		if known {
			return addLaunch(total)
		}
	}
	var w, s1 float64
	times := plat.setupTimes(prepared, retained)
	for _, machine := range slices.Sorted(maps.Keys(times)) { // sorted: float sums stay deterministic
		if s := times[machine]; machine != m.ID {
			w, s1 = w+s.W, s1+s.S1
		}
	}
	if w > 0 {
		return addLaunch(s1 / w)
	}
	if prepared {
		return staging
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
//  6. cold unknown live reach (capacity: live RAM reach, or zero until the
//     planner sizes the selected discrete card from its own readings).
func (e *estimator) peak(memoryWork, work contract.WorkKey, fam, pool string, maxCap, reach, typed uint64, useMedian bool) (uint64, contract.MemorySource) {
	if w := e.Windows[windowKey(memoryWork, fam, pool)]; w != nil {
		if w.Raised > 0 {
			if capped := min(w.Raised, maxCap); capped > w.From {
				return capped, contract.MemoryDoubled
			}
			return w.Raised, contract.MemoryDoubled
		}
		if len(w.Peaks) > 0 {
			return w.e(), contract.MemoryLearned
		}
	}
	if work != "" {
		if sw := e.Siblings[windowKey(work, fam, pool)]; sw != nil && len(sw.Peaks) > 0 {
			return sw.e(), contract.MemorySibling
		}
	}
	if typed > 0 {
		return typed, contract.MemoryDeclared
	}
	if useMedian {
		if f := e.Firsts[fam+"\x00"+pool]; len(f) > 0 {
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

// deviceReach caps a failed estimate at the largest balanced footprint the
// variant could get on this machine, even if its previous run used one card.
func deviceReach(m contract.MachineView, v contract.Variant) uint64 {
	lane, _ := m.Inventory.Lane(v.Target)
	var capacities []uint64
	for _, d := range m.Inventory.Devices {
		if lane.DeviceFor(v, d, "") && !d.Unified {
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
			return p.Reach(m.Sample.Attempts)
		}
	}
	return or
}
