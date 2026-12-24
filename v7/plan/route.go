package plan

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// route is one way a job can run: one variant on one machine.
type route struct {
	peers         int // predicted co-runners for a measured single-device route
	residentBlock bool
	failedSets    map[string]bool // exact collective checks at the selected width
	verifiedSets  [][]string      // only these sets may start a verified multi-card job

	writes         diskDemand
	j              *job
	m              *machine
	vi             int
	v              *contract.Variant
	est            contract.Estimate
	host           int64           // E on RAM
	guestRAM       string          // an additional limit inside the same physical RAM
	card           int64           // minimum free bytes per discrete card
	grant          *contract.Start // delivery preserves the chosen devices and charges
	width          int             // number of devices selected on this host
	cores          float64
	jobSlot        bool
	scratch        int64
	diskBlocked    bool
	staticShortage bool
	wholeDev       bool
	wholeHost      bool
	cands          []*device // cards it may use, in ID order
	ruled          string    // the machine can never run this variant: why
	block          *contract.Reason
	devices        []string // its cards now, or at its earliest start
	fits           bool
	fence          *fence // a higher-ranked head's fence refuses it
	start          time.Time
	known          bool // start is known
	prepare        bool
	missing        *contract.EnvironmentRecipe // shared GPU recipe to build before a grant
	backfill       bool                        // admitted as movable backfill behind a fence
}

func (r *route) open() bool      { return r.ruled == "" && r.block == nil }
func (r *route) startable() bool { return r.open() && r.fits && r.fence == nil && r.missing == nil }
func (r *route) matched() bool   { return r.est.Comparisons.For(r.devices).Matched }

func (r *route) cardPeak(pl *pool) int64 {
	if r.est.CardSource == contract.MemoryCapacity && pl != nil {
		return max(r.card, pl.reach, 1) // a full card supplies no cold estimate
	}
	return r.card
}

func (r *route) cardNeed(d *device) int64 {
	if r.wholeDev {
		return d.ceil
	}
	return r.cardPeak(d.pool)
}

// need is the room the route reserves: E on RAM and on each discrete card.
func (r *route) need(cards []string) map[string]int64 {
	n := map[string]int64{}
	r.charge(n, cards)
	return n
}

func (r *route) charge(n map[string]int64, cards []string) {
	if r.grant != nil {
		for name, bytes := range r.grant.Expected {
			n[name] = clampBytes(bytes)
		}
		return
	}
	n["ram"] = r.host
	if r.guestRAM != "" {
		n[r.guestRAM] = r.host
	}
	for _, id := range cards {
		for _, d := range r.cands {
			if d.d.ID == id && d.pool != nil {
				n[id] = r.cardNeed(d)
			}
		}
	}
}

// endsBy reports that the route, started at start, ends before until even
// at its duration's upper bound.
func (r *route) endsBy(start, until time.Time) bool {
	end, ok := r.upper(start)
	return ok && !end.After(until)
}

// upper uses an authored wall time and known setup. A resumable job
// may make checkpoint progress beyond its execution window.
func (r *route) upper(start time.Time) (time.Time, bool) {
	if r.est.Setup == contract.Unknown || r.prepare || r.j.v.WallTime <= 0 || r.j.v.Resumable {
		return time.Time{}, false
	}
	return start.Add(r.est.Setup).Add(r.j.v.WallTime), true
}

func wallLimit(j *contract.JobView, e contract.Estimate) time.Duration {
	if j.WallTime == 0 || !j.Resumable {
		return j.WallTime
	}
	save := e.SaveTime
	if save == contract.Unknown {
		save = 0
	}
	if j.WallTime > math.MaxInt64-save {
		return math.MaxInt64
	}
	return j.WallTime + save
}

// expectedRun is a forecast for route cost and fences. A declared wall time
// bounds even a job without a learned duration.
func expectedRun(j *contract.JobView, e contract.Estimate) time.Duration {
	limit := wallLimit(j, e)
	if j.Class == "interactive" || e.Duration == contract.Unknown {
		if limit > 0 {
			return limit
		}
		return contract.Unknown
	}
	if limit > 0 {
		return min(limit, e.Duration)
	}
	return e.Duration
}

func (p *pass) routes(j *job) []*route {
	if j.v.YieldTo != "" {
		j.yield = p.yieldFence(p.jobs[j.v.YieldTo])
		defer func() { j.yield = nil }()
	}
	return p.placementRoutes(j)
}

// Only real placement needs a forecast. Openings and advice ask whether
// a route can start now, including all higher-ranked fences.
func (p *pass) placementRoutes(j *job) []*route {
	out := make([]*route, 0, len(p.machines)*len(j.v.Variants))
	for _, m := range p.machines {
		for vi := range j.v.Variants {
			r := p.routeNow(j, vi, m)
			// A running lease can return capacity. When every account is
			// withheld, even the last running job exiting cannot clear it.
			if r.jobSlot && r.ruled == "" && len(m.v.Sample.DarwinJobsUnavailable) >= m.v.Inventory.DarwinJobSlots &&
				(r.block == nil || r.block.Code == contract.ReasonWaitingForRoom) {
				by := m.v.Sample.DarwinRepair.RetryAt
				if by.IsZero() {
					by = p.now.Add(m.v.Allowance) // await the worker's first repair report
				}
				b := p.reason(contract.ReasonDarwinRepair, m.v.ID, &by, m.v.DarwinCleanupDetail())
				if next := m.v.DarwinCleanupNext(); next != "" {
					b = p.reason(contract.ReasonDarwinJobCleanup, m.v.ID, nil, b.Detail)
					b.Next = next
				}
				r.block = &b
			} else if r.open() && !r.fits {
				p.forecast(r)
			}
			out = append(out, p.startOptions(r)...)
		}
	}
	return out
}

// Swapping a card out of the selected set can leave a pinned job its
// only route. Compare exchanges without enumerating every shard set.
func (p *pass) startOptions(r *route) []*route {
	out := []*route{r}
	pricedBuild := r.j.v.Replica && r.j.v.PlacementCost != nil && r.missing != nil && r.open() && r.fits && r.fence == nil
	if r.width == 0 || !r.startable() && !pricedBuild {
		return out
	}
	consider := func(ids []string) {
		on := *r
		on.devices = ids
		if check := p.checkFences(&on, p.now, nil); check.refused == nil {
			on.backfill = check.backfill
			out = append(out, &on)
		}
	}
	if r.verifiedSets != nil {
		// Disjoint verified groups cannot be reached by swapping one card.
		for set := range r.cardSets(r.m.freeCards(r, nil)) {
			if ids := cardIDs(set); !slices.Equal(ids, r.devices) {
				consider(ids)
			}
		}
		return out
	}
	for _, d := range r.cands {
		if slices.Contains(r.devices, d.d.ID) || !r.m.cardFree(d, r, nil) {
			continue
		}
		for i := range r.devices {
			ids := slices.Clone(r.devices)
			ids[i] = d.d.ID
			slices.Sort(ids)
			if !r.failedSet(ids) {
				consider(ids)
			}
		}
	}
	return out
}

// template is the plan's one answer to what variant vi needs on m and
// whether the job may run there. Callers must not change it. A what-if about
// another machine state, variant or job builds its own with variantNow.
func (p *pass) template(j *job, vi int, m *machine) *route {
	if j.templates == nil {
		j.templates = make([]*route, len(p.machines)*len(j.v.Variants))
	}
	r := &j.templates[m.index*len(j.v.Variants)+vi]
	if *r == nil {
		*r = p.routeTemplate(j, vi, m, &j.v.Variants[vi], p.estimate(j, vi, m))
	}
	return *r
}

func (p *pass) routeNow(j *job, vi int, m *machine) *route {
	return p.fitRoute(p.admit(*p.template(j, vi, m)))
}

// Both minimums constrain the same pool on a unified host, including
// after measured peaks replace the first-run declaration.
func (r *route) minimumRAM() uint64 {
	if r.m.unified && r.v.Cards > 0 && !r.j.v.LegacyPlan {
		return max(r.v.MinHostBytes, r.v.MinDeviceBytes)
	}
	return r.v.MinHostBytes
}

func (r *route) sizeHost() {
	v := r.v
	minimum := r.minimumRAM()
	if minimum > r.est.PeakHost && !r.j.v.LegacyPlan {
		r.est.HostSource = contract.MemoryMinimum
	}
	lane, _ := r.m.v.Inventory.Lane(v.Target)
	r.host = clampBytes(contract.AddBytes(max(minimum, r.est.PeakHost), lane.GuestRAM))
	r.cores = max(r.est.Cores, float64(v.MinCPUCores))
	if r.cores <= 0 {
		r.cores = float64(v.CPUCores)
	}
	r.scratch = clampBytes(r.j.v.DiskDemand(*v, r.m.v, true))
	if r.m.volumes.space != nil {
		r.writes = r.m.volumes.atLeast(setupDemand(r.j.v, *v, r.m.v, nil, 0), r.j.v.DiskRetries[r.m.v.ID].Missing(r.m.v))
		r.scratch = clampBytes(r.writes.state)
	}
	r.wholeHost = v.Exclusive && v.Cards == 0
	r.guestRAM = lane.RAMPool
}

func (p *pass) variantNow(j *job, vi int, m *machine, v *contract.Variant, e contract.Estimate) *route {
	return p.fitRoute(p.admit(*p.routeTemplate(j, vi, m, v, e)))
}

// Keep physical fit available even at a project or group limit. A
// recorded release can give that route a protected opening.
func (p *pass) fitRoute(r *route) *route {
	if !r.open() {
		return r
	}
	if cards, fits := r.m.fit(r, nil); fits {
		r.fits, r.devices, r.start, r.known = true, cards, p.now, true
		r.fence, r.backfill = p.fenceOf(r, nil)
	}
	return r
}

// A failure keeps its route closed until its retry time or new worker
// evidence, not on another report of the same session, software and
// execution environment.
func launchFailure(j *contract.JobView, m *contract.MachineView, v contract.Variant, now time.Time) contract.LaunchFailure {
	key := contract.VariantKeyOn(v, m.Inventory.KindFor(v.Target))
	failures := []contract.LaunchFailure{j.LaunchFailures[m.ID][key]}
	if j.Replica { // an earlier load of the same recipe may have failed here
		failures = append(failures, m.LoadFailures[j.Work][key])
	}
	for _, failure := range failures {
		if failure.Holds(m.Session, m.Version, m.Inventory.Fingerprint, now) {
			return failure
		}
	}
	return contract.LaunchFailure{}
}

// admit applies the checks that change as this pass places work.
func (p *pass) admit(template route) *route {
	r, m := &template, template.m
	if r.ruled == "" && !r.diskPossible() {
		r.ruled, r.staticShortage, r.block, r.missing = "storage reservation too small", true, nil, nil
	}
	retry, refused := r.j.v.DiskRetries[m.v.ID]
	why := ""
	if refused && retry.Waiting(m.v) {
		why = retry.Reason
	}
	why = cmp.Or(r.diskShort(), why)
	refused = why != "" && r.ruled == "" && r.block == nil
	if refused {
		r.missing = nil
	}
	if !r.open() {
		return r
	}
	r.cands = m.uncontestedFirst(r.j, r.cands)
	if refused {
		b := p.reason(contract.ReasonDiskHeadroom, m.v.ID, nil, why)
		b.Clears = "a fresh worker sample shows more disk room"
		b.Next = "wait for the worker to free idle files, or free room on its volume"
		r.block, r.diskBlocked = &b, true
		return r
	}
	if r.j.v.Spare {
		if waiter := p.leaveRoom(r); waiter != "" {
			by := p.soon(m)
			b := p.reason(contract.ReasonWaitingForRoom, m.v.ID, &by, "its room is kept for "+waiter)
			r.block = &b
			return r
		}
	}
	if deficit := r.startDeficit(); deficit != "" {
		r.diskBlocked = deficit == diskDeficit
		by := p.soon(m)
		b := p.reason(contract.ReasonWaitingForRoom, m.v.ID, &by, deficit)
		r.block = &b
	}
	return r
}

// leaveRoom keeps a spare replica from delaying a waiting job. The replica may
// stay for good and nothing says which work ends first, so it must fit beside
// current work and every waiting job that could run here, each on all the cards
// it could use. Then whatever ends, those jobs have the room they would have had
// alone. It names the first job without enough. A job that can't start here until
// a person acts keeps no room.
func (p *pass) leaveRoom(r *route) string {
	m := r.m
	if _, ok := m.fit(r, nil); !ok {
		return ""
	}
	var waiting []*job
	for _, j := range p.order {
		if !j.v.Spare && j.started == nil && !p.jobNeedsPerson(j) {
			waiting = append(waiting, j)
		}
	}
	var spent []placement
	defer func() { p.restore(spent...) }()
	for _, j := range waiting {
		for vi := range j.v.Variants {
			w := p.template(j, vi, m)
			if w.ruled != "" || w.block != nil && needsPerson(*w.block) {
				continue
			}
			cards := slices.DeleteFunc(slices.Clone(w.cands), func(d *device) bool { return d.off != "" })
			if j.v.Variants[vi].Cards > 0 && !w.hasCardSet(cards) {
				continue
			}
			spent = append(spent, p.hold(w, cardIDs(cards), &holder{}, false))
		}
		if _, ok := m.fit(r, nil); !ok || !r.diskFits() {
			return j.v.ID
		}
	}
	r.cands = m.freeCards(r, nil)
	return ""
}

func needsPerson(r contract.Reason) bool {
	if r.Code == contract.ReasonMemoryHeadroom || r.Code == contract.ReasonDiskHeadroom {
		return false // the worker's next reading can clear these
	}
	return r.Owner != contract.OwnerMycelium
}

// jobNeedsPerson reports a job no machine can start until a person acts on it
// or on the work it waits for. A project limit of zero is such a wait.
func (p *pass) jobNeedsPerson(j *job) bool {
	if j.v.Reason != nil && needsPerson(*j.v.Reason) || p.slotLimit(j, 0, 0) != "" {
		return true
	}
	if j.v.Ready {
		return false
	}
	producer := p.jobs[j.v.Upstream]
	return producer != nil && producer.v.Running == nil && p.jobNeedsPerson(producer)
}

// routeTemplate resolves worker-specific needs and eligibility.
func (p *pass) routeTemplate(j *job, vi int, m *machine, v *contract.Variant, e contract.Estimate) *route {
	if v.HasEnvironment() {
		selected := j.v.VariantForInventory(*v, m.v.Inventory)
		v = &selected
	}
	r := &route{j: j, m: m, vi: vi, v: v, est: e, jobSlot: m.usesDarwinJobSlot(j, v),
		prepare: !v.Prepared(j.v.PrivateSetup(), m.v)}
	var pending string
	r.ruled, pending = requirements(j.v, v, m, !j.v.LegacyPlan)
	if r.ruled == "" {
		r.ruled = v.FormBlocker(m.v.Inventory, e)
	}
	if r.ruled == "" && v.Cards == 0 {
		r.ruled = e.Comparisons.For(nil).Blocker(j.v.VerifiedOnly)
	}
	if r.ruled != "" {
		return r
	}
	r.sizeHost()
	switch ram := m.pools["ram"]; {
	case ram != nil && r.host > m.ramCapacity():
		r.ruled = "too small for its expected peak"
		if m.unified && v.Cards > 0 {
			r.ruled = fmt.Sprintf("one %s card uses unified RAM: needs %s, %s capacity after reserve",
				v.Target.Platform, gib(r.host), gib(m.ramCapacity()))
		}
	case r.guestRAM != "" && m.pools[r.guestRAM] != nil && r.host > m.pools[r.guestRAM].ceil:
		r.ruled = "too little guest memory for its expected peak"
	case r.cores > cpuCapacity(m.v):
		r.ruled = "too few cores"
	}
	if r.ruled != "" {
		r.staticShortage = true
		return r
	}
	// A temporary block must not hide a permanent device mismatch.
	if v.Cards > 0 {
		if r.ruled = r.sizeDevices(); r.ruled != "" {
			return r
		}
	}
	if target, missing := missingApproval(j.v, v, m); missing {
		b := ParityRequired(m.v.ID, target)
		r.block = &b
		return r
	}
	if v.UsesWheelImages() && !m.v.Inventory.WheelImages {
		by := p.soon(m)
		reason := p.reason(contract.ReasonPreparing, m.v.ID, &by, "waiting for the worker to verify wheel image support")
		r.block = &reason
		return r
	}
	if failure := launchFailure(j.v, m.v, *v, p.now); failure.Detail != "" {
		reason := p.reason(contract.ReasonLaunchFailure, m.v.ID, nil, failure.Detail)
		switch {
		case failure.Unsupported:
			reason.Clears = "another machine that can install the packages has room"
			reason.Next = "wait for that machine, or resubmit with packages that support this platform"
		case failure.Until != nil:
			detail := failure.Detail
			if failure.Failures > 1 {
				detail = fmt.Sprintf("failed %d times in a row. %s", failure.Failures, detail)
			}
			reason = p.reason(contract.ReasonRetrying, m.v.ID, failure.Until, detail)
			reason.Clears = "the retry delay passes, or the worker restarts"
			reason.Next = "Mycelium tries again; if it keeps failing, check the worker log and the storage its inputs come from"
		}
		r.block = &reason
		return r
	}
	if retry, ok := j.v.RAMRetries[m.v.ID]; ok && retry.Waiting(m.v.Sample) {
		reason := p.reason(contract.ReasonMemoryHeadroom, m.v.ID, nil, retry.Reason)
		reason.Clears = "a fresh worker sample shows more usable RAM or that memory pressure cleared"
		reason.Next = "free RAM on the worker or wait for its memory pressure to clear"
		r.block = &reason
		return r
	}
	r.missing = v.MissingBeforeGrant(j.v.Ephemeral, m.v, m.v.Ready)
	if r.missing != nil {
		if detail := m.v.Environments[r.missing.Key].Cause.BuildRepairDetail(); detail != "" {
			reason := p.reason(contract.ReasonLaunchFailure, m.v.ID, nil, detail)
			reason.Clears = "the worker restarts or reports the requested environment ready"
			reason.Next = "inspect the environment build log and restart the worker after repair"
			r.block = &reason
			return r
		}
	}
	if v.Cards > 0 {
		if r.width == 1 && v.Extension != "" {
			r.cands = slices.DeleteFunc(r.cands, func(d *device) bool {
				return j.v.FailedDevice(*v, m.v.Ready, d.d.ID)
			})
			if len(r.cands) == 0 {
				r.ruled = failedCheck(j.v, v)
				return r
			}
		}
		r.loadFailedSets()
		if !r.hasCardSet(r.cands) {
			checked := *v
			checked.Cards = r.width
			r.ruled = failedCheck(j.v, &checked)
			return r
		}
		var held string
		r.cands = slices.DeleteFunc(r.cands, func(d *device) bool {
			if !p.s.Policy.DeviceHeld(m.v.ID, *d.d, j.v, v) {
				return false
			}
			held = d.d.ID
			return true
		})
		if !r.hasCardSet(r.cands) {
			b := p.reason(contract.ReasonExtensionDeviceHold, m.v.ID, nil, fmt.Sprintf("extension %.12s held on %s", v.Extension, held))
			if j.v.CheckIdentity != "" {
				b.Clears = "the reserved card returns to its original selector and policy permits the check"
				b.Next = "verify the physical card and policy before cancelling and reserving a new check window"
			}
			r.block = &b
			return r
		}
		var off string
		r.cands = slices.DeleteFunc(r.cands, func(d *device) bool {
			if off == "" {
				off = d.off
			}
			return d.off != ""
		})
		if !r.hasCardSet(r.cands) {
			b := p.reason(contract.ReasonMachineOff, m.v.ID, nil, r.placement(nil)+" needs more available cards: "+off)
			r.block = &b
			// A new resource sample cannot restore a disabled card.
			// Keep this veto visible when deciding whether to wait for a stop.
			if !j.v.LegacyPlan {
				return r
			}
		} else {
			r.cands = slices.DeleteFunc(r.cands, func(d *device) bool { return !d.d.Unified && d.pool == nil })
			if !r.hasCardSet(r.cands) {
				by := p.soon(m)
				b := p.reason(contract.ReasonMemoryReading, m.v.ID, &by, r.placement(nil)+" needs current card memory readings")
				r.block = &b
			}
		}
	}
	if pending != "" && r.block == nil {
		lane, _ := m.v.Inventory.Lane(v.Target)
		if lane.ToolProbeFailed {
			reason := p.reason(contract.ReasonLaunchFailure, m.v.ID, nil, lane.Kind.OS+" lane did not answer the PATH check for "+pending)
			reason.Clears = "the lane answers the worker's PATH check"
			reason.Next = "check that the worker can reach the " + lane.Kind.OS + " guest service; the worker retries automatically"
			r.block = &reason
		} else {
			by := p.soon(m)
			reason := p.reason(contract.ReasonPreparing, m.v.ID, &by, "waiting for the worker to check PATH for "+pending)
			r.block = &reason
		}
	}
	if m.block != nil {
		r.block = m.block
		if placement := r.placement(nil); placement != "" {
			block := *m.block
			block.Detail = placement
			if m.block.Detail != "" {
				block.Detail += ". " + m.block.Detail
			}
			r.block = &block
		}
	}
	return r
}

func (p *pass) releasable(r *route) gone {
	return func(h *holder) bool { return !h.unconfirmedCustody() && !p.immovableInteractive(r, h) }
}

// forecast finds the first opening for a route that lacks room now.
func (p *pass) forecast(r *route) {
	m := r.m
	var g gone
	if r.start, r.devices, g, r.known = p.earliest(r); !r.known {
		nonInteractive := p.releasable(r)
		cards, reach := m.fit(r, nonInteractive)
		if !reach {
			if r.block = p.custodyBlock(r, nonInteractive); r.block != nil {
				return
			}
			by := p.soon(m)
			detail := short(r)
			if ids := p.interactiveResidents(r); len(ids) > 0 {
				r.residentBlock = true
				detail = fmt.Sprintf("held by interactive %s; %s", strings.Join(ids, ", "), detail)
			} else if free := m.slack("ram", every); free < r.host {
				detail += fmt.Sprintf("; current readings account for %s after running attempts release",
					gib(max(0, free)))
			} else if len(m.freeCards(r, every)) < r.width {
				detail += "; usable device memory remains too low after running attempts release"
			}
			if placement := r.placement(nil); placement != "" {
				detail = placement + "; " + detail
			}
			b := p.reason(contract.ReasonWaitingForRoom, m.v.ID, &by, detail)
			b.Clears, b.Next = "a fresh reading shows enough room", "wait for a capacity change"
			r.block = &b
			return
		}
		r.devices, g = cards, nonInteractive
	}
	r.fence, r.backfill = p.fenceOf(r, g)
}

// Count running peers and grants made earlier in this pass. A forecast
// excludes holders already released at the proposed start.
func (m *machine) devicePeers(id string, gone gone) int {
	n := 0
	for _, h := range m.holders {
		if (gone == nil || !gone(h)) && slices.Contains(h.devices, id) {
			n++
		}
	}
	return n
}

func (p *pass) priceDevice(r *route, g gone, start time.Time) {
	if len(r.est.Comparisons) != 0 {
		// Another set may already have been tried on this route.
		r.est = p.estimate(r.j, r.vi, r.m).OnDevices(r.devices)
		r.peers = 0
	}
	if r.est.DeviceTiming.Shared == 0 || len(r.devices) != 1 || r.wholeDev {
		return
	}
	if r.j.v.LegacyPlan || r.est.DeviceTiming.Solo <= 0 {
		r.peers = r.m.devicePeers(r.devices[0], g)
		r.est = deviceEstimate(r.est, r.peers)
		return
	}
	command := start
	if r.est.Setup != contract.Unknown {
		command = start.Add(r.est.Setup)
	}
	var first time.Time
	r.peers = 0
	for _, h := range r.m.holders {
		if g != nil && g(h) || !h.usesDevice(r.devices[0]) {
			continue
		}
		r.peers++
		if !h.end.IsZero() && !h.end.After(command) {
			continue
		}
		if at := h.commandStart(command); first.IsZero() || at.Before(first) {
			first = at
		}
	}
	r.est = deviceEstimate(r.est, r.peers)
	if r.est.Setup == contract.Unknown {
		return
	}
	if first.IsZero() || !first.Before(command.Add(r.est.DeviceTiming.Solo)) {
		r.est = deviceEstimate(r.est, 0)
	} else if first.After(command) {
		h := holder{start: command}
		r.est = h.progress(r.est, first, true)
	}
}

func deviceEstimate(e contract.Estimate, peers int) contract.Estimate {
	if peers > 0 {
		e.Duration, e.Spread = e.DeviceTiming.Shared, e.DeviceTiming.SharedSpread
	} else {
		e.Duration, e.Spread = e.DeviceTiming.Solo, e.DeviceTiming.SoloSpread
	}
	return e
}

// custodyBlock names the reservations a route needs released by their
// custodian. The counterfactual identifies the blockers without promising a
// start time or fencing the capacity of a route that may never open.
func (p *pass) custodyBlock(r *route, other gone) *contract.Reason {
	var holds []*holder
	for _, h := range r.m.holders {
		if h.unconfirmedCustody() {
			holds = append(holds, h)
		}
	}
	if len(holds) == 0 {
		return nil
	}
	slices.SortFunc(holds, func(a, b *holder) int {
		return cmp.Or(strings.Compare(a.a.Ref.Job, b.a.Ref.Job), cmp.Compare(a.a.Ref.Attempt, b.a.Ref.Attempt))
	})
	blockers, ok := r.m.release(r, other, holds)
	if !ok {
		return nil
	}
	refs := make([]string, 0, len(blockers))
	for _, h := range blockers {
		refs = append(refs, fmt.Sprintf("%s/%d", h.a.Ref.Job, h.a.Ref.Attempt))
	}
	b := p.reason(contract.ReasonCustodyUnconfirmed, r.m.v.ID, nil, "previous attempts "+strings.Join(refs, ", "))
	return &b
}

// Collective receipts use the actual shard count, which is learned only
// after sizing. A failed pair says nothing about either member in isolation.
func (r *route) loadFailedSets() {
	if r.width < 2 || r.v.Extension == "" || r.j.v.Recheck || r.j.v.LegacyPlan {
		return
	}
	v := *r.v
	v.Cards = r.width
	prefix := contract.FailedKey(v) + "/"
	for _, key := range r.m.v.Ready {
		if set, ok := strings.CutPrefix(key, prefix); ok {
			if r.failedSets == nil {
				r.failedSets = make(map[string]bool)
			}
			r.failedSets[set] = true
		}
	}
}

func (r *route) failedSet(ids []string) bool {
	if r.verifiedSets != nil {
		return !r.est.Comparisons.For(ids).Matched
	}
	return len(r.failedSets) != 0 && r.failedSets[contract.CheckDeviceSet(ids)]
}

func (r *route) restrictedSets() bool {
	return r.verifiedSets != nil || len(r.failedSets) != 0
}

// A single-card result identifies that card. A sharded result identifies
// the whole group. Apply this before checking availability so a busy proven
// device is a wait, and an unproven replacement cannot take its place.
func (r *route) compareCards() string {
	required := r.j.v.VerifiedOnly
	if !required && len(r.est.Comparisons) == 0 {
		return ""
	}
	var blocker string
	if r.width == 1 {
		r.cands = slices.DeleteFunc(r.cands, func(d *device) bool {
			c := r.est.Comparisons.For([]string{d.d.ID})
			why := c.Blocker(required)
			if why != "" {
				blocker = why
			}
			return why != ""
		})
	} else if required {
		r.verifiedSets = [][]string{}
		for _, c := range r.est.Comparisons {
			if c.Matched && len(c.Devices) == r.width {
				r.verifiedSets = append(r.verifiedSets, c.Devices)
			}
		}
		blocker = (contract.Comparison{}).Blocker(true)
	} else {
		for _, c := range r.est.Comparisons {
			if !c.Matched && len(c.Devices) == r.width {
				if r.failedSets == nil {
					r.failedSets = map[string]bool{}
				}
				r.failedSets[contract.CheckDeviceSet(c.Devices)] = true
				blocker = c.Blocker(false)
			}
		}
	}
	if !r.hasCardSet(r.cands) {
		return blocker
	}
	return ""
}

// sizeDevices determines the viable width and physical candidates before
// looking at free room, off switches, or sample freshness.
func (r *route) sizeDevices() string {
	v, m := r.v, r.m
	lane, _ := m.v.Inventory.Lane(v.Target)
	r.wholeDev = lane.ExclusiveGPU || v.Exclusive
	var capacities []uint64
	var largest uint64
	unidentified := false
	for _, d := range m.devices {
		if !lane.DeviceFor(*v, *d.d, r.j.v.PinDevice) {
			continue
		}
		if r.j.v.ResidentStage && !r.j.v.LegacyPlan && (d.d.Identity == "" || d.d.Fingerprint == "") {
			unidentified = true
			continue
		}
		r.cands = append(r.cands, d)
		capacities = append(capacities, d.d.MemoryBytes)
		largest = max(largest, d.d.MemoryBytes)
	}
	if len(capacities) == 0 {
		if unidentified {
			return "resident stage needs a device identity and fingerprint"
		}
		return "no compatible " + v.Target.Platform + " card"
	}
	total := max(v.MinDeviceBytes, r.est.PeakCard)
	if m.unified {
		// The learned and declared footprint is in RAM, not a device pool.
		total = v.MinDeviceBytes
	}
	shardable := v.Shardable && !m.unified
	width, share := contract.DeviceWidth(capacities, total, shardable)
	if width == 0 {
		why := fmt.Sprintf("%s device memory exceeds the largest compatible %s card (%s)",
			gib(clampBytes(total)), v.Target.Platform, gib(clampBytes(largest)))
		switch {
		case m.unified:
			return why + "; this host has one unified GPU"
		case !v.Shardable:
			if w, _ := contract.DeviceWidth(capacities, total, true); w > 0 {
				return why + "; the command does not support sharding; set needs.gpu.shardable: true if it can shard"
			}
			return why + "; the command does not support sharding; add a larger target"
		case r.j.v.PinDevice != "":
			return why + "; the job pins one card"
		default:
			return why + "; too few compatible cards can hold an even split on one host"
		}
	}
	r.width, r.card = width, clampBytes(share)
	r.cands = slices.DeleteFunc(r.cands, func(d *device) bool { return d.d.MemoryBytes < share })
	return r.compareCards()
}

// Try another fitting card set only if the cards caused the refusal or
// made movable backfill necessary. Prefer a clean start (MY-70).
func (p *pass) fenceOf(r *route, g gone) (*fence, bool) {
	m := r.m
	start := r.startOr(p.soon(m))
	first := p.checkFences(r, start, g)
	if !first.tryCards || r.width == 0 {
		return first.refused, first.backfill
	}
	tried := r.devices
	var bfSet []string
	if first.backfill {
		bfSet = tried
	}
	for set := range r.cardSets(m.freeCards(r, g)) {
		r.devices = cardIDs(set)
		if slices.Equal(r.devices, tried) {
			continue
		}
		next := p.checkFences(r, start, g)
		if !next.tryCards {
			return next.refused, next.backfill
		}
		if next.backfill && bfSet == nil {
			bfSet = r.devices
		}
	}
	if bfSet != nil {
		r.devices = bfSet
		p.priceDevice(r, g, start)
		return nil, true
	}
	r.devices = tried
	p.priceDevice(r, g, start)
	return first.refused, false
}

type fenceCheck struct {
	refused  *fence
	backfill bool
	tryCards bool
}

// The selected cards already fit the route, now or after forecast
// releases. Only a live start can compete with the opening prefix.
func (p *pass) checkFences(r *route, start time.Time, g gone) fenceCheck {
	p.priceDevice(r, g, start)
	m, yield := r.m, r.j.yield
	openings := r.fits && len(p.claims) > 0 && p.limit(r.j) == ""
	if !openings && len(m.fences) == 0 && yield == nil {
		return fenceCheck{}
	}
	defer p.restore(p.hold(r, r.devices, &m.borrower, openings))
	if openings {
		if f := p.withOpenings(nil); f != nil {
			return fenceCheck{refused: f, tryCards: r.width > 0 && f.r.m == m && f.r.width > 0}
		}
	}
	if yield != nil && p.limit(yield.head) != "" {
		return fenceCheck{refused: yield}
	}
	sameHost := yield != nil && yield.r.m == m
	if sameHost && (!yield.r.diskFits() || !m.fitsHost(yield.r, yield.released)) {
		return fenceCheck{refused: yield}
	}

	// A card conflict can hide a later fence on shared host resources.
	// Check those before considering other card sets.
	var cardConflict *fence
	var hostBackfill, cardBackfill bool
	for _, f := range m.fences {
		if !f.protects(r.j) || f.known && r.endsBy(start, f.until) {
			continue
		}
		if !m.fitsHost(f.r, f.released) {
			if !p.movableBackfill(r, f, start) {
				return fenceCheck{refused: f, tryCards: r.peers > 0}
			}
			hostBackfill = true
			continue
		}
		if cardConflict != nil || m.hasCards(f.r, f.released) {
			continue
		}
		if p.movableBackfill(r, f, start) {
			cardBackfill = true
		} else {
			cardConflict = f
		}
	}
	if cardConflict == nil && sameHost && !m.hasCards(yield.r, yield.released) {
		cardConflict = yield
	}
	if cardConflict != nil {
		return fenceCheck{refused: cardConflict, tryCards: true}
	}
	return fenceCheck{backfill: hostBackfill || cardBackfill, tryCards: cardBackfill && !hostBackfill}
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
			if f.protects(j) && slices.Contains(f.r.cands, d) {
				n++
			}
		}
		return n
	}
	cands = slices.Clone(cands)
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

// ParityRequired explains the same missing comparison in preview and placement.
func ParityRequired(machine string, target contract.ExecutionTarget) contract.Reason {
	detail := fmt.Sprintf("missing production approval for %s/%s/%s", target.OS, target.Arch, target.Platform)
	return baseReason(contract.ReasonParityRequired, machine, detail)
}

// Approval follows the concrete execution lane, including guest OS and architecture.
func missingApproval(j *contract.JobView, v *contract.Variant, m *machine) (contract.ExecutionTarget, bool) {
	if j.ParityKinds == nil {
		return contract.ExecutionTarget{}, false
	}
	lane, ok := m.v.Inventory.Lane(v.Target)
	target := v.Target.On(lane.Kind)
	return target, !ok || !target.ApprovedBy(j.ParityKinds)
}

// ruleOut is the hard-fact veto list that rules a machine out for a variant
// for good (spec §2.4 item 2), or, for a failed qualification check, until a
// fingerprint, the digest or an explicit check decides it again. Withheld machines (off, silent, lending off,
// owner pressure, a short disk) are blocks, not rule-outs.
func ruleOut(jv *contract.JobView, v *contract.Variant, m *machine) string {
	why, _ := requirements(jv, v, m, false)
	if why == "" {
		if _, missing := missingApproval(jv, v, m); missing {
			return contract.ReasonParityRequired
		}
	}
	return why
}

// The planner can wait for a PATH probe. A grant still requires positive
// evidence for every tool on the selected execution lane.
func requirements(jv *contract.JobView, v *contract.Variant, m *machine, allowPending bool) (ruled, pending string) {
	lane, _ := m.v.Inventory.Lane(v.Target)
	if why := hardwareRule(jv, v, m.v); why != "" {
		return why, ""
	}
	if !jv.Resumes(v, lane.Kind) {
		return "its checkpoint can't resume on this target", ""
	}
	for _, t := range v.Tools {
		if slices.Contains(lane.Tools, t) {
			continue
		}
		if !allowPending || slices.Contains(lane.ToolsAsked, t) {
			return "missing tool " + t, ""
		}
		if pending == "" {
			pending = t
		}
	}
	if pending == "" {
		if why := m.v.Inventory.ToolBlocker(*v); why != "" {
			return why, ""
		}
	}
	if !jv.Recheck && v.Extension != "" && slices.Contains(m.v.Ready, contract.FailedKey(*v)) {
		return failedCheck(jv, v), ""
	}
	return "", pending
}

func failedCheck(j *contract.JobView, v *contract.Variant) string {
	return "the qualification check of extension " + cmp.Or(j.Extension, v.Extension) + " failed on " + contract.VariantKey(*v) +
		": fix the extension or the machine, then run myce extension check"
}

func hardwareRule(jv *contract.JobView, v *contract.Variant, m *contract.MachineView) string {
	inv := &m.Inventory
	if jv.PlacementCost.HostLimit() > 0 {
		row := jv.PlacementCost.Rows[0]
		if len(jv.Variants) != 1 || !v.Exclusive || v.Cards != 1 || jv.PinDevice != row.Device ||
			m.ID != row.Machine || inv.Fingerprint != row.Inventory ||
			!slices.ContainsFunc(inv.Devices, func(d contract.Device) bool {
				return d.ID == row.Device && d.Fingerprint == row.Fingerprint
			}) {
			return "qualified placement changed: refresh the measured machine and exclusive device"
		}
	}
	lane, ok := inv.Lane(v.Target)
	switch {
	case jv.ResidentStage && (!inv.ResidentStages || lane.Kind.OS == "windows"):
		return "worker does not support resident stages on this target"
	case !ok:
		t := []string{v.Target.OS, v.Target.Arch, v.Target.Platform}
		t = slices.DeleteFunc(t, func(part string) bool { return part == "" })
		return inv.Kind.OS + "/" + inv.Kind.Arch + " can't run " + strings.Join(t, "/")
	case lane.From != "" && jv.Class == "production":
		// Approval for this kind of machine was earned on a real one.
		return "production needs its tools on the machine itself"
	case lane.From != "" && jv.NoGuest != "":
		return "a guest can't run it: " + jv.NoGuest
	case !jv.LegacyPlan && v.PlatformConflict:
		if v.Cards == 0 {
			return "CPU cannot satisfy the platform or device requirement"
		}
		return "needs.platform excludes " + v.Target.Platform
	case !v.AllowsNodeTarget(v.Target.On(lane.Kind)):
		return "the locked Pixi Node layer does not cover this OS and architecture"
	case v.UsesWheelImages() && !inv.WheelImages && !inv.WheelImageProbePending:
		return "worker has no verified wheel image support"
	case v.ProjectNPM() && !lane.SupportsReadOnlyCache():
		return "the execution target cannot protect a read-only npm cache"
	case !lane.Allows(*v):
		return "execution target supports plain confined commands only"
	case jv.PinHost != "" && jv.PinHost != m.ID:
		return "pinned to another host"
	case jv.Allowed != nil && !slices.Contains(jv.Allowed, m.ID):
		return "not on the allow-list"
	case slices.Contains(jv.Excluded, m.ID):
		return "excluded"
	case v.MinHostBytes > inv.RAMBytes:
		return "too little memory"
	case v.MinCPUCores > inv.LogicalCPUs:
		return "too few cores"
	case jv.Frozen && (v.Form != nil || !slices.Contains(lane.Sandbox, contract.SandboxMoves)):
		return "it was put away while it ran, and this machine can't wake such jobs"
	case (v.Isolation == "sandboxed" || v.Isolation == "ci") && len(lane.Sandbox) == 0:
		return "no sandbox"
	}
	return ""
}

// StaticFit checks the same hardware and device width rules as placement
// against registered capacity. It excludes mutable health, workloads and
// qualification, and returns the RAM ceiling for memory-stop diagnosis.
func StaticFit(j *contract.JobView, v *contract.Variant, mv *contract.MachineView) (uint64, string) {
	if v.Form != nil && v.Form.Check {
		return 0, "it was not written for this GPU" // rebuilt for it, it may run there, but nobody can count on that
	}
	if why := hardwareRule(j, v, mv); why != "" {
		return 0, why
	}
	lane, _ := mv.Inventory.Lane(v.Target)
	unified := lane.Kind.MemoryLayout == "unified"
	host, deviceMemory := v.DeclaredMemory(lane.Kind.MemoryLayout)
	ram := mv.Inventory.RAMBytes
	for _, pool := range mv.Sample.Pools {
		if pool.CapacityBytes != 0 && (pool.Name == "ram" || pool.Name == lane.RAMPool) {
			ram = min(ram, pool.Ceiling())
		}
	}
	var findings []string
	if host > ram {
		scope := "RAM"
		if unified && v.Cards > 0 {
			scope = "combined RAM because one " + v.Target.Platform + " card uses unified RAM"
		}
		findings = append(findings, fmt.Sprintf("needs %s %s, exceeds %s after reserve; add a larger target",
			gib(clampBytes(host)), scope, gib(clampBytes(ram))))
	}
	if float64(max(v.MinCPUCores, v.CPUCores)) > cpuCapacity(mv) {
		findings = append(findings, "too few cores")
	}
	room := newDiskRoom(mv)
	diskVariant := *v
	if !j.LegacyPlan && room.space != nil {
		diskVariant = j.VariantForInventory(diskVariant, mv.Inventory)
	}
	if room.space != nil && !room.fits(setupDemand(j, diskVariant, mv, nil, 0), true) || room.space == nil && slices.ContainsFunc(mv.Sample.Disk, func(vol contract.DiskVolume) bool {
		return j.DiskDemand(*v, mv, true) > vol.LentBytes
	}) {
		findings = append(findings, "storage reservation too small")
	}
	if v.Cards > 0 {
		m := &machine{v: mv, unified: unified}
		for i := range mv.Inventory.Devices {
			m.devices = append(m.devices, &device{d: &mv.Inventory.Devices[i]})
		}
		r := route{j: &job{v: j}, v: v, m: m, est: contract.Estimate{PeakCard: deviceMemory}}
		if why := r.sizeDevices(); why != "" {
			findings = append(findings, why)
		}
	}
	return ram, strings.Join(findings, ". ")
}

// estimate is core's estimate for the route, or the no-history estimate
// the design's table gives when core has none.
func (p *pass) estimate(j *job, vi int, m *machine) contract.Estimate {
	if e, ok := j.v.Estimates[contract.RouteKey{Variant: vi, Machine: m.v.ID}]; ok {
		return limitEstimate(j.v, j.v.Variants[vi], m, e)
	}
	return coldEstimate(j.v, j.v.Variants[vi], m)
}

func limitEstimate(j *contract.JobView, v contract.Variant, m *machine, e contract.Estimate) contract.Estimate {
	if limit := j.RAMLimit; e.HostSource == contract.MemoryCapacity && limit > 0 &&
		limit < e.PeakHost && limit >= v.MinHostBytes && m.v.Inventory.EnforcesColdRAMLimit(v) {
		e.PeakHost, e.HostSource = limit, contract.MemoryHardLimit
	}
	return e
}

func coldEstimate(j *contract.JobView, v contract.Variant, m *machine) contract.Estimate {
	if !j.LegacyPlan && v.HasEnvironment() {
		v = v.ForInventory(m.v.Inventory)
	}
	host, device := v.DeclaredMemory(m.v.Inventory.KindFor(v.Target).MemoryLayout)
	e := contract.Estimate{Duration: contract.Unknown, Spread: contract.Unknown, Success: 1, Cores: float64(v.CPUCores),
		SaveTime: contract.Unknown, PeakHost: host, PeakCard: device}
	if v.Cards > 0 && !m.unified {
		if device > 0 {
			e.CardSource = contract.MemoryDeclared
		} else {
			e.CardSource = contract.MemoryCapacity
		}
	}
	e.DeclaredHost = host > 0
	if e.DeclaredHost {
		e.HostSource = contract.MemoryDeclared
	}
	if !v.Prepared(j.PrivateSetup(), m.v) {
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
	service               bool
}

// Match at placement time, after earlier grants in this pass. Pricing an
// individual request never changes the resident's expected release.
func (p *pass) serviceTime(r *route) *contract.PlacementTime {
	table := r.j.v.PlacementCost
	if table == nil || (table.Version != 1 && table.Version != 2) || !r.j.v.Replica || len(r.devices) > 1 {
		return nil
	}
	key := contract.PlacementTime{Variant: r.vi, Machine: r.m.v.ID, Inventory: r.m.v.Inventory.Fingerprint}
	if len(r.devices) == 1 {
		key.Device = r.devices[0]
		for _, d := range r.m.devices {
			if d.d.ID == key.Device {
				key.Fingerprint = d.d.Fingerprint
				break
			}
		}
	}
	var released gone
	if !r.fits && r.known {
		released = p.releasedBy(r, r.start)
	}
	for _, h := range r.m.holders {
		if released != nil && released(h) {
			continue
		}
		key.HostPeers++
		if key.Device != "" && h.usesDevice(key.Device) {
			key.DevicePeers++
		}
	}
	for i, row := range table.Rows {
		row.LowUS, row.HighUS = 0, 0
		if row == key {
			return &table.Rows[i]
		}
	}
	return nil
}

func (p *pass) routeWait(r *route) time.Duration {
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
	return wait
}

func (p *pass) cost(r *route) cost {
	wait := p.routeWait(r)
	e := r.est
	service := r.j.v.Replica && r.j.v.PlacementCost != nil
	if service {
		e.Duration, e.Spread = contract.Unknown, contract.Unknown
		if row := p.serviceTime(r); row != nil {
			half := time.Duration(row.HighUS-row.LowUS) * time.Microsecond / 2
			e.Duration, e.Spread, e.Success = time.Duration(row.LowUS)*time.Microsecond+half, half, 1
			if wait != contract.Unknown && e.Setup != contract.Unknown && e.Duration > math.MaxInt64-wait-e.Setup {
				e.Duration = contract.Unknown
			}
		}
	}
	c := cost{t: e.T(wait), dur: e.Duration, s: e.Success, spread: contract.Unknown}
	c.service = service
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
	if a.service && b.service && (a.t == contract.Unknown) != (b.t == contract.Unknown) {
		return a.t != contract.Unknown
	}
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

// best takes the pick of the routes, unless another route no worse for this
// job lets more waiting work start in rank order. why says what decided it.
func (p *pass) best(rs []*route) (*route, string) {
	b, why := p.pick(rs)
	if b == nil || !b.startable() || len(rs) == 1 {
		return b, why
	}
	rivals := slices.DeleteFunc(p.choices(rs), func(r *route) bool {
		return r == b || !r.startable() || r.backfill != b.backfill
	})
	if len(rivals) == 0 {
		return b, why
	}
	later := p.startable(b.j)
	most, full := p.fill(b, later, nil)
	if full {
		return b, why
	}
	kept := []*route{b}
	for _, r := range rivals {
		bits, _ := p.fill(r, later, most)
		switch slices.Compare(bits, most) {
		case 1:
			most, kept = bits, []*route{r}
		case 0:
			kept = append(kept, r)
		}
	}
	if kept[0] == b {
		return b, why
	}
	b, _ = p.pick(kept)
	return b, "starts more work in rank order"
}

// choices are the routes a job may take to let more ranked work start.
// That comes before a measured sharing cost, but not before a faster route.
func (p *pass) choices(rs []*route) []*route {
	return p.contenders(rs, slices.ContainsFunc(rs, func(r *route) bool { return r.startable() && r.est.DeviceTiming.Shared > 0 }))
}

// contenders drops routes that refused this job more often than another did.
// Unless slower is set, it also drops those another route clearly beats.
func (p *pass) contenders(rs []*route, slower bool) []*route {
	costs := make([]cost, len(rs))
	least := math.MaxInt
	for i, r := range rs {
		costs[i] = p.cost(r)
		least = min(least, r.j.v.Refused[r.m.v.ID])
	}
	out := make([]*route, 0, len(rs))
	for i, r := range rs {
		beaten := r.j.v.Refused[r.m.v.ID] > least
		for k, o := range rs {
			beaten = beaten || !slower && k != i && o.j.v.Refused[o.m.v.ID] == least && clearlyBetter(costs[k], costs[i])
		}
		if !beaten {
			out = append(out, r)
		}
	}
	return out
}

func (p *pass) pick(rs []*route) (*route, string) {
	switch len(rs) {
	case 0:
		return nil, ""
	case 1:
		return rs[0], "only route"
	}
	left := p.contenders(rs, false)
	b := slices.MinFunc(left, p.tie)
	if len(left) == 1 && len(p.contenders(rs, true)) > 1 {
		return b, "expected first to an accepted result"
	}
	for _, r := range left {
		if r != b {
			if c, name := p.placementTie(b, r); c < 0 && name != "" {
				return b, "tie: " + name
			}
		}
	}
	return b, "tie"
}

func (p *pass) tie(a, b *route) int {
	c, _ := p.placementTie(a, b)
	return c
}

// Preserve scarce machines, prefer warm routes, and use an idle card before
// sharing one when equivalent placements leave the same work startable.
func (p *pass) placementTie(a, b *route) (int, string) {
	if c := compareBool(!a.startable(), !b.startable()); c != 0 {
		return c, "starts now"
	}
	if c := compareBool(a.backfill, b.backfill); c != 0 {
		return c, "avoids fenced room"
	}
	if c := cmp.Compare(a.m.scarcity, b.m.scarcity); c != 0 {
		return c, "least scarce machine"
	}
	verified := a.j.v.VerifiedOnly && !a.j.v.LegacyPlan && a.startable()
	// Apply contention in the same order across all verified choices.
	// A host-local comparison followed by a global price can form a cycle.
	if verified || a.m == b.m && a.vi == b.vi {
		if c := cmp.Compare(a.peers, b.peers); c != 0 {
			return c, "less measured device contention"
		}
	}
	// First trials have overlapping spreads. Once rank and scarcity tie,
	// compare the verified implementations before preferring a card just
	// because the CPU implementation would also run on a card machine.
	if verified {
		if c := cmp.Compare(a.est.T(0), b.est.T(0)); c != 0 {
			return c, "lower verified completion estimate"
		}
		if c := cmp.Compare(a.width, b.width); c != 0 {
			return c, "fewer cards"
		}
	}
	if c := compareBool(a.v.Cards == 0 && a.m.cards, b.v.Cards == 0 && b.m.cards); c != 0 {
		return c, "CPU work off card machines"
	}
	if c := cmp.Compare(max(1, a.width), max(1, b.width)); c != 0 {
		return c, "fewer cards"
	}
	if c := cmp.Compare(a.est.MissingBytes, b.est.MissingBytes); c != 0 {
		return c, "fewer input bytes to fetch"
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
	if c := compareBool(a.besidePeer(), b.besidePeer()); c != 0 {
		return c, "idle card"
	}
	if c := compareBool(len(a.m.holders) == 0, len(b.m.holders) == 0); c != 0 {
		return c, "pack occupied machine"
	}
	if c := cmp.Compare(a.fitSlack(), b.fitSlack()); c != 0 {
		return c, "tighter fit"
	}
	if c := compareStrings(a.m.v.ID, b.m.v.ID); c != 0 {
		return c, "machine ID"
	}
	return cmp.Compare(a.vi, b.vi), "variant order"
}

// besidePeer reports whether r would share a card with other work.
func (r *route) besidePeer() bool {
	return slices.ContainsFunc(r.devices, func(id string) bool { return r.m.devicePeers(id, nil) > 0 })
}

// fitSlack is the tightest remaining pool slack after placing r now,
// so ties pack tighter fits before fragmenting wider contiguous room.
func (r *route) fitSlack() int64 {
	s := r.m.slack("ram", nil) - r.host
	for _, id := range r.devices {
		if pl := r.m.pools[id]; pl != nil {
			s = min(s, r.m.slack(id, nil)-r.cardPeak(pl))
		}
	}
	return s
}

// cold counts the job's input cache keys the route's machine lacks.
func cold(r *route) int {
	if r.j.v.PriceInputs && r.j.v.Ephemeral {
		return 0
	}
	n := 0
	for _, k := range r.j.v.Inputs {
		if !slices.Contains(r.m.v.Cached, k) {
			n++
		}
	}
	return n
}
