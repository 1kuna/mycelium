package pour

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// route is one way to run one job: a form of it on a machine, with its price.
type route struct {
	j   *job
	m   *machine
	vi  int
	v   *contract.Variant
	est contract.Estimate

	never   string                      // why it can never run here
	block   *contract.Reason            // why it cannot start now, other than room
	missing *contract.EnvironmentRecipe // has to be built before a start
	trial   bool                        // unproven: may only run beside the normal route

	ram       int64
	opening   int64    // more than it had here when memory ran out; zero if it never did
	launch    int64    // more than it had here when its worker refused to launch it; zero if it never did
	guest     string   // RAM pool of the guest it runs in
	card      int64    // on each card
	rest      bool     // nothing says how much of a card it needs
	guessed   bool     // its size is a try, not evidence
	blind     bool     // and no other job says how large they get
	squeezed  bool     // it gets less than its stated size
	holds     bool     // the machine could hold the stated size, if not now
	short     bool     // programs there that aren't ours have part of that room now
	stated    [2]int64 // that size: RAM, and memory on each card
	leastCard int64    // it cannot work with less on each card
	width     int
	cards     []*card
	whole     bool // its cards
	host      bool // the whole machine
	slot      bool
	cores     float64
	writes    writes

	ready  time.Duration // getting ready, once it has room
	run    time.Duration
	spread time.Duration
	works  float64       // chance that one try succeeds
	known  bool          // run was measured, not assumed
	stays  time.Duration // nearly any job there would be done by then
	away   bool          // not where its author pinned it
	worse  bool          // a rebuilt form that takes longer than the job's own
}

// isPrivate says whether everything the attempt touches is deleted after it.
func isPrivate(j *contract.JobView, v *contract.Variant) bool {
	return j.Ephemeral || leavesPin(v)
}

func leavesPin(v *contract.Variant) bool { return v.Form != nil && v.Form.Private }

func (r *route) open() bool { return r.never == "" && !r.trial && r.block == nil && r.missing == nil }

func worse(r *route) bool { return r.worse }

// route prices form vi of j on m, once per pass.
func (p *pass) route(j *job, vi int, m *machine) *route {
	if j.routes == nil {
		j.routes = make([]*route, len(p.s.Machines)*len(j.v.Variants))
	}
	r := &j.routes[m.i*len(j.v.Variants)+vi]
	if *r == nil {
		if *r = p.unproven(j, vi, m); *r == nil {
			*r = p.price(j, vi, m)
		}
	}
	return *r
}

// unproven is the route of a rebuilt form that no job may take now, or nil
// for any other. Only a trial, or the reason a job waits, has a use for its
// price: they ask price.
func (p *pass) unproven(j *job, vi int, m *machine) *route {
	v := &j.v.Variants[vi]
	if !rebuilt(v) {
		return nil
	}
	e, ok := j.v.Estimates[contract.RouteKey{Variant: vi, Machine: m.v.ID}]
	switch r := (&route{j: j, m: m, vi: vi, v: v, est: e}); {
	case !ok:
		r.never, _ = p.never(r)
		r.never = cmp.Or(r.never, "nothing is rebuilt for it here")
		return r
	case e.Refused == "" && e.FormLeft <= 0:
		r.trial = true
		r.never, _ = p.never(r)
		return r
	}
	return nil
}

func (p *pass) price(j *job, vi int, m *machine) *route {
	est, ok := j.v.Estimates[contract.RouteKey{Variant: vi, Machine: m.v.ID}]
	if !ok {
		est = noHistory(&j.v.Variants[vi], m)
	}
	r, lane, pending := p.facts(j, vi, m)
	if r.est = est; r.never == "" {
		r.never = est.Refused
	}
	if r.never != "" {
		return r
	}
	v := r.v
	r.trial = v.Form != nil && v.Form.Check && est.FormLeft <= 0 // a program that follows its files to a borrowed lane is unchanged
	r.away = j.v.PinHost != "" && j.v.PinHost != m.v.ID
	r.cores = max(cmp.Or(est.Cores, float64(v.CPUCores), 1), float64(v.MinCPUCores))
	if limit := j.v.RAMLimit; est.HostSource == contract.MemoryCapacity && limit > 0 && (est.PeakHost == 0 || limit < est.PeakHost) &&
		limit >= v.MinHostBytes && m.v.Inventory.EnforcesColdRAMLimit(*v) {
		r.est.PeakHost, r.est.HostSource = limit, contract.MemoryHardLimit // its worker holds it to that
	}
	if r.never = p.size(r, lane); r.never != "" {
		return r
	}
	if w := j.v.WallTime; v.Form != nil && v.Form.Check && w > 0 && !j.v.Resumable && est.Duration != contract.Unknown && est.Duration > w {
		r.never = "its rebuilt form takes longer here than its time limit"
		return r
	}
	if v.Cards == 0 && !r.allows(nil) {
		r.never = est.Comparisons.For(nil).Blocker(j.v.VerifiedOnly)
		return r
	}
	if len(m.disk.vols) > 0 && !m.disk.fits(r.writes, true) {
		r.never = "its files need more disk than this machine lends"
		return r
	}
	p.takes(r)
	r.block = p.blocked(r, lane, pending)
	r.missing = v.MissingBeforeGrant(isPrivate(j.v, v), m.v, m.v.Ready)
	if r.missing != nil {
		if broke := m.v.Environments[r.missing.Key].Cause.BuildRepairDetail(); broke != "" {
			x := p.reason(contract.ReasonLaunchFailure, m.v.ID, nil, broke)
			x.Clears, x.Next = "the worker restarts or reports the environment ready", "inspect the environment build log and restart the worker after repair"
			r.block = &x
		}
	}
	if r.block == nil && p.now.Before(est.TryAfter) {
		x := p.reason(contract.ReasonLaunchFailure, m.v.ID, nil, "its form rebuilt for this GPU could not be prepared, or ran out of time or memory, last time")
		x.Clears, x.Next = "it is tried again after "+est.TryAfter.UTC().Format(time.RFC3339), "none: the job runs as written meanwhile"
		r.block = &x
	}
	return r
}

// facts is what is true of form vi of j on m whatever the job has done
// before. The check-in that delivers a grant sees the same.
func (p *pass) facts(j *job, vi int, m *machine) (r *route, lane contract.ExecutionLane, pending string) {
	v := &j.v.Variants[vi]
	if v.HasEnvironment() {
		on := j.v.VariantForInventory(*v, m.v.Inventory)
		v = &on
	}
	r = &route{j: j, m: m, vi: vi, v: v}
	if r.never, pending = p.never(r); r.never != "" {
		return r, lane, ""
	}
	lane, _ = m.v.Inventory.Lane(v.Target)
	r.slot = m.v.Inventory.DarwinJobSlots > 0 && lane.From == "" && j.v.Extension == "" && (v.Isolation == "" || v.Isolation == "unsandboxed")
	r.host = v.Exclusive && v.Cards == 0
	r.guest = lane.RAMPool
	r.writes = m.disk.atLeast(writesOf(j.v, v, m.v, nil, 0), j.v.DiskRetries[m.v.ID].Missing(m.v))
	r.opening, r.launch = clamp(j.v.RAMRetries[m.v.ID].Needs), clamp(j.v.RAMRetries[m.v.ID].Launch)
	return r, lane, pending
}

func noHistory(v *contract.Variant, m *machine) contract.Estimate {
	host, device := v.DeclaredMemory(m.v.Inventory.KindFor(v.Target).MemoryLayout)
	e := contract.Estimate{Duration: contract.Unknown, Spread: contract.Unknown, Setup: contract.Unknown, SaveTime: contract.Unknown, Success: 1,
		Cores: float64(v.CPUCores), PeakHost: host, PeakCard: device, HostSource: contract.MemoryDeclared, CardSource: contract.MemoryDeclared}
	if host == 0 {
		e.HostSource = contract.MemoryCapacity
	}
	if device == 0 {
		e.CardSource = contract.MemoryCapacity
	}
	return e
}

// takes prices time. What was measured here comes first, then what the same
// job takes elsewhere, then what jobs usually take. Every route has a price.
func (p *pass) takes(r *route) {
	e := r.est
	r.known, r.run, r.spread = e.Duration != contract.Unknown, e.Duration, e.Spread
	if !r.known {
		r.run = cmp.Or(r.j.usual, p.typical.run)
		if x := p.typical.slower[rebuiltKind(r.v)]; x > 0 {
			r.run = time.Duration(float64(r.run) * x)
		}
		r.spread = r.run
	} else if r.spread == contract.Unknown {
		r.spread = r.run
	}
	if t := r.j.v.PlacementCost; t != nil && r.j.v.Replica { // which cards it gets decides the rest, in finish
		for _, row := range t.Rows {
			if row.Machine == r.m.v.ID && row.Inventory == r.m.v.Inventory.Fingerprint && row.Variant == r.vi {
				r.known, r.spread = true, time.Duration(row.HighUS-row.LowUS)*time.Microsecond/2
				r.run = time.Duration(row.LowUS)*time.Microsecond + r.spread
			}
		}
	}
	r.worse = !urgent(r.j) && rebuilt(r.v) && r.run >= cmp.Or(r.j.usual, p.typical.run)
	r.stays = r.run
	if !r.known && r.j.usual == 0 {
		r.stays = p.typical.stays
	}
	if v := r.j.v; v.WallTime > 0 && !v.Resumable {
		r.run, r.stays = min(r.run, v.WallTime), min(r.stays, v.WallTime)
	}
	if r.ready = e.Setup; r.ready == contract.Unknown {
		if r.ready = 0; !r.v.Prepared(isPrivate(r.j.v, r.v), r.m.v) || e.MissingBytes > 0 {
			r.ready = p.typical.ready
		}
	}
	// Each refusal here since its last success is one more failed try.
	r.works = max(e.Success, 0.001) / float64(1+r.j.v.Refused[r.m.v.ID])
}

// size turns what is known about memory into what to set aside. Evidence is
// a limit. A declaration, or nothing at all, only decides how much to try.
func (p *pass) size(r *route, lane contract.ExecutionLane) string {
	v, m := r.v, r.m
	if r.j.v.Class == "production" {
		r.est.KindHost, r.est.KindCard = 0, 0 // other jobs never decide what production gets
	}
	tried := func(s contract.MemorySource) bool {
		return s == contract.MemoryCapacity || s == contract.MemoryMedian || s == contract.MemoryDeclared || s == contract.MemoryMinimum || s == ""
	}
	beside := func(n uint64) int64 { // with what the guest's own system takes
		if n == 0 {
			return 0
		}
		return clamp(contract.AddBytes(n, lane.GuestRAM))
	}
	ram := m.pools["ram"]
	most, could := clamp(m.v.Inventory.RAMBytes), clamp(m.v.Inventory.RAMBytes)
	if ram != nil {
		most = ram.cap
		if could = most; m.empty > 0 { // the owner's own programs take part of it now
			most = min(most, m.empty)
		}
	}
	if g := m.pools[r.guest]; r.guest != "" && g != nil {
		most = min(most, g.cap)
	}
	size := most // that a guess goes by
	if m.used() {
		size = could // someone's programs come and go, and say nothing about it
	}
	// What others of its kind needed in this very form: a job new to it learns
	// from them, however much less it uses as written.
	var kindHost, kindCard int64
	if v.Form != nil && tried(r.est.HostSource) {
		if kindHost = beside(r.est.KindHost); tried(r.est.CardSource) && !v.Exclusive {
			kindCard = clamp(r.est.KindCard)
		}
		p.sizeLike(r, lane)
	}
	kind := beside(r.est.KindHost)
	r.ram = beside(r.est.PeakHost)
	written := r.ram
	if unknown := r.est.HostSource == contract.MemoryCapacity || r.ram == 0; kind > 0 && (unknown || r.est.HostSource == contract.MemoryMedian || v.Form != nil && tried(r.est.HostSource) && kind > r.ram) {
		r.guessed, r.ram = true, kind // others of its kind have needed this much
	} else if unknown {
		// Nobody knows: it gets the memory that comes with the cores it uses.
		t := p.typical.ram
		r.guessed, r.blind, r.ram = true, t == 0, int64(float64(size)*min(1, r.cores/max(1, m.cores)))
		if !r.blind {
			r.ram = min(r.ram, t)
		}
	}
	if kindHost > r.ram {
		r.guessed, r.ram = true, kindHost
	}
	if r.guessed || r.est.HostSource == contract.MemoryMedian {
		r.guessed = true
		r.ram = max(r.ram, min(size, m.like(r.j).usual)) // or what those like it there are on their way to
	}
	least, leastCard := leastMemory(v, lane.Kind.MemoryLayout == "unified")
	least += clamp(lane.GuestRAM)
	if least > could {
		return fmt.Sprintf("it needs at least %s of memory and this machine lends %s", gib(least), gib(could))
	}
	most, r.ram = max(most, least), max(r.ram, least) // under that it cannot work, so it waits for it
	r.holds, r.short, r.stated[0] = r.ram <= could, r.ram > most, r.ram
	// Too little room says nothing about what the job needs. Where someone
	// works, it waits for all of it. Any other machine it may try by itself.
	switch {
	case r.ram <= most:
	case m.used() && r.ram <= could:
	case m.used():
		return fmt.Sprintf("it needs about %s and this machine lends %s", gib(r.ram), gib(could))
	case rebuilt(v) && most > clamp(r.est.KindPast) && (r.ram <= clamp(contract.AddBytes(r.est.KindPast, r.est.KindPast)) || written > 0 && written <= most && kindHost == r.ram):
		r.ram, r.guessed = most, true // it ran out with less, and twice that is only a guess, as is what a larger one used
	case rebuilt(v):
		return fmt.Sprintf("rebuilt it needs about %s and this machine lends %s", gib(r.ram), gib(most))
	case r.est.HostSource == contract.MemoryDoubled && most > clamp(r.est.HostPast), tried(r.est.HostSource):
		r.ram, r.guessed, r.squeezed = most, true, true // the best this machine has may be enough
	case r.ram > could:
		return fmt.Sprintf("it has used %s and this machine lends %s", gib(r.ram), gib(could))
	}
	if v.Cards == 0 {
		return ""
	}
	r.whole = v.Exclusive || lane.ExclusiveGPU
	pin := r.j.v.PinDevice
	if leavesPin(v) {
		pin = ""
	}
	var caps []uint64
	unnamed := false
	for _, c := range m.cards {
		if !lane.DeviceFor(*v, *c.d, pin) {
			continue
		}
		if r.j.v.ResidentStage && (c.d.Identity == "" || c.d.Fingerprint == "") {
			unnamed = true
			continue
		}
		r.cards = append(r.cards, c)
		caps = append(caps, c.d.MemoryBytes)
	}
	if len(caps) == 0 {
		if unnamed {
			return "resident stage needs a device identity and fingerprint"
		}
		return "no " + v.Target.Platform + " GPU"
	}
	unified := lane.Kind.MemoryLayout == "unified" || r.cards[0].d.Unified
	total := r.est.PeakCard
	switch {
	case unified:
		total = 0 // it is part of RAM
	case r.est.CardSource == contract.MemoryCapacity || total == 0:
		r.guessed = true
		if total = cmp.Or(r.est.KindCard, uint64(p.typical.card[v.Target.Platform])); total == 0 || r.whole {
			r.rest, total = true, 0
		}
	}
	if !unified && kindCard > clamp(total) {
		r.guessed, total = true, max(total, min(uint64(kindCard), slices.Max(caps)))
	}
	total = max(total, uint64(leastCard))
	width, share := contract.DeviceWidth(caps, total, v.Shardable && !unified)
	if n, _ := contract.DeviceWidth(caps, max(v.MinDeviceBytes, 1), v.Shardable && !unified); n == 0 {
		return fmt.Sprintf("it needs at least %s of GPU memory and the largest %s GPU here has %s", gib(clamp(v.MinDeviceBytes)), v.Target.Platform, gib(clamp(slices.Max(caps))))
	}
	if width == 0 {
		if !tried(r.est.CardSource) {
			return fmt.Sprintf("it has used %s of GPU memory and the largest %s GPU here has %s", gib(clamp(total)), v.Target.Platform, gib(clamp(slices.Max(caps))))
		}
		if rebuilt(v) {
			return fmt.Sprintf("rebuilt it needs about %s of GPU memory and the largest %s GPU here has %s", gib(clamp(total)), v.Target.Platform, gib(clamp(slices.Max(caps))))
		}
		width, share, r.squeezed, r.guessed, r.holds = 1, slices.Max(caps), true, true, false
		if leastCard > clamp(share) { // one card is less than it can work with
			width, share = contract.DeviceWidth(caps, uint64(leastCard), v.Shardable)
		}
	}
	leastCard = (leastCard + int64(width) - 1) / int64(width)
	r.leastCard = leastCard
	r.width, r.card, r.stated[1] = width, clamp(share), clamp(share)
	r.cards = slices.DeleteFunc(r.cards, func(c *card) bool { return clamp(c.d.MemoryBytes) < r.card })
	if (tried(r.est.CardSource) || r.est.CardSource == contract.MemoryDoubled) && r.card == clamp(slices.Max(caps)) && m.empty > 0 {
		// A driver keeps a few percent of its card, so a job said to need all
		// of one gets what is there when it is empty. Much less than that is
		// someone else's use of the card, and a smaller try.
		var room int64
		for _, c := range r.cards {
			if c.pool != nil {
				room = max(room, m.free(c.d.ID, func(*hold) bool { return true }))
			}
		}
		if room > clamp(r.est.CardPast) && room >= leastCard && room < r.card {
			r.squeezed = r.squeezed || room < r.card/16*15
			r.card, r.guessed = room, true
		}
	}
	if m.fitsEmpty(r) {
		return ""
	}
	if why := r.est.Comparisons.For([]string{r.cards[0].d.ID}).Blocker(r.j.v.VerifiedOnly); why != "" && r.width == 1 {
		return why
	}
	return failedCheck(r.j.v, v)
}

// leastMemory is what the job's author says it cannot work below: RAM, and
// memory over all its cards where they have their own.
func leastMemory(v *contract.Variant, unified bool) (ram, cards int64) {
	ram, cards = clamp(v.MinHostBytes), clamp(v.MinDeviceBytes)
	switch {
	case v.Cards == 0:
		return ram, 0
	case unified:
		return max(ram, cards), 0
	}
	return ram, cards
}

// sizeLike sizes a derived form by what the job has used in the form it was
// written in: the same program holds the same data. On unified memory the
// GPU's part comes out of RAM.
func (p *pass) sizeLike(r *route, lane contract.ExecutionLane) {
	measured := func(s contract.MemorySource) bool {
		return s == contract.MemoryLearned || s == contract.MemorySibling || s == contract.MemoryDoubled
	}
	var host, card, kindHost, kindCard uint64
	for k, e := range r.j.v.Estimates {
		if k.Variant >= len(r.j.v.Variants) || r.j.v.Variants[k.Variant].Form != nil {
			continue
		}
		if measured(e.HostSource) {
			host = max(host, e.PeakHost)
		}
		if measured(e.CardSource) {
			card = max(card, e.PeakCard)
		}
		kindHost, kindCard = max(kindHost, e.KindHost), max(kindCard, e.KindCard)
	}
	unified := lane.Kind.MemoryLayout == "unified"
	if unified {
		host, kindHost = contract.AddBytes(host, card), contract.AddBytes(kindHost, kindCard)
	}
	r.est.KindHost, r.est.KindCard = max(r.est.KindHost, kindHost), max(r.est.KindCard, kindCard)
	if host > 0 {
		r.est.PeakHost, r.est.HostSource = host, contract.MemorySibling
	}
	if card > 0 && !unified && r.v.Cards > 0 {
		r.est.PeakCard, r.est.CardSource = card, contract.MemorySibling
	}
}

// fitsEmpty reports a card set this job may use, whatever is on it now.
func (m *machine) fitsEmpty(r *route) bool {
	var set []string
	var walk func(int) bool
	walk = func(from int) bool {
		if len(set) == r.width {
			return r.allows(slices.Sorted(slices.Values(set)))
		}
		for i := from; i <= len(r.cards)-(r.width-len(set)); i++ {
			set = append(set, r.cards[i].d.ID)
			if walk(i + 1) {
				return true
			}
			set = set[:len(set)-1]
		}
		return false
	}
	return walk(0)
}

// allows applies what was proved or disproved about these exact cards.
func (r *route) allows(ids []string) bool {
	j := r.j.v
	if r.est.Comparisons.For(ids).Blocker(j.VerifiedOnly) != "" {
		return false
	}
	if r.v.Extension == "" || j.Recheck || len(ids) == 0 {
		return true
	}
	if len(ids) == 1 {
		return !j.FailedDevice(*r.v, r.m.v.Ready, ids[0])
	}
	on := *r.v
	on.Cards = len(ids)
	return !slices.Contains(r.m.v.Ready, contract.FailedKey(on)+"/"+contract.CheckDeviceSet(ids))
}

// never is the short list of things no amount of waiting or work changes.
// pending names a tool its worker has not looked for yet.
func (p *pass) never(r *route) (why, pending string) {
	j, v, m := r.j.v, r.v, r.m.v
	inv := &m.Inventory
	lane, ok := inv.Lane(v.Target)
	switch {
	case !inv.CanRunForm(*v):
		return "its worker cannot run this form (" + v.Form.Kind + ")", ""
	case !ok:
		return "no form for " + inv.Kind.OS + "/" + inv.Kind.Arch, ""
	case v.PlatformConflict:
		return "it asks for a platform this form does not use", ""
	case lane.From != "" && j.Class == "production":
		return "production needs its tools on the machine itself", ""
	case lane.From != "" && j.NoGuest != "":
		return "a guest can't run it: " + j.NoGuest, ""
	case j.Frozen && v.Form != nil:
		return "it was put away while it ran as written", ""
	case j.Frozen && lane.CantWake(j.Needs) != "":
		return lane.CantWake(j.Needs), ""
	case v.Form != nil && v.Form.Check && j.Class == "production":
		return "production runs only the program its author wrote", ""
	case j.ResidentStage && (!inv.ResidentStages || lane.Kind.OS == "windows"):
		return "its worker does not support resident stages", ""
	case !v.AllowsNodeTarget(v.Target.On(lane.Kind)):
		return "its locked packages do not cover this system", ""
	case v.UsesWheelImages() && !inv.WheelImages && !inv.WheelImageProbePending:
		return "its worker has no verified wheel images", ""
	case v.ProjectNPM() && !lane.SupportsReadOnlyCache():
		return "it cannot protect a read-only npm cache", ""
	case !lane.Allows(*v):
		return "this guest runs plain commands only", ""
	case (v.Isolation == "sandboxed" || v.Isolation == "ci") && len(lane.Sandbox) == 0:
		return "no sandbox", ""
	case slices.Contains(j.Excluded, m.ID):
		return "its author excluded it", ""
	case v.MinCPUCores > inv.LogicalCPUs:
		return fmt.Sprintf("it needs at least %d cores", v.MinCPUCores), ""
	}
	// A pin or an allow-list holds, also for work that is deleted after it
	// ran. Only a form made to leave its pin may, and no queue makes one yet.
	if !leavesPin(v) {
		if j.PinHost != "" && j.PinHost != m.ID {
			return "its author pinned it to " + j.PinHost, ""
		}
		if j.Allowed != nil && !slices.Contains(j.Allowed, m.ID) {
			return "it is not allowed on this machine", ""
		}
	}
	if j.PlacementCost.HostLimit() > 0 {
		row := j.PlacementCost.Rows[0]
		if len(j.Variants) != 1 || !v.Exclusive || v.Cards != 1 || j.PinDevice != row.Device || m.ID != row.Machine || inv.Fingerprint != row.Inventory ||
			!slices.ContainsFunc(inv.Devices, func(d contract.Device) bool { return d.ID == row.Device && d.Fingerprint == row.Fingerprint }) {
			return "its measured machine or GPU changed", ""
		}
	}
	if !j.Resumes(v, lane.Kind) {
		return "its checkpoint cannot resume on this system", ""
	}
	for _, t := range v.Tools {
		if slices.Contains(lane.Tools, t) {
			continue
		}
		if slices.Contains(lane.ToolsAsked, t) {
			return "missing tool " + t, ""
		}
		pending = cmp.Or(pending, t)
	}
	if pending == "" {
		if why := inv.ToolBlocker(*v); why != "" {
			return why, ""
		}
	}
	if !j.Recheck && v.Extension != "" && slices.Contains(m.Ready, contract.FailedKey(*v)) {
		return failedCheck(j, v), ""
	}
	return "", pending
}

func failedCheck(j *contract.JobView, v *contract.Variant) string {
	return "the qualification check of extension " + cmp.Or(j.Extension, v.Extension) + " failed on " + contract.VariantKey(*v)
}

// blocked is what keeps a route from starting now although it could later.
func (p *pass) blocked(r *route, lane contract.ExecutionLane, pending string) *contract.Reason {
	j, v, m := r.j.v, r.v, r.m
	soon := p.soon(m)
	say := func(code string, by *time.Time, detail string) *contract.Reason {
		x := p.reason(code, m.v.ID, by, detail)
		return &x
	}
	target := v.Target.On(lane.Kind)
	if j.ParityKinds != nil && !target.ApprovedBy(j.ParityKinds) {
		return say(contract.ReasonParityRequired, nil, fmt.Sprintf("missing production approval for %s/%s/%s", target.OS, target.Arch, target.Platform))
	}
	if m.block != nil {
		return m.block
	}
	if v.UsesWheelImages() && !m.v.Inventory.WheelImages {
		return say(contract.ReasonPreparing, &soon, "waiting for the worker to verify its package support")
	}
	if b := m.breaks(r); b != nil {
		if until := b.last.Add(contract.EnvironmentRetryDelay); b.trying || until.After(p.now) {
			until = later(until, soon)
			return say(contract.ReasonRetrying, &until, fmt.Sprintf("%d jobs in a row could not be set up here, so one is tried at a time. %s", b.jobs, b.detail))
		}
	}
	key := contract.VariantKeyOn(*v, m.v.Inventory.KindFor(v.Target))
	failures := []contract.LaunchFailure{j.LaunchFailures[m.v.ID][key]}
	if j.Replica { // an earlier load of the same recipe may have failed here
		failures = append(failures, m.v.LoadFailures[j.Work][key])
	}
	for _, f := range failures {
		switch {
		case !f.Holds(m.v.Session, m.v.Version, m.v.Inventory.Fingerprint, p.now):
		case f.Unsupported:
			x := say(contract.ReasonLaunchFailure, nil, f.Detail)
			x.Clears, x.Next = "another machine that can install the packages has room", "wait for that machine, or resubmit with packages that support this platform"
			return x
		case f.Cache && m.uncached(r): // it needs no cache freed now
		case f.Until != nil:
			if f.Failures > 1 {
				f.Detail = fmt.Sprintf("failed %d times in a row. %s", f.Failures, f.Detail)
			}
			return say(contract.ReasonRetrying, f.Until, f.Detail)
		default:
			return say(contract.ReasonLaunchFailure, nil, f.Detail)
		}
	}
	if t, ok := j.DiskRetries[m.v.ID]; ok && (t.Early(m.v) || len(t.Need) == 0 && t.Waiting(m.v)) {
		return say(contract.ReasonDiskHeadroom, nil, t.Reason)
	}
	if t, ok := j.RAMRetries[m.v.ID]; ok && t.Waiting(m.v.Sample) {
		return say(contract.ReasonMemoryHeadroom, nil, t.Reason)
	}
	if pending != "" {
		if lane.ToolProbeFailed {
			return say(contract.ReasonLaunchFailure, nil, lane.Kind.OS+" lane did not answer the PATH check for "+pending)
		}
		return say(contract.ReasonPreparing, &soon, "waiting for the worker to check PATH for "+pending)
	}
	if r.slot && len(m.v.Sample.DarwinJobsUnavailable) >= m.v.Inventory.DarwinJobSlots {
		if next := m.v.DarwinCleanupNext(); next != "" {
			x := say(contract.ReasonDarwinJobCleanup, nil, m.v.DarwinCleanupDetail())
			x.Next = next
			return x
		}
		return say(contract.ReasonDarwinRepair, &soon, m.v.DarwinCleanupDetail())
	}
	if r.width > 0 {
		off := ""
		live := slices.DeleteFunc(slices.Clone(r.cards), func(c *card) bool {
			why := c.off
			if why == "" && p.s.Policy.DeviceHeld(m.v.ID, *c.d, j, v) {
				why = "extension held on " + c.d.ID
			}
			if why == "" && !c.d.Unified && c.pool == nil {
				why = "no memory reading of " + c.d.ID
			}
			off = cmp.Or(off, why)
			return why != ""
		})
		if len(live) < r.width {
			switch {
			case strings.HasPrefix(off, "extension held"):
				return say(contract.ReasonExtensionDeviceHold, nil, off)
			case strings.HasPrefix(off, "no memory reading"):
				return say(contract.ReasonMemoryReading, &soon, off)
			}
			return say(contract.ReasonMachineOff, nil, off)
		}
		r.cards = live
	}
	return nil
}

// blockOf is what keeps any new work off a machine now.
func (p *pass) blockOf(m *machine) *contract.Reason {
	v, soon := m.v, p.soon(m)
	var r contract.Reason
	switch {
	case v.Off != "":
		r = p.reason(contract.ReasonMachineOff, v.ID, nil, v.Off)
	case v.Silent || !v.Fresh:
		r = p.reason(contract.ReasonMachineSilent, v.ID, &soon, "")
	case v.CustodyIncomplete:
		r = p.reason(contract.ReasonCustodyUnconfirmed, v.ID, nil, "the worker cannot verify its launch ledger")
	case v.Sample.DiskStale:
		r = p.reason(contract.ReasonWaitingForRoom, v.ID, &soon, "awaiting a fresh disk reading")
	case m.pools["ram"] == nil || v.Sample.MemoryStale:
		r = p.reason(contract.ReasonMemoryReading, v.ID, &soon, "no current RAM reading")
	case v.AwaitingRAM:
		r = p.reason(contract.ReasonWaitingForRoom, v.ID, &soon, "awaiting a RAM reading to confirm available memory")
	case (v.Sample.Owner.Personal || v.Inventory.Chassis == "laptop") && !v.Lending:
		r = p.reason(contract.ReasonOwnerBusy, v.ID, nil, "lending is off")
	default:
		return nil
	}
	return &r
}

// finish is when r's job should have a result if it starts now, as a time
// from now. Sharing slows it, and failures repeat it.
func (r *route) finish(devs []string, g gone) time.Duration {
	run := float64(r.est.OnDevices(devs).Duration)
	if !r.known || run <= 0 || run >= float64(contract.Unknown) {
		run = float64(r.run)
	}
	if d := r.est.DeviceTiming; d.Shared > 0 && len(devs) == 1 {
		run = float64(d.Solo)
		for _, c := range r.cards {
			if c.d.ID == devs[0] && r.m.peers(c, g) > 0 {
				run = float64(d.Shared)
			}
		}
	}
	if t := r.service(devs, g); t != nil {
		run = float64(t.LowUS+t.HighUS) / 2 * float64(time.Microsecond)
	}
	if loss := r.est.Sharing.Loss(); loss > 0 && slices.ContainsFunc(r.cards, func(c *card) bool { return slices.Contains(devs, c.d.ID) && r.m.peers(c, g) > 0 }) {
		run /= max(0.001, 1-loss)
	}
	idle := r.m.gets(r.j, r.m.spare(g)+r.m.below(r.j.tier, g), g) // it goes first on the cores of what it outranks
	if want := min(r.cores, r.m.cores); want > idle && r.width == 0 {
		run *= (r.m.cores - idle + want) / r.m.cores
	}
	return r.ready + time.Duration(min(run/r.works, float64(contract.Unknown)/4))
}

func gib(b int64) string { return fmt.Sprintf("%.1f GiB", float64(b)/(1<<30)) }
