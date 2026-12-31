package pour

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// says holds what ends each kind of wait, and what the owner can do about it.
var says = map[string][2]string{
	contract.ReasonStarting:            {"the worker reports the attempt started", "nothing: Mycelium launches it"},
	contract.ReasonWaitingForRoom:      {"enough of the work there finishes or moves", "nothing: Mycelium is gathering the room"},
	contract.ReasonFasterElsewhere:     {"the faster machine has room", "nothing: it is expected to finish sooner there"},
	contract.ReasonBehindHigher:        {"the job ahead of it starts", "nothing: it follows in order"},
	contract.ReasonPreparing:           {"its environment and files are ready", "nothing: Mycelium prepares it"},
	contract.ReasonReleasing:           {"the stopped work has left", "nothing: Mycelium waits for its exact release"},
	contract.ReasonMachineSilent:       {"the machine checks in again or is declared lost", "nothing: Mycelium runs it elsewhere or waits"},
	contract.ReasonQueueDelayed:        {"the queue receives a fresh worker check-in", "wait for the queue to catch up"},
	contract.ReasonMemoryReading:       {"the worker reports a current memory reading", "wait for the next memory reading"},
	contract.ReasonUpstream:            {"its producer's result is accepted", "nothing: it starts when the producer is accepted"},
	contract.ReasonCantRunAnywhere:     {"a machine that can run it joins, or the job changes", "attach such a machine or change what the job needs"},
	contract.ReasonExtensionDeviceHold: {"the operator clears the hold", "requalify the extension and remove its device hold with myce policy set"},
	contract.ReasonParityRequired:      {"the project approves this kind of machine", "compare outputs against the reference, then record the accepted kind with myce parity add"},
	contract.ReasonCustodyUnconfirmed:  {"the worker verifies its custody ledger", "restore access to the worker's existing custody ledger"},
	contract.ReasonDarwinRepair:        {"the worker reports a usable plain macOS job account", "wait for automatic account repair"},
	contract.ReasonDarwinJobCleanup:    {"the worker reports a usable plain macOS job account", "check the worker log for account repair errors"},
	contract.ReasonOwnerBusy:           {"the owner lends the machine", "switch lending on, or wait for the owner"},
	contract.ReasonLaunchFailure:       {"the worker reports a new session, release, or inventory fingerprint", "inspect the worker logs and restart the worker after repairing the launch fault"},
	contract.ReasonRetrying:            {"the retry delay passes, or the worker restarts", "Mycelium tries again; if it keeps failing, check the worker log and the storage its inputs come from"},
	contract.ReasonProjectLimit:        {"a running piece of the fan-out finishes", "adjust the fan-out limit on a future submission, or wait"},
	contract.ReasonDiskHeadroom:        {"a fresh worker sample shows more disk room", "free room on the worker volume or wait for the sweep"},
	contract.ReasonMemoryHeadroom:      {"a fresh worker sample shows more usable RAM", "free RAM on the worker or wait for its memory pressure to clear"},
}

func (p *pass) reason(code, machine string, by *time.Time, detail string) contract.Reason {
	owner, _ := contract.ReasonOwner(code)
	r := contract.Reason{Code: code, Owner: owner, Clears: says[code][0], Next: says[code][1], Machine: machine, Detail: detail}
	if owner == contract.OwnerMycelium {
		at := later(p.now, *by)
		r.By = &at
	}
	return r
}

// nearer says whether a is the better one of two reasons to name. What a
// machine that answers lacks says more than that another one is silent.
func nearer(a, b contract.Reason) bool {
	rank := func(r contract.Reason) (int, time.Time) {
		switch {
		case r.Code == contract.ReasonMachineSilent || r.Code == contract.ReasonQueueDelayed:
			return 2, time.Time{}
		case r.By != nil && r.Owner == contract.OwnerMycelium:
			return 0, *r.By
		case r.Owner == contract.OwnerMycelium:
			return 1, time.Time{}
		}
		return 3, time.Time{}
	}
	ra, ta := rank(a)
	rb, tb := rank(b)
	return cmp.Or(cmp.Compare(ra, rb), ta.Compare(tb), strings.Compare(a.Machine, b.Machine)) < 0
}

// whyNot explains a route that has no opening in sight.
func (p *pass) whyNot(r *route) contract.Reason {
	at := p.soon(r.m)
	if r.block != nil {
		return *r.block
	}
	if why := r.diskShort(); why != "" {
		return p.reason(contract.ReasonDiskHeadroom, r.m.v.ID, nil, why)
	}
	x := p.waitsForRoom(r, &at)
	x.By = nil // it doesn't fit even once all that will end by itself has ended
	if x.Next == says[x.Code][1] {
		x.Next = "wait, or free that room: Mycelium is not clearing any for it now"
	}
	return x
}

// shortAtOnce says whether r waits for RAM that is wholly free.
func (m *machine) shortAtOnce(r *route) bool {
	return m.crowdsLaunch(r, nil) || slices.ContainsFunc(r.cards, func(c *card) bool { return c.d.UnifiedCUDA() && m.peers(c, nil) > 0 }) && m.atOnce(r, nil) < r.ram
}

// waitsForRoom is the reason r waits, with what a person can do about it where
// file cache its worker can't free is all that is in the way.
func (p *pass) waitsForRoom(r *route, at *time.Time) contract.Reason {
	detail, evidence := p.roomShortage(r)
	if r.est.CheckoutHost {
		detail += "; RAM estimate uses earlier versions of the same command"
	}
	x := p.reason(contract.ReasonWaitingForRoom, r.m.v.ID, at, detail)
	x.Wait = evidence
	if r.sameOpening() {
		x.Next = cmp.Or(r.j.v.Refusals.RAM(r.m.v.ID).Next(), x.Next)
	}
	if ram := r.m.pools["ram"]; ram != nil && ram.Advice != "" && r.m.freeFor(r, "ram", nil) >= r.ram && r.m.shortAtOnce(r) {
		x.Next = ram.Advice
	}
	return x
}

// sameOpening says whether the opening on r's machine is still no larger than the
// one its job ran out of memory in.
func (r *route) sameOpening() bool {
	return r.opening > 0 && r.m.freeFor(r, "ram", nil) < min(r.opening, r.m.empty)
}

// lacks names what r is short of now.
func (p *pass) lacks(r *route) string {
	detail, _ := p.roomShortage(r)
	return detail
}

func (p *pass) roomShortage(r *route) (string, contract.WaitEvidence) {
	m := r.m
	switch {
	case m.tight:
		return "RAM is short", contract.WaitEvidence{Kind: "ram_pressure"}
	case m.noServer(r):
		return contract.NoGPUServerDetail, contract.WaitEvidence{Kind: "gpu_server"}
	case r.sameOpening():
		why := "it ran out of memory here before"
		if t := r.j.v.Refusals.RAM(m.v.ID); t.Next() != "" {
			why = t.Reason
		}
		return fmt.Sprintf("%s, so it waits for %s of RAM: running attempts leave %s%s", why, gib(min(r.opening, m.empty)), gib(max(0, m.freeFor(r, "ram", nil))), cmp.Or(m.holders("ram"), ", held by programs Mycelium didn't start")), contract.WaitEvidence{Kind: "prior_ram_refusal"}
	case m.freeFor(r, "ram", nil) < r.ram:
		return fmt.Sprintf("needs %s of RAM, running attempts leave %s%s", gib(r.ram), gib(max(0, m.freeFor(r, "ram", nil))), cmp.Or(m.holders("ram"), ", held by programs Mycelium didn't start")), contract.WaitEvidence{Kind: "ram"}
	case r.guest != "" && m.freeFor(r, r.guest, nil) < r.ram:
		return fmt.Sprintf("needs %s of guest RAM, %s is available", gib(r.ram), gib(max(0, m.freeFor(r, r.guest, nil)))), contract.WaitEvidence{Kind: "guest_ram"}
	case len(m.disk.vols) > 0 && !m.disk.fits(r.writes, false):
		return m.disk.waits(r), contract.WaitEvidence{Kind: "disk"}
	case m.setups <= 0:
		return "the machine is preparing as many launches as it can", contract.WaitEvidence{Kind: "launch_slots"}
	case r.slot && m.slots < 1:
		return "plain macOS job accounts are in use", contract.WaitEvidence{Kind: "mac_job_accounts"}
	case !m.gains(r, nil):
		cpu := contract.CPUWait{Want: r.cores, Spare: max(0, m.spareFor(r, nil))}
		for _, h := range m.holds {
			if h.isStart() {
				cpu.Planned += h.cores
			}
		}
		return fmt.Sprintf("the processors are busy: it uses %.1f cores, %.1f are idle", cpu.Want, cpu.Spare), contract.WaitEvidence{Kind: "cpu", CPU: &cpu}
	case m.shortAtOnce(r):
		return fmt.Sprintf("needs %s of RAM free at once to start beside the work on the cuda device: %s is free or can be freed, and %s more is file cache its worker can't free%s",
			gib(r.ram), gib(max(0, m.atOnce(r, nil))), gib(m.pools["ram"].Reclaim), m.holders("ram")), contract.WaitEvidence{Kind: "cuda_launch_ram"}
	}
	if !m.agreed {
		if fits, growth := m.growthRoom(r, nil); !fits {
			return fmt.Sprintf("needs %s of RAM, which jobs of unknown size there may still grow into%s", gib(r.ram), m.holders("ram")),
				contract.WaitEvidence{Kind: "unknown_size_growth", Growth: &growth}
		}
		if !m.widens(r, nil) {
			return "waiting for memory readings from other jobs whose size is still unknown", contract.WaitEvidence{Kind: "unknown_size_readings"}
		}
	}
	holder, _, owner := m.hostRoom(r, nil)
	switch {
	case holder != nil && r.host:
		return "needs the machine to itself", contract.WaitEvidence{Kind: "exclusive_host"}
	case holder != nil && holder.host:
		return "a running attempt has exclusive use of the machine", contract.WaitEvidence{Kind: "host_in_use"}
	case holder != nil:
		return "there is too little RAM to try this job beside a running service", contract.WaitEvidence{Kind: "ram_beside_service"}
	case owner != nil:
		return fmt.Sprintf("job %s limits concurrency on this machine to %d", owner.v.ID, owner.v.PlacementCost.HostLimit()), contract.WaitEvidence{Kind: "host_concurrency"}
	}
	if r.width > 0 && m.chooseCards(r, nil) == nil {
		switch {
		case r.whole:
			return "needs exclusive use of the " + r.v.Target.Platform + " device", contract.WaitEvidence{Kind: "exclusive_device"}
		case r.width > 1:
			return fmt.Sprintf("needs capacity on %d %s cards", r.width, r.v.Target.Platform), contract.WaitEvidence{Kind: "card_count"}
		case slices.ContainsFunc(m.holds, func(h *hold) bool {
			return h.whole && slices.ContainsFunc(r.cards, func(c *card) bool { return slices.Contains(h.devs, c.d.ID) })
		}):
			return "a running attempt has exclusive use of the " + r.v.Target.Platform + " device", contract.WaitEvidence{Kind: "device_in_use"}
		case r.cards[0].pool == nil:
			return fmt.Sprintf("needs %s of memory and a share of the %s device, which can't take more work beside what is there%s", gib(r.ram), r.v.Target.Platform, m.holders("ram")), contract.WaitEvidence{Kind: "accelerator_share"}
		case !r.rest && slices.ContainsFunc(r.cards, func(c *card) bool { return m.free(c.d.ID, nil) >= r.card }):
			return fmt.Sprintf("a %s card has the memory it needs, but the work there now may not have this beside it", r.v.Target.Platform), contract.WaitEvidence{Kind: "accelerator_coexistence"}
		case !r.rest:
			return fmt.Sprintf("needs %s of %s memory: usable device memory remains too low%s", gib(r.card), r.v.Target.Platform, m.holders(r.cards[0].d.ID)), contract.WaitEvidence{Kind: "device_ram"}
		default:
			return "needs a " + r.v.Target.Platform + " card to itself until its size is known", contract.WaitEvidence{Kind: "device_size_unknown"}
		}
	}
	if ahead := m.wanted[r.width > 0]; r.j.v.Spare && r.j.v.ReplicaDrain > 0 && ahead != "" && ahead != r.j.v.ID {
		if j := p.jobs[ahead]; j != nil && j.start != nil {
			return "this replica was held back for job " + ahead + ", which is starting in this plan", contract.WaitEvidence{Kind: "replica_drain"}
		}
		return "waiting for job " + ahead + " because this replica would still be draining when its room comes back", contract.WaitEvidence{Kind: "replica_drain"}
	}
	if b := m.breaks(r); b != nil && b.trying {
		return "another job is checking whether setup works again", contract.WaitEvidence{Kind: "setup_retry"}
	}
	if len(m.claims) != 0 {
		if c, _ := p.fits(r, nil); c.blockedBy != nil {
			waiting, holder := r.j.v, c.blockedBy.j.v
			if waiting.Replica && holder.Replica && waiting.Group != "" && waiting.Group == holder.Group {
				return "the room is reserved for this set's own replica", contract.WaitEvidence{Kind: "replica_reservation"}
			}
			return "the room is promised to job " + holder.ID, contract.WaitEvidence{Kind: "higher_rank_reservation"}
		}
	}
	return "the planner did not identify what this job is waiting for", contract.WaitEvidence{Kind: "unspecified"}
}

// frees names the cards c waits for and what has to end there, and a model
// that would make room if it left: its gateway unloads it once it is idle.
func (p *pass) frees(c *claim, routes []*route) string {
	s := ""
	if len(c.devs) > 0 {
		var ids []string
		for _, h := range c.r.m.holds {
			if h.id() != "" && by(c.at)(h) && slices.ContainsFunc(h.devs, func(d string) bool { return slices.Contains(c.devs, d) }) {
				ids = append(ids, h.id())
			}
		}
		if s = ": " + strings.Join(c.devs, " and ") + " is expected first"; len(ids) > 0 {
			s += ", after " + strings.Join(ids, ", ")
		}
	}
	for _, r := range routes {
		if !r.open() {
			continue
		}
		for _, h := range r.m.holds {
			if h.a == nil || p.engine(h.a.Ref) == nil {
				continue
			}
			if devs, ok := r.m.fit(r, func(o *hold) bool { return o == h }); ok {
				return s + ", or " + cmp.Or(strings.Join(devs, " and "), "room on "+r.m.v.ID) + " sooner if the model " + h.id() + " is idle and leaves"
			}
		}
	}
	return s
}

// holders names the jobs that take the most of a pool, largest first.
func (m *machine) holders(pool string) string {
	hs := slices.DeleteFunc(slices.Clone(m.holds), func(h *hold) bool { return h.need[pool] == 0 || h.id() == "" })
	if len(hs) == 0 {
		return ""
	}
	slices.SortFunc(hs, func(a, b *hold) int {
		return cmp.Or(cmp.Compare(b.need[pool], a.need[pool]), strings.Compare(a.id(), b.id()))
	})
	ids := make([]string, 0, 3)
	for _, h := range hs[:min(3, len(hs))] {
		ids = append(ids, h.id())
	}
	return ", held by " + strings.Join(ids, ", ")
}

func (p *pass) startOf(h *hold, why string) contract.Start {
	r := h.r
	s := contract.Start{Job: h.j.v.ID, Machine: r.m.v.ID, Variant: r.vi, Devices: h.devs, Whole: h.whole, Backfill: h.back, LetInBy: h.beside, Cores: h.cores,
		ForecastStart: h.start, Expected: map[string]uint64{}, MemorySources: map[string]contract.MemorySource{},
		Prepare: !r.v.Prepared(isPrivate(r.j.v, r.v), r.m.v), AfterPrewarm: r.m.build.key, BuildRoom: h.buildRoom, Why: why}
	if p.agents && !urgent(r.j) {
		if r.m.v.AgentHost {
			s.HostChoice = "Used the agent host because no other suitable machine could start soon enough."
		} else {
			s.HostChoice = "Preferred an available worker over the agent host."
		}
	}
	for _, o := range r.m.holds {
		if o.a != nil && o.known != nil {
			s.Guesses = append(s.Guesses, contract.Sized{Ref: o.a.Ref, Need: o.known})
		}
	}
	if r.est.Setup == contract.Unknown {
		s.ForecastStart = time.Time{} // nobody can say
	}
	for name, n := range h.need {
		s.Expected[name] = uint64(n)
		source := r.est.CardSource
		switch {
		case name == "ram" || name == r.guest:
			source = r.est.HostSource
			if r.unsized[0] {
				source = contract.MemoryGuess
			}
		case r.whole:
			source = contract.MemoryWhole
			if s.WholePeaks == nil {
				s.WholePeaks = map[string]uint64{}
			}
			s.WholePeaks[name] = uint64(max(1, r.card))
		case r.unsized[1]:
			source = contract.MemoryGuess
		}
		if source != "" {
			s.MemorySources[name] = source
		}
	}
	return s
}

func (r *route) why() string {
	how := "guess"
	if r.known {
		how = "measured"
	}
	s := fmt.Sprintf("ready in %s, runs %s (%s)", r.ready.Round(time.Second), r.run.Round(time.Second), how)
	if r.away {
		s += ", off its pinned machine and deleted after"
	}
	if r.checkoutTrial {
		s += fmt.Sprintf(", trying with %s of the %s estimated from earlier source", gib(r.ram), gib(r.stated[0]))
	} else if r.short && r.squeezed {
		s += fmt.Sprintf(", tried by itself in %s of the %s it is thought to need", gib(r.ram), gib(r.stated[0]))
	}
	return s
}

func (p *pass) starting(h *hold) contract.Reason {
	at, code := p.soon(h.r.m).Add(h.r.ready), contract.ReasonStarting
	if !h.r.v.Prepared(isPrivate(h.r.j.v, h.r.v), h.r.m.v) {
		code = contract.ReasonPreparing
	}
	return p.reason(code, h.r.m.v.ID, &at, h.r.why())
}

// finish writes the plan down, with one reason for every job that waits.
func (p *pass) finish() contract.Plan {
	for _, m := range p.machines {
		for _, c := range m.claims {
			if c.protects() {
				p.reserveProduction(m, c.j)
			}
		}
		for _, b := range p.out.Builds[m.v.ID] {
			if j := p.jobs[b.Lead]; j != nil && j.v.Class == "production" {
				p.reserveProduction(m, j)
			}
		}
	}
	slices.SortStableFunc(p.starts, func(a, b *hold) int { return cmp.Compare(a.j.pos, b.j.pos) })
	for _, h := range p.starts {
		p.out.Starts = append(p.out.Starts, p.startOf(h, h.r.why()))
		p.out.Reasons[h.j.v.ID] = p.starting(h)
	}
	for i := range p.s.Jobs {
		v := &p.s.Jobs[i]
		if _, ok := p.out.Reasons[v.ID]; ok || v.State.Terminal() {
			continue
		}
		switch {
		case v.Reason != nil:
			p.out.Reasons[v.ID] = *v.Reason
		case v.State == contract.StatePaused:
			p.out.Reasons[v.ID] = contract.Reason{Code: contract.ReasonPaused, Owner: contract.OwnerYou, Clears: "you resume it", Next: "myce resume " + v.ID}
		case v.Running != nil && (v.State == contract.StateStopping || v.State == contract.StateQueued):
			code, at := contract.ReasonStarting, p.now.Add(p.typical.beat)
			if v.State == contract.StateStopping {
				code = contract.ReasonReleasing
				if on := p.jobs[v.ID].on; on != nil {
					at = later(at, on.end)
				}
			}
			p.out.Reasons[v.ID] = p.reason(code, v.Running.Machine, &at, "")
		}
	}
	for _, m := range p.machines {
		for _, c := range m.claims {
			need := c.r.need(c.devs)
			for _, name := range sortedKeys(need) {
				p.out.Fences = append(p.out.Fences, contract.Fence{Machine: m.v.ID, Pool: name, Bytes: uint64(max(0, need[name])), Head: c.j.v.ID, Until: c.at})
			}
			p.out.Fences = append(p.out.Fences, contract.Fence{Machine: m.v.ID, Pool: "cpu", Cores: c.r.cores, Head: c.j.v.ID, Until: c.at})
		}
	}
	p.prefetch()
	p.advise()
	p.replicas()
	return p.out
}

// replicas says, for each engine set and each GPU, what one more copy meets.
func (p *pass) replicas() {
	seen := map[string]bool{}
	for i := range p.s.Jobs {
		j := p.jobs[p.s.Jobs[i].ID]
		if !j.v.Replica || seen[j.v.Group] {
			continue
		}
		seen[j.v.Group] = true
		if p.out.ReplicaReasons == nil {
			p.out.ReplicaReasons = map[contract.ReplicaLocation]string{}
		}
		for _, m := range p.machines {
			for _, c := range m.cards {
				p.out.ReplicaReasons[contract.ReplicaLocation{Parent: j.v.Group, Machine: m.v.ID, Device: c.d.ID}] = p.copyOn(j, m, c)
			}
		}
	}
}

func (p *pass) copyOn(j *job, m *machine, c *card) string {
	if c.off != "" {
		return "device off: " + c.off
	}
	why := "no compatible variant"
	for vi := range j.v.Variants {
		on := *p.route(j, vi, m)
		on.cards = slices.DeleteFunc(slices.Clone(on.cards), func(k *card) bool { return on.width == 1 && k != c })
		switch {
		case on.never != "":
			why = on.never
		case on.block != nil:
			why = cmp.Or(on.block.Detail, on.block.Code)
		case !slices.Contains(on.cards, c):
			why = "device cannot provide " + gib(on.card) + " for this placement"
		case on.missing != nil:
			why = "environment needs preparation"
		default:
			if _, ok := p.canStart(&on); ok {
				if limit := p.limit(j.v); limit != "" {
					return "concurrency limit: " + limit
				}
				return "available after placement"
			}
			why = p.lacks(&on)
			if slices.ContainsFunc(m.holds, func(h *hold) bool {
				return h.a != nil && h.a.Class == "production" && slices.Contains(h.devs, c.d.ID)
			}) {
				why = "production holds device: " + why
			}
		}
	}
	return why
}

func sortedKeys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	slices.Sort(ks)
	return ks
}
