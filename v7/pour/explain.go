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
	if owner == contract.OwnerMycelium && by != nil {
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
		case r.Code == contract.ReasonMachineSilent:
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
	if r.block != nil {
		return *r.block
	}
	if why := r.diskShort(); why != "" {
		return p.reason(contract.ReasonDiskHeadroom, r.m.v.ID, nil, why)
	}
	return p.waitsForRoom(r)
}

const roomRecheck = "wait for the queue to check for room again"
const roomBatchWait = "unified_gpu_batch"

// waitsForRoom reports the first failed start check on the chosen route.
func (p *pass) waitsForRoom(r *route) contract.Reason {
	var reading roomReading
	c, limit := p.readStartRoom(r, &reading)
	detail, evidence := p.explainRoom(r, c, limit, reading)
	if r.est.CheckoutHost && (limit == roomRAM || limit == roomPriorRAM || limit == roomGrowth) {
		detail += "; RAM estimate uses earlier versions of the same command"
	}
	code := contract.ReasonWaitingForRoom
	if limit == roomClaim {
		code = contract.ReasonBehindHigher
	}
	x := p.reason(code, r.m.v.ID, nil, detail)
	x.Next = roomRecheck
	x.Wait = evidence
	if limit == roomCardBatch {
		x.Clears = "enough conflicting batch jobs leave the GPU"
	}
	if limit == roomPriorRAM {
		x.Next = cmp.Or(r.j.v.Refusals.RAM(r.m.v.ID).Next(), x.Next)
	}
	if limit == roomCUDALaunch && r.m.pools["ram"].Advice != "" {
		x.Next = r.m.pools["ram"].Advice
	}
	return x
}

func capacityWait(why contract.Reason) bool {
	return why.Code == contract.ReasonWaitingForRoom || why.Code == contract.ReasonBehindHigher
}

// nameReservation reports a fact about this machine without forecasting
// when the waiting job will start.
func nameReservation(why contract.Reason, m *machine) contract.Reason {
	if len(m.claims) > 0 {
		next := slices.MinFunc(m.claims, func(a, b *claim) int {
			return cmp.Or(a.at.Compare(b.at), strings.Compare(a.j.v.ID, b.j.v.ID))
		})
		why.Detail += "; job " + next.j.v.ID + " has the next reserved opening here"
	}
	return why
}

func (p *pass) forecastRoom(why contract.Reason, opening *claim) contract.Reason {
	why.By = p.roomDeadline(opening)
	if why.Code == contract.ReasonWaitingForRoom && why.Next == roomRecheck {
		why.Next = says[why.Code][1]
	}
	if why.By != nil {
		why.Detail += roomForecast(opening)
	}
	return why
}

// A reservation keeps a turn even when there is no timed departure that
// would make it fit. Only advertise an opening based on running work.
func (p *pass) roomDeadline(opening *claim) *time.Time {
	r, at := opening.r, opening.at
	if !at.After(p.now) || r.startGate() != roomFits || p.unknownBatchDeparture(opening) {
		return nil
	}
	ends := func(h *hold) bool {
		return h.a != nil && !h.a.Exited && !h.a.Launching && h.end.After(p.now) && !h.end.After(at)
	}
	if !slices.ContainsFunc(r.m.holds, func(h *hold) bool { return ends(h) && h.end.Equal(at) }) {
		return nil
	}
	if _, fits := r.m.fit(r, nil); fits && r.m.disk.later(r, false) {
		return nil
	}
	if _, fits := r.m.fit(r, ends); !fits || !r.m.diskAfter(ends).later(r, false) {
		return nil
	}
	return &at
}

// The reported room limit can be RAM even when the selected GPUs also need
// a batch job to leave. Check the reserved cards before reporting a time.
func (p *pass) unknownBatchDeparture(opening *claim) bool {
	r := opening.r
	return slices.ContainsFunc(r.m.holds, func(h *hold) bool {
		if !r.waitsForBatch(h) || h.leaves || h.sure.After(p.now) && !h.sure.After(opening.at) ||
			h.a != nil && !h.a.Launching && h.r != nil && h.r.known && h.r.run > p.now.Sub(h.start) {
			return false
		}
		return slices.ContainsFunc(r.cards, func(c *card) bool {
			return c.d.Unified && slices.Contains(opening.devs, c.d.ID) && slices.Contains(h.devs, c.d.ID)
		})
	})
}

// Reading room can temporarily charge a speculative start while checking
// claims. Restore the floating-point CPU tally exactly before placement continues.
func (p *pass) readStartRoom(r *route, reading *roomReading) (choice, roomLimit) {
	m := r.m
	idle, asOf := m.idle, m.asOf
	defer func() { m.idle, m.asOf = idle, asOf }()
	return p.startRoom(r, reading)
}

func (p *pass) lacks(r *route) string {
	var reading roomReading
	c, limit := p.readStartRoom(r, &reading)
	detail, _ := p.explainRoom(r, c, limit, reading)
	return detail
}

func (p *pass) explainRoom(r *route, c choice, limit roomLimit, reading roomReading) (string, contract.WaitEvidence) {
	m := r.m
	var platform string
	if r.v != nil {
		platform = r.v.Target.Platform
	}
	detail, kind := "", ""
	var evidence contract.WaitEvidence
	switch limit {
	case roomFits:
		switch {
		case r.missing != nil:
			detail, kind = "there is room for the job once its environment is ready", "environment"
		case r.squeezed:
			detail, kind = "the smaller form fits here; the queue is waiting for the full form", "unspecified"
		default:
			detail, kind = "room is available at this point in the pass; placement will check it again", "unspecified"
		}
	case roomPressure:
		detail, kind = "RAM is short", "ram_pressure"
	case roomGPUServer:
		detail, kind = contract.NoGPUServerDetail, "gpu_server"
	case roomPriorRAM:
		why := "it ran out of memory here before"
		if t := r.j.v.Refusals.RAM(m.v.ID); t.Next() != "" {
			why = t.Reason
		}
		detail = fmt.Sprintf("%s, so it waits for %s of RAM: running attempts leave %s", why, gib(min(r.opening, m.empty)), gib(max(0, reading.free))) + m.poolHolders("ram")
		kind = "prior_ram_refusal"
	case roomRAM:
		detail = fmt.Sprintf("needs %s of RAM, running attempts leave %s", gib(r.ram), gib(max(0, reading.free))) + m.poolHolders("ram")
		kind = "ram"
	case roomGuestRAM:
		detail = fmt.Sprintf("needs %s of guest RAM, %s is available", gib(r.ram), gib(max(0, reading.free))) + m.poolHolders(r.guest)
		kind = "guest_ram"
	case roomDisk:
		detail, kind = m.disk.waits(r), "disk"
	case roomSetupSlots:
		detail, kind = "the machine is preparing as many launches as it can", "launch_slots"
	case roomMacSlots:
		detail, kind = "plain macOS job accounts are in use", "mac_job_accounts"
	case roomCPU:
		cpu := contract.CPUWait{Want: r.cores, Spare: max(0, m.spareFor(r, nil))}
		for _, h := range m.holds {
			if h.isStart() {
				cpu.Planned += h.cores
			}
		}
		detail = fmt.Sprintf("the processors are busy: it uses %.1f cores, %.1f are idle", cpu.Want, cpu.Spare)
		kind, evidence.CPU = "cpu", &cpu
	case roomCUDALaunch:
		detail = fmt.Sprintf("needs %s of RAM free at once for CUDA launch: %s is free or can be freed, and %s more is file cache its worker can't free",
			gib(r.ram), gib(max(0, m.atOnce(r, nil))), gib(m.pools["ram"].Reclaim)) + m.poolHolders("ram")
		kind = "cuda_launch_ram"
	case roomGrowth:
		detail = fmt.Sprintf("needs %s of RAM, which jobs of unknown size there may still grow into", gib(r.ram)) + m.poolHolders("ram")
		kind, evidence.Growth = "unknown_size_growth", &reading.growth
	case roomReadings:
		detail, kind = "waiting for memory readings from other jobs whose size is still unknown", "unknown_size_readings"
	case roomHost:
		detail, kind = "needs the machine to itself", "exclusive_host"
	case roomHostInUse:
		detail, kind = "a running attempt has exclusive use of the machine", "host_in_use"
	case roomService:
		detail, kind = "there is too little RAM to try this job beside a running service", "ram_beside_service"
	case roomConcurrency:
		owner := reading.owner
		detail = fmt.Sprintf("concurrency on this machine is limited to %d", owner.v.PlacementCost.HostLimit())
		if owner != r.j {
			detail += " by job " + owner.v.ID
		}
		kind = "host_concurrency"
	case roomCardRAM:
		id := reading.card.d.ID
		detail = fmt.Sprintf("needs %s of %s memory: %s has %s available", gib(r.card), platform, id, gib(max(0, m.freeFor(r, id, nil)))) + m.poolHolders(id)
		kind = "device_ram"
	case roomCardSet:
		detail = fmt.Sprintf("there is room on %d %s devices, but no available set passed its checks; investigate any output difference before qualifying these devices", r.width, platform)
		kind = "device_set"
	case roomCardExclusive:
		if r.whole {
			detail, kind = "needs exclusive use of the "+platform+" device", "exclusive_device"
		} else {
			detail, kind = "a running attempt has exclusive use of the "+platform+" device", "device_in_use"
		}
	case roomCardBatch:
		detail = "waiting for job " + reading.holder.id() + " to end because these jobs cannot share the unified GPU"
		kind = roomBatchWait
	case roomCardBusy, roomCards:
		switch {
		case r.whole:
			detail, kind = "needs exclusive use of the "+platform+" device", "exclusive_device"
		case r.width > 1:
			detail, kind = fmt.Sprintf("needs capacity on %d %s cards", r.width, platform), "card_count"
		case r.rest:
			detail, kind = "needs a "+platform+" card to itself until its size is known", "device_size_unknown"
		default:
			detail, kind = "no "+platform+" device can take this work beside its current load", "accelerator_coexistence"
		}
	case roomReplicaDrain:
		detail, kind = "the replica would still be draining when other work needs its room", "replica_drain"
		ahead := m.wanted[r.width > 0]
		if ahead == r.j.v.ID {
			detail = "the planner is holding this replica for a later pass"
		} else if j := p.jobs[ahead]; j != nil && j.start != nil {
			detail = "the replica would still be draining when work starting in this plan needs its room"
		}
	case roomSetupRetry:
		detail, kind = "another job is checking whether setup works again", "setup_retry"
	case roomClaim:
		detail, kind = "room is reserved for higher-ranked work", "higher_rank_reservation"
		if h := c.blockedBy; h != nil {
			waiting, holder := r.j.v, h.j.v
			if waiting.Replica && holder.Replica && waiting.Group != "" && waiting.Group == holder.Group {
				detail, kind = "a replica in this set holds a reservation", "replica_reservation"
			}
		}
	}
	evidence.Kind = kind
	return detail, evidence
}

// poolHolders names tracked charges in the pool that failed the room check.
// They describe occupancy, without promising that removing any one will help.
func (m *machine) poolHolders(pool string) string {
	var charged []*hold
	for _, h := range m.holds {
		if h.need[pool] > 0 && h.id() != "" {
			charged = append(charged, h)
		}
	}
	if len(charged) == 0 {
		return ""
	}
	slices.SortFunc(charged, func(a, b *hold) int {
		return cmp.Or(cmp.Compare(b.need[pool], a.need[pool]), strings.Compare(a.id(), b.id()))
	})
	var ids []string
	for _, h := range charged[:min(3, len(charged))] {
		ids = append(ids, h.id())
	}
	return "; largest tracked charges: " + strings.Join(ids, ", ")
}

// roomForecast describes the selected card opening, including the departures
// the planner counted when estimating it.
func roomForecast(opening *claim) string {
	r := opening.r
	if len(opening.devs) == 0 {
		return ""
	}
	departed := by(opening.at)
	var ids []string
	for _, h := range r.m.holds {
		if id := h.id(); id != "" && departed(h) && slices.ContainsFunc(h.devs, func(d string) bool {
			return slices.Contains(opening.devs, d)
		}) {
			ids = append(ids, id)
		}
	}
	detail := "; card opening expected first on " + strings.Join(opening.devs, " and ")
	if len(ids) > 0 {
		detail += " after " + strings.Join(ids, ", ")
	}
	return detail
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
			var reading roomReading
			choice, limit := p.readStartRoom(&on, &reading)
			if limit == roomReplicaDrain {
				// A replica's own pass can reserve the next opening. The
				// device row still has to show what is physically occupied.
				if _, physical := m.roomFor(&on, nil, &reading); physical != roomFits {
					limit = physical
				}
			}
			if limit == roomFits {
				if limit := p.limit(j.v); limit != "" {
					return "concurrency limit: " + limit
				}
				return "available after placement"
			}
			why, _ = p.explainRoom(&on, choice, limit, reading)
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
