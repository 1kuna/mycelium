package plan

import (
	"cmp"
	"fmt"
	"slices"

	"mycelium/v7/contract"
)

const (
	missingVariant = contract.CapacityVariant
	restrictivePin = contract.CapacityPin
	declaredMemory = "declared_memory"
)

type opportunity struct {
	code, action, slot string
	platform           string // missing accelerator variant
	slack              int64  // remaining memory on the fullest pool
	idle, diskWait     bool
}

type adviceKey struct {
	action, platform string
	diskWait         bool
}

type adviceFit struct {
	adviceKey
	lastMachine         *machine
	machines, idleCards int
	slack               int64
}

// advise uses the remaining room after placement. A hypothetical route
// can't spend a higher-ranked job's fence or bypass eligible-host policy,
// a checkpoint veto, missing tools, or machine health.
func (p *pass) advise() map[*machine]map[string]contract.IdleSlot {
	slots := map[*machine]map[string]contract.IdleSlot{}
	for _, j := range p.order {
		reason := p.out.Reasons[j.v.ID]
		switch reason.Code {
		case contract.ReasonCantRunAnywhere, contract.ReasonWaitingForRoom, contract.ReasonBehindHigher,
			contract.ReasonMachineSilent, contract.ReasonMemoryReading, contract.ReasonMachineOff, contract.ReasonOwnerBusy, contract.ReasonFasterElsewhere:
		default:
			continue
		}
		var fits []adviceFit
		diagnose := j.started == nil && j.v.Reason == nil && j.v.Ready
		for _, m := range p.machines {
			if diagnose {
				p.capacityRoutes(j, m)
			}
			for _, a := range p.opportunities(j, m) {
				key := adviceKey{a.action, a.platform, a.diskWait}
				i := slices.IndexFunc(fits, func(f adviceFit) bool { return f.adviceKey == key })
				if i < 0 {
					i = len(fits)
					fits = append(fits, adviceFit{adviceKey: key, slack: a.slack})
				}
				fit := &fits[i]
				if fit.lastMachine != m {
					fit.machines++
					fit.lastMachine = m
				}
				if a.idle {
					fit.idleCards++
				}
				fit.slack = min(fit.slack, a.slack)
				if a.diskWait {
					continue
				}
				if diagnose && (a.code == missingVariant || a.code == restrictivePin) {
					action := p.capacity(j, m, a.code, a.action, 0)
					if !slices.Contains(action.Slots, a.slot) {
						action.Slots = append(action.Slots, a.slot)
					}
				}
				if slots[m] == nil {
					slots[m] = map[string]contract.IdleSlot{}
				}
				if _, seen := slots[m][a.slot]; !seen {
					slots[m][a.slot] = contract.IdleSlot{Machine: m.v.ID, Slot: a.slot, Job: j.v.ID, Code: a.code, Opportunity: true}
				}
			}
		}
		slices.SortFunc(fits, func(a, b adviceFit) int {
			return cmp.Or(compareBool(a.platform == "", b.platform == ""), compareBool(a.diskWait, b.diskWait),
				cmp.Compare(a.slack, b.slack), cmp.Compare(a.action, b.action))
		})
		var advice []string
		for _, fit := range fits {
			unit := "machines have"
			if fit.machines == 1 {
				unit = "machine has"
			}
			room := "unused capacity"
			if fit.idleCards > 0 {
				card := "cards"
				if fit.idleCards == 1 {
					card = "card"
				}
				room = fmt.Sprintf("%d idle %s %s", fit.idleCards, fit.platform, card)
			}
			action := fit.action
			if fit.diskWait {
				action += " once enough disk space is free above the machine's floor"
			}
			advice = append(advice, fmt.Sprintf("%d %s %s. %s.", fit.machines, unit, room, action))
		}
		reason.VariantAdvice = append(advice, reason.VariantAdvice...)
		p.out.Reasons[j.v.ID] = reason
	}
	return slots
}

// adviseEarlierGPU names a different device shape that starts sooner under
// the current plan. It uses the same status advice as authoring opportunities.
func (p *pass) adviseEarlierGPU(chosen *route, routes []*route) {
	if chosen.width == 0 {
		return
	}
	var first *route
	for _, r := range routes {
		if r.width == 0 || (r.width == 1) == (chosen.width == 1) || !r.known || r.fence != nil {
			continue
		}
		if !r.startable() && (!chosen.known || !r.start.Before(chosen.start)) {
			continue
		}
		if first == nil || r.start.Before(first.start) {
			first = r
		}
	}
	if first == nil {
		return
	}
	when := "sooner at " + first.start.Format("2006-01-02 15:04 MST")
	if first.startable() {
		when = "now"
	}
	id := chosen.j.v.ID
	reason := p.out.Reasons[id]
	reason.VariantAdvice = append(reason.VariantAdvice, fmt.Sprintf("Can start %s on %s with %s.", when, first.m.v.ID, first.placement(endedBy(first.start))))
	p.out.Reasons[id] = reason
}

func (p *pass) opportunities(j *job, m *machine) []opportunity {
	if m.block != nil || m.cpu <= 0 || m.slack("ram", nil) <= 0 {
		return nil
	}
	kind := m.v.Inventory.Kind
	policyAllow, limited := p.s.Policy.Allow[j.v.Project]
	if limited && !slices.Contains(policyAllow, m.v.ID) {
		return nil
	}
	jobView := *j.v
	candidate := *j
	candidate.v = &jobView
	hostPin := (jobView.PinHost != "" && jobView.PinHost != m.v.ID) ||
		(jobView.Allowed != nil && !slices.Contains(jobView.Allowed, m.v.ID)) || slices.Contains(jobView.Excluded, m.v.ID)
	jobView.PinHost, jobView.PinDevice, jobView.Allowed, jobView.Excluded = "", "", nil, nil
	matching := map[string]bool{}
	var out []opportunity
	for vi, v := range j.v.Variants {
		if _, ok := m.v.Inventory.Lane(v.Target); !ok {
			continue
		}
		platform := v.Target.Platform
		matching[platform] = true
		e := p.estimate(j, vi, m)
		r := p.evaluateVariant(&candidate, vi, m, &v, e)
		if hostPin || j.v.PinDevice != "" {
			if r.startable() && !p.evaluate(j, vi, m).startable() {
				out = p.addOpportunities(out, r, restrictivePin, "Relax the job's host or device pin if the "+platform+" route is portable", false)
				continue
			}
		}
		// Recheck the declared host bound with only that bound relaxed.
		// A learned estimate that differs from the declaration stays intact.
		free := uint64(m.slack("ram", nil))
		declaredTooLarge := e.DeclaredHost && e.PeakHost > free
		if hostPin || j.v.PinDevice != "" || v.MinHostBytes <= m.v.Inventory.RAMBytes && !declaredTooLarge {
			continue
		}
		v.MinHostBytes = 0
		if declaredTooLarge {
			e.PeakHost = free
		}
		if r := p.evaluateVariant(j, vi, m, &v, e); r.startable() {
			out = p.addOpportunities(out, r, declaredMemory, fmt.Sprintf("Measure the %s workload and lower its declaration only if it fits in %s of allocatable RAM", platform, gib(int64(free))), false)
		}
	}
	for _, platform := range kind.Platforms {
		if matching[platform] {
			continue
		}
		for vi, source := range j.v.Variants {
			v := source
			v.Target = contract.ExecutionTarget{OS: kind.OS, Arch: kind.Arch, Platform: platform}
			// Carry the declared size across the port. When no device size is
			// declared, a cold discrete run takes one card's live reach.
			v.Cards = 1
			v.MinDeviceBytes = max(v.MinDeviceBytes, v.FirstRunDevice)
			card := v.MinDeviceBytes
			cardSource := contract.MemoryDeclared
			if card == 0 && platform != "cpu" && !m.unified {
				cardSource = contract.MemoryCapacity
			}
			e := contract.Estimate{Cores: float64(v.CPUCores), PeakHost: v.FirstRunHost, PeakCard: card, CardSource: cardSource,
				Duration: contract.Unknown, Spread: contract.Unknown, Setup: contract.Unknown}
			switch {
			case platform == "cpu":
				v.Cards, v.MinDeviceBytes = 0, 0
				v.Exclusive = source.Exclusive && source.Cards == 0
				e.PeakCard = 0
				device := max(v.FirstRunDevice, source.MinDeviceBytes)
				e.PeakHost += min(device, ^uint64(0)-e.PeakHost)
			case m.unified:
				e.PeakCard = 0
				e.PeakHost += min(v.MinDeviceBytes, ^uint64(0)-e.PeakHost)
				v.MinDeviceBytes = 0
			}
			e.PeakHost = max(e.PeakHost, v.MinHostBytes)
			on := m
			diskWait := platform != "cpu" && m.disk < clampBytes(v.MinScratch)
			if diskWait && m.diskCeil >= clampBytes(v.MinScratch) {
				// Check the port once disk room returns. Conditional advice
				// never becomes an idle-while-waiting slot.
				withDisk := *m
				withDisk.disk = withDisk.diskCeil
				on = &withDisk
			}
			r := p.evaluateVariant(&candidate, vi, on, &v, e)
			if !r.startable() {
				continue
			}
			action := "Add and test a variant targeting " + platform
			if hostPin || j.v.PinDevice != "" && platform != "cpu" {
				action += " and relax its pin"
			}
			n := len(out)
			out = p.addOpportunities(out, r, missingVariant, action, diskWait)
			if len(out) > n {
				break
			}
		}
	}
	return out
}

func (p *pass) addOpportunities(out []opportunity, r *route, code, action string, diskWait bool) []opportunity {
	if len(r.devices) == 0 {
		return append(out, opportunity{code: code, action: action, slot: "cpu"})
	}
	alternative := *r
	seen := map[string]bool{}
	for set := range cardSets(r.m.freeCards(r, nil), r.width) {
		alternative.devices = cardIDs(set)
		if f, _ := p.refusingFence(&alternative, p.now); f != nil {
			continue
		}
		for _, d := range set {
			id := d.d.ID
			if seen[id] {
				continue
			}
			seen[id] = true
			a := opportunity{code: code, action: action, slot: id, diskWait: diskWait}
			if code == missingVariant {
				a.platform = r.v.Target.Platform
				a.idle = !slices.ContainsFunc(r.m.holders, func(h *holder) bool { return slices.Contains(h.devices, id) })
				a.slack = r.m.slack("ram", nil) - r.host
				if d.pool != nil {
					a.slack = min(a.slack, r.m.slack(id, nil)-r.cardPeak(d.pool))
				}
			}
			out = append(out, a)
		}
	}
	return out
}
