package plan

import (
	"fmt"
	"slices"

	"mycelium/v7/contract"
)

const (
	missingVariant = "missing_variant"
	restrictivePin = "restrictive_pin"
	declaredMemory = "declared_memory"
)

type opportunity struct {
	code, action, slot string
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
			contract.ReasonMachineSilent, contract.ReasonMachineOff, contract.ReasonOwnerBusy, contract.ReasonFasterElsewhere:
		default:
			continue
		}
		counts := map[string]int{}
		for _, m := range p.machines {
			actions := map[string]bool{}
			for _, a := range p.opportunities(j, m) {
				actions[a.action] = true
				if slots[m] == nil {
					slots[m] = map[string]contract.IdleSlot{}
				}
				if _, seen := slots[m][a.slot]; !seen {
					slots[m][a.slot] = contract.IdleSlot{Machine: m.v.ID, Slot: a.slot, Job: j.v.ID, Code: a.code, Opportunity: true}
				}
			}
			for action := range actions {
				counts[action]++
			}
		}
		var advice []string
		for _, action := range sortedKeys(counts) {
			n := counts[action]
			unit := "machines have"
			if n == 1 {
				unit = "machine has"
			}
			advice = append(advice, fmt.Sprintf("%d %s unused capacity. %s", n, unit, action))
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
		(jobView.Allowed != nil && !slices.Contains(jobView.Allowed, m.v.ID))
	jobView.PinHost, jobView.PinDevice, jobView.Allowed = "", "", nil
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
				out = p.addOpportunities(out, r, restrictivePin, "Relax the job's host or device pin if the "+platform+" route is portable.")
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
			out = p.addOpportunities(out, r, declaredMemory, fmt.Sprintf("Measure the %s workload and lower its declaration only if it fits in %s of allocatable RAM.", platform, gib(int64(free))))
		}
	}
	for _, platform := range kind.Platforms {
		if matching[platform] {
			continue
		}
		for vi, source := range j.v.Variants {
			v := source
			v.Target = contract.ExecutionTarget{OS: kind.OS, Arch: kind.Arch, Platform: platform}
			// Carry the declared size across the port. A new backend has no
			// measured card peak, so check the compatible card set whole.
			v.Cards = 1
			v.MinDeviceBytes = max(v.MinDeviceBytes, v.FirstRunDevice)
			e := contract.Estimate{Cores: float64(v.CPUCores), PeakHost: v.FirstRunHost, PeakCard: contract.WholeCard,
				Duration: contract.Unknown, Spread: contract.Unknown, Setup: contract.Unknown}
			switch {
			case platform == "cpu":
				v.Cards, v.MinDeviceBytes = 0, 0
				v.Exclusive = source.Exclusive && source.Cards == 0
				e.PeakHost += max(v.FirstRunDevice, source.MinDeviceBytes)
			case m.unified:
				e.PeakHost += v.MinDeviceBytes
				v.MinDeviceBytes = 0
			}
			e.PeakHost = max(e.PeakHost, v.MinHostBytes)
			r := p.evaluateVariant(&candidate, vi, m, &v, e)
			if !r.startable() {
				continue
			}
			action := "Add and test a variant targeting " + platform
			if hostPin || j.v.PinDevice != "" && platform != "cpu" {
				action += " and relax its pin"
			}
			n := len(out)
			out = p.addOpportunities(out, r, missingVariant, action+".")
			if len(out) > n {
				break
			}
		}
	}
	return out
}

func (p *pass) addOpportunities(out []opportunity, r *route, code, action string) []opportunity {
	if len(r.devices) == 0 {
		return append(out, opportunity{code, action, "cpu"})
	}
	alternative := *r
	seen := map[string]bool{}
	for set := range cardSets(r.m.freeCards(r, nil), r.width) {
		alternative.devices = cardIDs(set)
		if alternative.refusingFence(p.now) != nil {
			continue
		}
		for _, id := range alternative.devices {
			if !seen[id] {
				out = append(out, opportunity{code, action, id})
				seen[id] = true
			}
		}
	}
	return out
}
