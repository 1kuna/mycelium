package plan

import (
	"cmp"
	"slices"

	"mycelium/v7/contract"
)

type idleSlot struct {
	device *device
	report contract.DeviceFit
	ledger contract.IdleSlot
	idle   bool
}

// Diagnose all slots against the same residual room, rank and admission
// rules as starts. Keep a separate time ledger for allocations with spare
// shares, since a card can have room for another job while in use.
func (p *pass) idle(opportunities map[*machine]map[string]contract.IdleSlot) ([]contract.IdleSlot, []contract.DeviceFit) {
	var ledger []contract.IdleSlot
	var reports []contract.DeviceFit
	for _, m := range p.machines {
		if m.memoryUnavailable() && m.block.Code == contract.ReasonMachineSilent {
			continue
		}
		slot := func(id string, d *device, idle bool) idleSlot {
			return idleSlot{device: d, idle: idle, report: contract.DeviceFit{Machine: m.v.ID, Slot: id}}
		}
		slots := []idleSlot{slot("cpu", nil, m.cpu > 0)}
		for _, d := range m.devices {
			if d.off != "" || d.d.Platform == "cpu" || !d.d.Unified && d.pool == nil {
				continue
			}
			used := slices.ContainsFunc(m.holders, func(h *holder) bool { return slices.Contains(h.devices, d.d.ID) })
			slots = append(slots, slot(d.d.ID, d, !used))
		}
		for _, j := range p.order {
			if j.started != nil {
				continue
			}
			var routes []*route
			for vi := range j.v.Variants {
				routes = append(routes, p.routeNow(j, vi, m))
			}
			for i := range slots {
				p.inspectSlot(&slots[i], j, routes)
			}
		}
		for i := range slots {
			s := &slots[i]
			opportunity := opportunities[m][s.report.Slot]
			switch {
			case m.memoryUnavailable(): // the reading is missing, so no slot can be called idle by mistake
			case s.ledger.Job != "" && (!s.ledger.Legitimate || !opportunity.Opportunity):
				ledger = append(ledger, s.ledger)
			case opportunity.Opportunity:
				ledger = append(ledger, opportunity)
			}
			// Without a memory reading only the reason is worth reporting.
			if s.idle && (!m.memoryUnavailable() || s.report.Reason != "") {
				for i := range p.out.Capacity {
					a := &p.out.Capacity[i]
					if a.Machine == m.v.ID && slices.Contains(a.Slots, s.report.Slot) {
						s.report.Change = a
						break
					}
				}
				reports = append(reports, s.report)
			}
		}
	}
	return ledger, reports
}

// The first defect wins in rank order, even on an occupied card with
// spare room. Legacy plans stopped at the first physically fitting job.
func (s *idleSlot) ledgerFinal(legacy bool) bool {
	return s.ledger.Job != "" && (legacy || !s.ledger.Legitimate)
}

func (p *pass) inspectSlot(s *idleSlot, j *job, routes []*route) {
	if len(routes) == 0 || s.ledgerFinal(j.v.LegacyPlan) && (!s.idle || s.report.Job != "") {
		return
	}
	m := routes[0].m
	platform := "cpu"
	if s.device != nil {
		platform = s.device.d.Platform
	}
	var best *route
	physical := false
	for _, r := range routes {
		if (r.v.Cards == 0) != (s.device == nil) || r.v.Target.Platform != platform {
			continue
		}
		onSlot := s.device == nil || slices.Contains(r.cands, s.device)
		fits := onSlot && r.ruled == "" && (s.device == nil || m.cardFree(s.device, r, nil))
		onRoom := fits && r.fits
		if fits && r.block != nil {
			_, onRoom = m.fit(r, nil)
		}
		if onRoom && r.startable() && (s.device == nil || slices.Contains(r.devices, s.report.Slot) ||
			slices.Contains(p.opportunityCards(r), s.device)) {
			best, physical = r, true
			break
		}
		if best == nil || onRoom && !physical || r.ruled == "" && best.ruled != "" {
			best, physical = r, onRoom
		}
	}
	// An unrelated CPU command cannot explain an idle accelerator. Policy
	// and upstream dependencies also survive adding another backend.
	if best == nil && (s.device == nil || !slices.ContainsFunc(routes, func(r *route) bool { return r.v.Cards > 0 })) {
		return
	}
	if !j.v.LegacyPlan && j.v.Reason == nil && j.v.Ready && s.roomy(m) {
		s.report.Reason = contract.NearerIdleReason(s.report.Reason, p.idleReason(s, j, best, physical))
	}
	if why := p.s.Policy.MachineRestriction(j.v.Project, j.v.Class, m.v.ID); why != "" {
		s.addObstacle(j, contract.DeviceConstraint, "", why)
		return
	}
	switch {
	case j.v.Reason != nil:
		r := j.v.Reason
		s.addObstacle(j, contract.DeviceConstraint, r.Code, cmp.Or(r.Detail, r.Clears))
	case !j.v.Ready:
		s.addObstacle(j, contract.DeviceDependency, contract.ReasonUpstream, p.out.Reasons[j.v.ID].Detail)
	case best == nil:
		detail := "no variant for " + platform
		if j.v.PinnedOff(m.v.ID, s.report.Slot) {
			detail += "; placement is also restricted"
		}
		s.addObstacle(j, contract.DeviceBackend, missingVariant, detail)
	default:
		p.inspectFit(s, best, physical)
	}
}

// roomy reports a slot with enough left to be worth measuring: an unused
// device, or a whole core.
func (s *idleSlot) roomy(m *machine) bool {
	return s.idle && (s.device != nil || m.cpu >= 1)
}

// idleReason names what kept ready job j off the slot. r is its best route
// there, or nil when no variant uses the slot's backend.
func (p *pass) idleReason(s *idleSlot, j *job, r *route, physical bool) string {
	if r == nil {
		return contract.IdleOtherGPU
	}
	m := r.m
	kind := m.v.Inventory.Kind
	switch {
	case r.v.Target.OS != kind.OS || r.v.Target.Arch != kind.Arch:
		return contract.CapacityVariant
	case p.s.Policy.MachineRestriction(j.v.Project, j.v.Class, m.v.ID) != "", j.v.PinnedOff(m.v.ID, s.report.Slot):
		return contract.CapacityPin
	case r.ruled != "":
		return contract.IdleRequirement
	case r.block != nil && r.diskBlocked:
		return contract.CapacityDisk
	case r.block != nil && m.startHeld && r.block.Code == contract.ReasonWaitingForRoom:
		return contract.CapacityMemory
	case r.block != nil:
		return r.block.Code
	case p.limit(j) != "":
		return contract.ReasonProjectLimit
	case !physical:
		switch {
		case m.slack("ram", nil) < r.host:
			return contract.CapacityMemory
		case m.cpu+1e-9 < r.cores:
			return contract.IdleCores
		case r.jobSlot && m.jobSlots < 1 && m.v.DarwinCleanupDetail() != "":
			return contract.CapacityDarwinCleanup
		}
		return contract.IdleDevice
	case r.missing != nil:
		return contract.ReasonPreparing
	case r.fence != nil:
		return contract.ReasonBehindHigher
	}
	switch code := p.out.Reasons[j.v.ID].Code; code {
	case contract.ReasonFasterElsewhere, contract.ReasonPreparing, contract.ReasonReleasing, contract.ReasonRetrying:
		return code
	}
	if s.device != nil && !slices.Contains(r.devices, s.report.Slot) && !slices.Contains(p.opportunityCards(r), s.device) {
		return contract.ReasonBehindHigher
	}
	return contract.IdleSeemedToFit
}

func (p *pass) inspectFit(s *idleSlot, r *route, physical bool) {
	j := r.j
	reason := p.out.Reasons[j.v.ID]
	kind, code, detail := contract.DeviceDefect, reason.Code, "the job fits but has no planned start"
	switch reason.Code {
	case contract.ReasonFasterElsewhere:
		kind, detail = contract.DeviceProtected, "waiting for the predicted earlier result on "+reason.Machine
	case contract.ReasonPreparing:
		kind, detail = contract.DeviceDependency, cmp.Or(reason.Detail, reason.Clears)
	case contract.ReasonReleasing, contract.ReasonRetrying:
		kind, detail = contract.DeviceProtected, cmp.Or(reason.Detail, reason.Clears)
	}
	switch {
	case r.ruled != "":
		kind, code, detail = contract.DeviceConstraint, "", r.ruled
		if r.staticShortage {
			kind = contract.DeviceShortage
		}
	case r.block != nil:
		kind, code, detail = contract.DeviceConstraint, r.block.Code, cmp.Or(r.block.Detail, r.block.Clears)
		if r.diskBlocked || r.m.startHeld && r.block.Code == contract.ReasonWaitingForRoom {
			kind = contract.DeviceShortage
		}
	case p.limit(j) != "":
		kind, code, detail = contract.DeviceConstraint, contract.ReasonProjectLimit, p.limit(j)
	case !physical:
		kind, code, detail = contract.DeviceShortage, contract.ReasonWaitingForRoom, short(r)
		if s.device != nil {
			switch {
			case j.v.PinDevice != "" && j.v.PinDevice != s.report.Slot:
				kind, code, detail = contract.DeviceConstraint, "", "pinned to "+j.v.PinDevice
			case s.device.off == "" && !slices.Contains(r.cands, s.device), !r.m.cardFree(s.device, r, nil):
				detail = "this device cannot supply the required device memory or exclusive access"
			}
		}
	case r.missing != nil:
		kind, code, detail = contract.DeviceDependency, contract.ReasonPreparing, "the environment must be prepared"
	case r.fence != nil:
		kind, code, detail = contract.DeviceProtected, contract.ReasonBehindHigher, "behind "+r.fence.head.v.ID
	case s.device != nil && !slices.Contains(r.devices, s.report.Slot) && !slices.Contains(p.opportunityCards(r), s.device):
		kind, code, detail = contract.DeviceProtected, contract.ReasonBehindHigher, "the device is held for a higher-ranked start"
	default:
		if s.report.Job == "" {
			s.report.Job = j.v.ID
		}
	}
	s.addObstacle(j, kind, code, detail)
	if physical && !s.ledgerFinal(j.v.LegacyPlan) {
		if r.block != nil {
			reason = *r.block
		}
		legitimate := kind != contract.DeviceDefect && (reason.Owner != contract.OwnerMycelium || reason.By != nil && reason.By.After(p.now))
		if s.ledger.Job != "" && legitimate {
			return
		}
		s.ledger = contract.IdleSlot{Machine: s.report.Machine, Slot: s.report.Slot, Job: j.v.ID, Code: code, Legitimate: legitimate}
	}
}

func (s *idleSlot) addObstacle(j *job, kind, code, detail string) {
	if s.idle && !slices.ContainsFunc(s.report.Obstacles, func(o contract.DeviceObstacle) bool { return o.Kind == kind }) {
		s.report.Obstacles = append(s.report.Obstacles, contract.DeviceObstacle{Kind: kind, Job: j.v.ID, Code: code, Detail: detail})
	}
}
