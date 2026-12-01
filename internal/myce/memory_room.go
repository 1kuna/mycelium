package myce

import (
	"time"
)

// Resolve the optional configured limit and retain any stricter worker limit
// until the worker acknowledges the change. A pending acknowledgement affects
// readiness, while admission can still spend room within both limits.
func (q *Queue) resolveHostAllowance(m *Machine) {
	m.EffectiveHostMemoryBudgetGB, m.HostMemoryDerivation, m.HostMemoryPolicyMismatch = 0, nil, false
	policy := q.s.HostMaintenance[hostID(m)].MemoryBudget
	m.hostMemoryAllowanceActive = false
	if policy != nil {
		budget, derivation := q.measuredHostMemoryBudget(m, *policy)
		m.EffectiveHostMemoryBudgetGB, m.HostMemoryDerivation = budget.GiB, derivation
		m.hostMemoryAllowanceActive = budget.GiB > 0 || budget.Measured
	}
	for _, w := range q.s.Machines {
		if hostID(w) != hostID(m) || w.Gone || w.Replacement != nil {
			continue
		}
		if policy != nil && (w.HostMemoryBudgetMeasured != policy.Measured || !policy.Measured && w.HostMemoryBudgetGB != policy.GiB) {
			m.HostMemoryPolicyMismatch = true
		}
		if (w.HostMemoryBudgetGB > 0 || w.HostMemoryBudgetMeasured) && (!m.hostMemoryAllowanceActive || w.HostMemoryBudgetGB < m.EffectiveHostMemoryBudgetGB) {
			m.EffectiveHostMemoryBudgetGB = w.HostMemoryBudgetGB
			m.hostMemoryAllowanceActive = true
		}
	}
	allowance, _ := hostMemoryAllowance(m.EffectiveHostMemoryBudgetGB)
	m.HostMemoryAllowanceBytes = allowance.Bytes
	m.HostMemoryQualification = ""
	if allowance.Bytes > 0 {
		m.HostMemoryQualification = "UNQUALIFIED"
	}
}

type hostLiveReading struct {
	capacity, available, physical, margin float64
	raw                                   *float64
	known                                 bool
	at                                    time.Time
}

// hostLiveCapacity takes the limiting sibling's physical arm, preserving
// its raw reading and margin as a pair. Available is the lowest legacy
// admission reading across the siblings.
func (q *Queue) hostLiveCapacity(m *Machine) hostLiveReading {
	limiting := q.workerLiveReading(m, m)
	for _, w := range q.s.Machines {
		if w == m || hostID(w) != hostID(m) || w.Gone || w.Replacement != nil {
			continue
		}
		r := q.workerLiveReading(m, w)
		available, known, at := min(limiting.available, r.available), limiting.known && r.known, minTime(limiting.at, r.at)
		if r.capacity < limiting.capacity {
			limiting = r
		}
		limiting.available, limiting.known, limiting.at = available, known, at
	}
	return limiting
}

// Unknown capacity is zero room for admission, but is not measured pressure
// that authorizes interrupting an execution.
func (q *Queue) workerLiveMemoryReading(m, w *Machine) (live float64, known bool) {
	r := q.workerLiveReading(m, w)
	return r.capacity, r.known
}

func (q *Queue) workerLiveReading(m, w *Machine) hostLiveReading {
	return q.hostReading(m, w, func() bool {
		now := q.clock.Now()
		return q.workerFresh(w, now) && q.hostHealthEvidenceValid(w, now)
	})
}

func (q *Queue) hostReading(m, w *Machine, fresh func() bool) hostLiveReading {
	r := hostLiveReading{known: w.HostMemoryMeasured && w.HostMemoryError == "", at: w.LastSeen}
	if w.CapabilityProfile != nil {
		r.physical = float64(w.CapabilityProfile.SystemMemoryBytes) / (1 << 30)
	}
	r.margin = q.pooledKeep(m)
	o := w.MemoryObservation
	if validHostMemoryObservation(o) {
		r.physical = o.TotalGB
		r.margin = max(r.margin, o.ReserveGB)
	}
	if !r.known {
		return r
	}
	r.available = w.HostAvailableMemoryGB
	r.capacity = r.available
	if validHostMemoryObservation(o) {
		raw := o.TotalGB - o.UsedGB
		r.raw, r.capacity = &raw, min(r.available, raw-r.margin)
	} else if gate := w.HostRAMGate; gate != nil && !gate.Unavailable {
		raw := gate.RawGB
		r.margin = max(r.margin, raw-r.available)
		r.raw, r.capacity = &raw, min(r.available, raw-r.margin)
	} else {
		// An older worker's reading already deducts its reserve. When
		// the raw sample is absent, the launch gate still checks keep.
		r.margin = 0
	}
	if hostHasUnifiedCUDA(m) && (!validHostMemoryObservation(o) || r.physical <= 0 ||
		w.CapabilityProfile == nil || w.CapabilityProfile.SystemMemoryBytes == 0 || !fresh()) {
		r.capacity, r.known, r.raw = min(r.capacity, 0), false, nil
	}
	return r
}

func (s hostMemorySample) freshAt(now time.Time) bool {
	_, fresh := s.hostGrowth(now)
	return fresh
}

// hostMemoryRoom is the rule itself for target m: live capacity (less its one
// margin) less outstanding growth, within the enforced arm, which is the
// allowance workers enforce at launch less every charge, lowered to the
// interactive host's measured owner cap.
func (q *Queue) hostMemoryRoom(m *Machine, capacity, reserved, growth float64) float64 {
	if m.hostMemoryAllowanceActive {
		allowance := m.EffectiveHostMemoryBudgetGB
		capacity = min(capacity, allowance-max(0, reserved-growth))
	}
	return q.sharedHostRoom(m, capacity-growth, reserved)
}

// hostMemoryTerms is target m's rule as status reports it: capacity is room
// plus charges, so the three terms always add up. Nil when the live reading
// is unknown.
func (q *Queue) hostMemoryTerms(m *Machine) *HostMemoryTerms {
	if usesMeasuredRAM(m) {
		return m.HostMemory
	}
	l := q.hostMemoryLedgers[m.ID]
	if l == nil || !m.HostMemoryMeasured || m.HostMemoryError != "" {
		return nil
	}
	return &HostMemoryTerms{
		PhysicalGB: l.PhysicalGB, RawAvailableGB: l.RawAvailableGB, MarginGB: l.MarginGB,
		CapacityGB: l.SignedRoomGB + l.ReservedGB, ChargedGB: l.ReservedGB, RoomGB: l.SignedRoomGB,
		AvailableGB: l.AvailableGB, LiveGB: l.CapacityGB, PendingGB: l.GrowthGB, AllowanceGB: l.AllowanceGB, AllowanceSource: q.hostMemoryAllowanceSource(m),
		OwnersHoldGB: l.OwnersHoldGB, OwnersPeakGB: l.OwnersPeakGB, OwnersWindow: l.OwnersWindow,
	}
}

func (q *Queue) hostMemoryAllowanceSource(m *Machine) string {
	if !m.hostMemoryAllowanceActive {
		return ""
	}
	policy := q.s.HostMaintenance[hostID(m)]
	if policy.SharedHost != nil {
		return "shared_host"
	}
	if policy.MemoryBudget != nil && policy.MemoryBudget.ManualOverride &&
		m.EffectiveHostMemoryBudgetGB == policy.MemoryBudget.GiB {
		return "manual_override"
	}
	return "worker_acknowledgement"
}

// hostRoomAfter is target m's signed room once jobs and slots release.
func (q *Queue) hostRoomAfter(m *Machine, jobs []*Job, slots []*ModelSlot) float64 {
	room, released := m.FreeHostMemoryGB-m.hostReservationDebtGB, map[any]bool{}
	for _, j := range jobs {
		if !released[j] {
			released[j], room = true, room+q.jobRelease(m, j)
		}
	}
	for _, s := range slots {
		if !released[s] {
			released[s], room = true, room+q.slotRelease(m, s)
		}
	}
	return room
}

func (q *Queue) jobRelease(m *Machine, j *Job) float64 {
	owner := q.planningAllocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices)
	if owner == nil || hostID(owner) != hostID(m) || !batchReservesCapacity(j) {
		return 0
	}
	if usesMeasuredRAM(m) {
		if m.HostMemory == nil {
			return 0
		}
		if a := sampledPoolAttempt(owner, "ram", Execution{ID: j.ID, Attempt: j.Attempt}, j.Session); a != nil && a.CommitmentGB != nil && owner.ID == m.ID {
			return *a.CommitmentGB
		}
		if measuredLinuxRAM(m) {
			return q.unsampledRAMCommitment(j, owner)
		}
		return expectedRAM(j, owner)
	}
	return q.hostJobCharge(j)
}

func (q *Queue) slotRelease(m *Machine, s *ModelSlot) float64 {
	owner := slotMachine(q.s.Machines[s.Machine], s)
	if owner == nil || hostID(owner) != hostID(m) || !slotReservesMemory(s) {
		return 0
	}
	if usesMeasuredRAM(m) && m.HostMemory == nil {
		return 0
	}
	model, _ := q.model(s.Model)
	return hostNeed(owner, model.MemoryGB, model.HostMemoryGB)
}

// afterReleases projects target m once jobs and slots release: CPU and RAM.
func (q *Queue) afterReleases(m *Machine, jobs []*Job, slots []*ModelSlot) Machine {
	projected := q.cpuAfterReleases(m, jobs, slots, 0)
	room := q.hostRoomAfter(m, jobs, slots)
	projected.FreeHostMemoryGB, projected.hostReservationDebtGB = max(0, room), max(0, -room)
	return projected
}
