package myce

import "time"

func expectedRAM(j *Job, m *Machine) float64 {
	if pooledMemory(j) {
		return max(memoryPools(j).RAM.TypicalGB, minimumHostMemoryGB)
	}
	return max(minimumHostMemoryGB, hostNeed(m, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB))
}

func measuredRAMCommitment(j *Job, m *Machine, s hostMemorySample, now time.Time) (commitment, hold float64) {
	commitment = max(expectedRAM(j, m), s.peakGB, s.footprintGB)
	if s.freshAt(now) && s.footprintGB > 0 {
		return commitment, commitment - s.footprintGB
	}
	return commitment, commitment
}

func darwinPoolAttempt(m *Machine, e Execution, session string) *MemoryShadowAttempt {
	if m.Session == session {
		if pool := memoryPoolReading(m, "ram"); pool != nil {
			for i := range pool.Attempts {
				a := &pool.Attempts[i]
				if a.ID == e.ID && a.Attempt == e.Attempt {
					return a
				}
			}
		}
	}
	return nil
}

func (q *Queue) applyMeasuredDarwinRoom(m *Machine) {
	m.FreeHostMemoryGB, m.HostMemoryInUseGB, m.hostReservationDebtGB, m.HostMemory = 0, 0, 0, nil
	report, pool := m.MemoryShadow, memoryPoolReading(m, "ram")
	now := q.clock.Now()
	if report == nil || !report.stopForecast || report.sampleAge < 0 ||
		report.sampledAt.IsZero() || now.Before(report.sampledAt) || now.Sub(report.sampledAt) >= report.freshFor ||
		!q.workerFresh(m, now) || pool == nil || pool.SlackGB == nil || pool.FreeGB == nil ||
		!m.HostMemoryMeasured || m.HostMemoryError != "" {
		return
	}
	// The sample already accounts for represented attempts, including their
	// high-water and remaining growth. A new offer can spend this sample only
	// once. Unconfirmed releases never create free room.
	keep := max(q.pooledKeep(m), pool.KeepGB)
	extra, residentModel := 0.0, 0.0
	for _, o := range q.hostObligations(hostID(m)) {
		r := o.Result
		if o.Call != nil || o.Launch != nil || o.Preparation {
			continue
		}
		if o.Engine != nil {
			if slot := q.s.ModelSlots[slotKey(o.Engine.Machine, o.Engine.Model, o.Engine.Device)]; slot != nil {
				model, _ := q.model(slot.Model)
				need := hostNeed(m, model.MemoryGB, model.HostMemoryGB)
				if slot.State == "loading" {
					extra += need
				} else {
					residentModel += need
				}
			}
			continue
		}
		if darwinPoolAttempt(m, r.Execution, r.Session) != nil {
			continue
		}
		if j := q.s.Jobs[r.ID]; j != nil && j.Machine == r.Machine && j.Attempt == r.Attempt && j.Session == r.Session && batchReservesCapacity(j) {
			extra += expectedRAM(j, m)
		} else {
			// A switched or recovered worker may not see an older
			// custodian. Wait for exact release or a matching footprint.
			return
		}
	}
	committed := pool.CommitmentGB + extra + residentModel
	room := *pool.SlackGB - (keep - pool.KeepGB) - extra
	if m.hostMemoryAllowanceActive {
		room = min(room, m.EffectiveHostMemoryBudgetGB-committed)
	}
	room = q.sharedHostRoom(m, room, committed)
	raw := *pool.FreeGB + pool.KeepGB
	m.FreeHostMemoryGB, m.HostMemoryInUseGB, m.hostReservationDebtGB = max(0, room), committed, max(0, -room)
	m.HostMemory = &HostMemoryTerms{
		PhysicalGB: float64(m.CapabilityProfile.SystemMemoryBytes) / (1 << 30), RawAvailableGB: &raw,
		MarginGB: keep, CapacityGB: room + committed, ChargedGB: committed, RoomGB: room,
		AvailableGB: raw - keep, LiveGB: raw - keep, PendingGB: pool.HeldGB + extra,
		AllowanceGB: m.EffectiveHostMemoryBudgetGB, AllowanceSource: q.hostMemoryAllowanceSource(m),
	}
}
