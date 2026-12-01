package myce

import (
	"slices"
	"time"
)

const measuredDarwinMemoryCapability = "measured_darwin_memory_v1"
const measuredLinuxRAMCapability = "measured_linux_ram_v1"
const measuredLinuxRAMHeader = "X-Myce-Measured-Linux-RAM"

func measuredDarwinMemory(m *Machine) bool {
	return m != nil && machineTarget(m).OS == "darwin" && darwinStopKeep(m) > 0 &&
		slices.Contains(m.Capabilities, measuredDarwinMemoryCapability)
}

func (q *Queue) dedicatedDarwinMemory(m *Machine) bool {
	return measuredDarwinMemory(m) && !ownerGated(m) &&
		q.s.HostMaintenance[hostID(m)].role() == hostRoleNode
}

func measuredLinuxRAM(m *Machine) bool {
	return m != nil && machineTarget(m).OS == "linux" &&
		m.MemoryContainment != nil && m.MemoryContainment.State == "available" &&
		slices.Contains(m.Capabilities, measuredLinuxRAMCapability)
}

func usesMeasuredRAM(m *Machine) bool {
	return measuredDarwinMemory(m) || measuredLinuxRAM(m)
}

func measuredRAMOffer(m *Machine, n ResourceNeeds) bool {
	return measuredDarwinMemory(m) || n.cpuOnly() && measuredLinuxRAM(m) ||
		!n.cpuOnly() && measuredXPUCard(m) && (len(m.groupMembers) == 0 || measuredXPUGroup(m))
}

func expectedRAM(j *Job, m *Machine) float64 {
	if pooledMemory(j) {
		return max(memoryPools(j).RAM.TypicalGB, minimumHostMemoryGB)
	}
	return max(minimumHostMemoryGB, hostNeed(m, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB))
}

func measuredRAMCommitment(j *Job, m *Machine, s hostMemorySample, now time.Time) (commitment, hold float64) {
	footprint := s.footprintGB
	if m != nil && machineTarget(m).OS == "linux" {
		// Cgroup telemetry reports anon, shmem and kernel. For XPU it also
		// includes the driver's out-of-cgroup system memory.
		footprint = s.gb
	}
	commitment = max(expectedRAM(j, m), s.peakGB, footprint)
	if s.freshAt(now) {
		return commitment, commitment - footprint
	}
	return commitment, commitment
}

func attemptRAMCommitment(j *Job, m *Machine, s hostMemorySample, now time.Time, legacyNeed float64) (commitment, hold float64) {
	if pooledMemory(j) && memoryPools(j).MeasuredRAM {
		return measuredRAMCommitment(j, m, s, now)
	}
	return pooledHostCharge(j, m, s, now, legacyNeed)
}

func (q *Queue) unsampledRAMCommitment(j *Job, owner *Machine) float64 {
	commitment, _ := attemptRAMCommitment(j, owner, hostMemorySample{}, q.clock.Now(), hostNeed(owner, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB))
	return commitment
}

func sampledPoolAttempt(m *Machine, name string, e Execution, session string) *MemoryShadowAttempt {
	if m.Session == session {
		if pool := memoryPoolReading(m, name); pool != nil {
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

func (q *Queue) freshMemoryPools(m *Machine, now time.Time) bool {
	r := m.MemoryShadow
	return r != nil && r.stopForecast && r.sampleAge >= 0 && !r.sampledAt.IsZero() &&
		!now.Before(r.sampledAt) && now.Sub(r.sampledAt) < r.freshFor && q.workerFresh(m, now)
}

func (q *Queue) applyMeasuredRAMRoom(m *Machine) {
	m.FreeHostMemoryGB, m.HostMemoryInUseGB, m.hostReservationDebtGB, m.HostMemory = 0, 0, 0, nil
	pool := memoryPoolReading(m, "ram")
	now := q.clock.Now()
	if !q.freshMemoryPools(m, now) || pool == nil || pool.SlackGB == nil || pool.FreeGB == nil ||
		!m.HostMemoryMeasured || m.HostMemoryError != "" {
		return
	}
	// The sample already accounts for represented attempts, including their
	// high-water and remaining growth. A new offer can spend this sample only
	// once. Unconfirmed releases never create free room.
	keep := max(q.pooledKeep(m), pool.KeepGB)
	linux := measuredLinuxRAM(m)
	extra, residentModel := 0.0, 0.0
	for _, o := range q.hostObligations(hostID(m)) {
		r := o.Result
		if o.Call != nil || o.Launch != nil || o.Preparation {
			continue
		}
		if o.Engine != nil {
			if slot := q.s.ModelSlots[slotKey(o.Engine.Machine, o.Engine.Model, o.Engine.Device)]; slot != nil {
				model, _ := q.model(slot.Model)
				need := hostNeed(slotMachine(q.s.Machines[slot.Machine], slot), model.MemoryGB, model.HostMemoryGB)
				if slot.State == "loading" {
					extra += need
				} else {
					residentModel += need
				}
			}
			continue
		}
		if r.Machine == m.ID && sampledPoolAttempt(m, "ram", r.Execution, r.Session) != nil {
			continue
		}
		if j := q.s.Jobs[r.ID]; j != nil && j.Machine == r.Machine && j.Attempt == r.Attempt && j.Session == r.Session && batchReservesCapacity(j) {
			if linux {
				owner := q.planningAllocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices)
				extra += q.unsampledRAMCommitment(j, owner)
			} else {
				extra += expectedRAM(j, m)
			}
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
	physical := q.hostLiveCapacity(m)
	if linux && !physical.known {
		return
	}
	if linux {
		// A sibling can have the limiting physical sample. All of this
		// worker's unspent commitments still apply to that same RAM.
		room = min(room, physical.capacity-pool.HeldGB-extra)
	}
	m.FreeHostMemoryGB, m.HostMemoryInUseGB, m.hostReservationDebtGB = max(0, room), committed, max(0, -room)
	m.HostMemory = &HostMemoryTerms{
		PhysicalGB: physical.physical, RawAvailableGB: &raw,
		MarginGB: keep, CapacityGB: room + committed, ChargedGB: committed, RoomGB: room,
		AvailableGB: raw - keep, LiveGB: raw - keep, PendingGB: pool.HeldGB + extra,
		AllowanceGB: m.EffectiveHostMemoryBudgetGB, AllowanceSource: q.hostMemoryAllowanceSource(m),
	}
}
