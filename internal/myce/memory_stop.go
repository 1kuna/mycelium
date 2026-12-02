package myce

import (
	"slices"
	"strings"
	"time"
)

const memoryStopHeader = "X-Myce-Memory-Stop"
const memoryStopProtocol = "memory-stop-v1"
const memoryStopSampleAgeHeader = "X-Myce-Memory-Stop-Sample-Age"

// MY-60 probe 0b-1 (#2204) qualified the unified CUDA footprint across
// device, pinned, managed, malloc and shared CUDA IPC allocations.
const unifiedStopAttributionQualified = true

func usesAttemptStopForecast(m *Machine, pool string) bool {
	return m.MemoryShadow != nil && m.MemoryShadow.stopForecast &&
		(pool != "ram" || !hostHasUnifiedCUDA(m) || unifiedStopAttributionQualified)
}

func (q *Queue) stopShortMemoryPool(m *Machine, received time.Time, period time.Duration) {
	report := m.MemoryShadow
	host := hostID(m)
	now := q.clock.Now()
	if report == nil || !report.stopForecast || m.Gone || m.Leaving || m.Replacement != nil ||
		q.unreported[m.ID] || !q.workerFresh(m, now) || report.sampleAge < 0 {
		return
	}
	at := received.Add(-report.sampleAge)
	if now.Sub(at) >= 2*checkinPeriod(period) || !at.After(q.poolLastStop[host]) {
		return
	}
	xpuHost := m.GPU == "xpu" || slices.ContainsFunc(m.Devices, func(d MachineDevice) bool { return d.Platform == "xpu" })
	for _, pool := range report.Pools {
		cardID, cardPool := strings.CutPrefix(pool.Name, "card/")
		var card *Machine
		if pool.Name != "ram" {
			index := slices.IndexFunc(m.Devices, func(d MachineDevice) bool { return d.ID == cardID && !d.UnifiedMemory })
			if !cardPool || index == -1 {
				continue
			}
			target := m.Devices[index].machine(*m)
			card = &target
		}
		trigger := pool.shortage()
		if trigger == "" || !usesAttemptStopForecast(m, pool.Name) {
			continue
		}
		xpuForecast := trigger == "attempt_forecast" && xpuHost && (card == nil || card.GPU == "xpu")
		ownerOnlyShortage := trigger == "attempt_forecast" && pool.Name == "ram" &&
			*pool.ForecastFreeGB+max(0, pool.OwnersForecastGB-pool.OwnersGB) >= 0
		if trigger == "attempt_forecast" && pool.Name == "ram" && q.dedicatedDarwinMemory(m) && len(pool.Attempts) == 1 {
			// There is no co-resident workload to protect when the one
			// sampled attempt is the only custodian. The native guard has
			// a qualified immediate stop at the reserve. Keep actual
			// shortages actionable, without projecting startup growth or
			// the unattributed OS residual for a queue round trip and grace.
			owners := q.hostObligations(host)
			if len(owners) == 1 && owners[0].Result.Machine == m.ID && owners[0].Result.Session == m.Session &&
				owners[0].Result.ID == pool.Attempts[0].ID && owners[0].Result.Attempt == pool.Attempts[0].Attempt {
				continue
			}
		}
		for _, j := range q.liveJobs() {
			if owner := q.s.Machines[j.Machine]; owner != nil && hostID(owner) == host &&
				j.State == "stopping" && batchReservesCapacity(j) {
				return
			}
		}
		o := shadowObservation{
			candidates:  make(map[Execution]shadowCandidate, len(pool.Attempts)),
			newestFirst: pool.Name == "ram" && hostHasUnifiedCUDA(m),
		}
		production := 0
		for _, a := range pool.Attempts {
			j := q.s.Jobs[a.ID]
			if j == nil || j.Attempt != a.Attempt || j.Machine != m.ID || j.Session != m.Session ||
				j.State != "running" || j.StartedAt == nil || !batchReservesCapacity(j) || card != nil && !batchOnTarget(j, card) {
				continue
			}
			if jobClass(j.Spec) == "production" {
				production++
				if !j.Spec.Resumable {
					continue
				}
			}
			if xpuForecast &&
				(ownerOnlyShortage || pool.FreeGB == nil || a.FootprintGB == nil ||
					a.ExpectedGB <= minimumHostMemoryGB || *a.FootprintGB-a.ExpectedGB <= pool.KeepGB) {
				// Adjacent workers can still report the cold admission charge.
				// Actual reserve crossings use the ordinary victim policy.
				continue
			}
			if !cancelled(j) && !plannedStop(j) {
				o.candidates[Execution{ID: j.ID, Attempt: j.Attempt}] = shadowCandidate{q.priorityMatch(j.Spec).Index, j.Spec.Resumable, *j.StartedAt}
			}
		}
		if o.newestFirst && production < 2 {
			for key := range o.candidates {
				if jobClass(q.s.Jobs[key.ID].Spec) == "production" {
					delete(o.candidates, key)
				}
			}
		}
		a, _, ok := o.victim(pool)
		if !ok {
			continue
		}
		j := q.s.Jobs[a.ID]
		if jobClass(j.Spec) == "production" && production < 2 {
			continue
		}
		stop := PriorityPreemption{Demand: "host/" + host, MemorySample: &memoryStopSample{
			ExpectedGB: a.ExpectedGB, PeakGB: max(a.HighWaterGB, *a.FootprintGB),
		}}
		free := 0.0
		if pool.FreeGB != nil {
			free = *pool.FreeGB
		}
		if pool.Name == "ram" {
			stop.MemorySample.OwnersGB = pool.OwnersGB
			stop.MemorySample.OwnersPeakGB = max(pool.OwnersGB, pool.OwnersForecastGB)
			grace := q.preemptionGrace().Seconds()
			r := &MemoryPoolStop{ObservedAt: at, AvailableGB: free + pool.KeepGB, ReserveGB: pool.KeepGB,
				SampleSeconds: max(0, report.ReactionSeconds-grace), GraceSeconds: grace, Trigger: trigger}
			if pool.ForecastFreeGB != nil {
				r.GraceLossGB = max(0, free-*pool.ForecastFreeGB)
			}
			if trigger == "host_pressure" {
				r.HostPressure = 2 // The report carries only the warning bit.
			}
			stop.MemoryPool = r
		} else {
			stop.Demand = "device/" + cardID
			stop.DevicePool = &DevicePoolStop{ObservedAt: at, BudgetGB: pool.CapacityGB, UsedGB: pool.FootprintGB,
				FreeGB: free + pool.KeepGB, MemoryMeasured: pool.FreeGB != nil, Trigger: trigger,
				OverageGB: max(0, *a.FootprintGB-a.ExpectedGB)}
		}
		stop.Cause, stop.Victim, stop.Policy = memoryPressureCause, j.ID, q.priorityMatch(j.Spec)
		q.moveAttempt(j, moveOrder{cause: memoryPressureCause, why: memoryPressureCause, stop: &stop, asker: "memory pool"})
		if q.poolLastStop == nil {
			q.poolLastStop = map[string]time.Time{}
		}
		q.poolLastStop[host] = now
		return
	}
}
