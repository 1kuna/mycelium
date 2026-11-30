package myce

import (
	"math"
	"strings"
)

// Queue-owned, exact-attempt CPU evidence. PeakCores is a lower bound on the
// logical job's observed need, retained across checkpoint/requeue. A quiet or
// missing sample cannot erase demonstrated overuse. No additional sampler runs.
type SharedCPUObservation struct {
	Attempt        int     `json:"attempt"`
	Machine        string  `json:"machine"`
	Session        string  `json:"session"`
	ElapsedSeconds float64 `json:"elapsed_seconds"`
	UsageSeconds   float64 `json:"usage_seconds"`
	PeakCores      float64 `json:"peak_cores"`
}

func (q *Queue) observeSharedCPU(j *Job, r *AttemptResources) {
	m := q.s.Machines[j.Machine]
	if m == nil || q.s.HostMaintenance[hostID(m)].SharedHost == nil || m.CapabilityProfile == nil ||
		m.CapabilityProfile.LogicalCPUs <= 0 || r.CPU.UsageSeconds == nil || r.CPU.Unavailable != "" || r.ElapsedSeconds <= 0 {
		return
	}
	usage, elapsed, peak := *r.CPU.UsageSeconds, r.ElapsedSeconds, 0.0
	previous := j.CPUObservation
	comparable := false
	if previous != nil {
		peak = previous.PeakCores
		if previous.Attempt == j.Attempt && previous.Machine == j.Machine && previous.Session == j.Session {
			if elapsed <= previous.ElapsedSeconds || usage < previous.UsageSeconds {
				return // Repeated, reordered or reset counters are not new evidence.
			}
			usage -= previous.UsageSeconds
			elapsed -= previous.ElapsedSeconds
			comparable = true
		}
	}
	// The physical logical CPU count bounds possible simultaneous execution;
	// the operator's smaller admission budget must not hide actual overuse.
	// Process-tree CPU can include supervisor time before observation began.
	// Establish an origin first; only adjacent counters demonstrate a rate.
	if comparable {
		peak = max(peak, min(float64(m.CapabilityProfile.LogicalCPUs), usage/elapsed))
	}
	j.CPUObservation = &SharedCPUObservation{j.Attempt, j.Machine, j.Session, r.ElapsedSeconds, *r.CPU.UsageSeconds, peak}
	// Completion creates cleanup custody before retaining its final counters.
	// Raise that exact receipt as well, before requeue clears the identity.
	key := releaseKey(HostRelease{Job: j.ID, Machine: j.Machine, Session: j.Session, Attempt: j.Attempt})
	if release, ok := q.s.HostReleases[key]; ok {
		release.CPUCores = max(release.CPUCores, jobCPUCharge(j, m))
		q.s.HostReleases[key] = release
	}
}

func frozenCPUCharge(j *Job) int {
	if e := j.CPUDemand; e != nil && e.ChargeCores > 0 {
		return e.ChargeCores
	}
	return j.Spec.Needs.cores()
}

func jobCPUCharge(j *Job, m *Machine) int {
	if j.OwnerFrozen {
		return 0
	}
	charge := frozenCPUCharge(j)
	if m.SharedHost == nil || j.CPUObservation == nil || !validMemoryValue(j.CPUObservation.PeakCores) {
		return charge
	}
	// The existing ledger is in whole logical cores; rounding up avoids
	// admitting a whole additional core against a fractional occupied core.
	return max(charge, int(math.Ceil(j.CPUObservation.PeakCores)))
}

// Reuse confirmed host-relative health evidence, including swap growth with
// scheduling latency. Unknown/stale probes withhold admission elsewhere but
// never authorize interrupting a payload. Disk/mount faults are not owner CPU
// or memory pressure and do not acquire this stop policy.
func (q *Queue) sharedOwnerPressure(m *Machine) string {
	if m.SharedHostYieldReason != "" && q.sharedPressureFresh(m) {
		return m.SharedHostYieldReason
	}
	if !q.hostHealthEvidenceValid(m, q.clock.Now()) {
		return ""
	}
	switch reason := hostHygieneReason(m); reason {
	case "host_memory_pressure", "host_swap_growth", "host_load_latency":
		return "shared host " + strings.ReplaceAll(strings.TrimPrefix(reason, "host_"), "_", " ")
	}
	return ""
}

func (q *Queue) yieldSharedOwnerPressure() {
	// Aggregate by physical host first; a healthy sibling must not clear a
	// warning produced by another worker's pressure observation.
	reasons := map[string]string{}
	shared := map[string]bool{}
	for _, m := range q.s.Machines {
		if m.Gone || q.unreported[m.ID] || m.Replacement != nil || q.s.HostMaintenance[hostID(m)].SharedHost == nil {
			continue
		}
		shared[hostID(m)] = true
		if reason := q.sharedOwnerPressure(m); reason != "" {
			reasons[hostID(m)] = reason
		}
	}
	for id, p := range q.s.PreparationPlans {
		owner := q.s.Machines[p.Machine]
		if p.PreparationMemoryGB <= 0 || p.StartedAt == nil || p.PriorityStop != nil || owner == nil || owner.Session != p.Session {
			continue
		}
		host := hostID(owner)
		if reason := reasons[host]; reason != "" {
			now := q.clock.Now()
			p.StopAt = &now
			p.PriorityStop = &PriorityPreemption{Cause: sharedHostPressureCause, Demand: "owner/" + host, Victim: p.Demand}
			q.s.PreparationPlans[id] = p
			if j := q.s.Jobs[p.Demand]; j != nil && reason == "shared host owner scheduling latency" {
				q.recordSharedHostLatencyBackoff(j, owner, *p.StartedAt)
			}
		}
	}
	for _, j := range q.liveJobs() {
		owner := q.s.Machines[j.Machine]
		if owner == nil || !shared[hostID(owner)] || j.State != "running" || cancelled(j) || plannedStop(j) {
			continue
		}
		reason := reasons[hostID(owner)]
		if reason == "" {
			continue
		}
		// MY-45: the interactive host's owner outranks every Mycelium tier.
		// Resumable work receives checkpoint grace; non-resumable work stops
		// immediately and requeues through the same planned-stop custody.
		q.touchJob(j.ID)
		for i := range j.Copies {
			c := &j.Copies[i]
			if c.Attempt == j.Attempt && c.Machine == j.Machine && c.Session == j.Session {
				c.StopCause = sharedHostPressureCause
				c.PriorityStop = &PriorityPreemption{Cause: sharedHostPressureCause, Demand: "owner/" + hostID(owner), Victim: j.ID, Policy: q.priorityMatch(j.Spec)}
				c.Recoverable = false
			}
		}
		q.stopForDemand(j, moveSharedPressure, "owner", reason)
	}
}
