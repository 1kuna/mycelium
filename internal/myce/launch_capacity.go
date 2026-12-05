package myce

import (
	"fmt"
	"slices"
)

// LaunchCapacityWait remembers the evidence behind a refused offer. It is
// admission policy only; Copies/HostReleases remain the exact custody authority.
// No timer clears it: an unchanged heartbeat is not new capacity.
type LaunchCapacityWait struct {
	Machine   string           `json:"machine"`
	Session   string           `json:"session"`
	Attempt   int              `json:"attempt"`
	Evidence  string           `json:"evidence"`
	Admission *AdmissionDetail `json:"admission,omitempty"`
	// Required surplus above the candidate's charge in the queue's physical
	// RAM ledger. It can be signed because queue room can already be short.
	LiveGrowthSurplusGB *float64 `json:"live_growth_surplus_gb,omitempty"`
}

const launchCapacityWaitReason = "waiting for launch capacity"

func launchCapacityRefusal(r Result) bool {
	e := safeExecutionEvidence(r.ExecutionEvidence, r.Attempt)
	if e != nil && e.Main != executionNotStarted {
		return false
	}
	c := r.ExecutionCause
	return !r.Success && !r.OutOfMemory && r.Interrupted && c != nil &&
		c.Operation == "launch" && c.Predicate == "memory_capacity" &&
		(c.Class == "resource_limit" || c.Class == "io_error" && e != nil && e.Main == executionNotStarted)
}

// Only capacity values and exact competing custody identities participate.
// Exclude this job: releasing its refused helper cannot by itself prove that
// repeating the same admission will succeed. Timestamps/contact are not room.
func (q *Queue) launchCapacityEvidence(j *Job, m *Machine) string {
	if m == nil {
		return ""
	}
	parts := []string{fmt.Sprintf("demand/%g/%g/%d", j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB, jobCPUCharge(j, m)), fmt.Sprintf("%s/%s/%t/%g/%t/%g/%g/%g/%d/%d/%g", m.ID, m.Session,
		m.HostMemoryMeasured, m.HostAvailableMemoryGB, m.HostMemoryError != "", m.HostMemoryBudgetGB,
		m.MemoryUsedGB, m.TotalMemoryGB, m.CPUBudgetCores, m.CPUReserveCores, m.ReservedMemoryGB)}
	if m.CapabilityProfile != nil {
		parts = append(parts, fmt.Sprint(m.CapabilityProfile.LogicalCPUs))
	}
	if gate := m.HostRAMGate; gate != nil {
		parts = append(parts, fmt.Sprintf("ram-gate/%g/%g/%g", gate.RawGB, gate.HeldGB, gate.PendingGB))
	}
	for _, o := range q.hostObligations(hostID(m)) {
		if o.Result.ID == j.ID {
			continue
		}
		part := obligationKey(o)
		if other := q.s.Jobs[o.Result.ID]; other != nil && other.Machine == o.Result.Machine && other.Session == o.Result.Session && other.Attempt == o.Result.Attempt {
			part += fmt.Sprintf("/%g/%d", q.hostJobCharge(other), jobCPUCharge(other, m))
		}
		parts = append(parts, part)
	}
	slices.Sort(parts)
	return identityHash(parts)
}

func (q *Queue) recordLaunchCapacityWait(j *Job, r Result) {
	if j != nil && q.s.Jobs[j.ID] == j {
		q.touchJob(j.ID)
	}
	m := allocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices)
	if pooledMemory(j) && memoryPools(j).MeasuredRAM && r.ExecutionCause != nil &&
		r.ExecutionCause.Admission != nil && r.ExecutionCause.Admission.Subcheck == memoryWaitReason {
		// The launch read is newer than the offer's check-in. Reopen the
		// route on the next worker sample, without retaining a startup charge.
		if worker := q.s.Machines[j.Machine]; worker != nil && worker.Session == j.Session {
			q.touchMachine(worker.ID)
			worker.MemoryShadow = nil
		}
		return
	}
	if m != nil && j.Spec.Needs.cpuOnly() {
		m = cpuMachineView(m)
	}
	if j.LaunchCapacityWait == nil {
		j.LaunchCapacityWait = map[string]LaunchCapacityWait{}
	}
	if m != nil {
		key := targetKey(m)
		wait := LaunchCapacityWait{Machine: j.Machine, Session: j.Session, Attempt: j.Attempt,
			Admission: safeAdmissionDetail(r.ExecutionCause.Admission)}

		if prior := j.LaunchCapacityWait[key]; prior.Session == wait.Session && prior.Attempt == wait.Attempt {
			return // A repeated result must not move the baseline to a newer reading.
		}
		if !q.unreported[m.ID] {
			wait.Evidence = q.launchCapacityEvidence(j, m)
		}
		j.LaunchCapacityWait[key] = wait
	}
}

func (q *Queue) waitLaunchCapacity(j *Job, r Result) {
	q.recordLaunchCapacityWait(j, r)
	q.requeueLaunchCapacity(j)
	if j.State == "queued" && r.ExecutionCause.Admission != nil && r.ExecutionCause.Admission.Subcheck == memoryWaitReason {
		j.Reason = memoryWaitReason
		j.StartCapacityWaiting = !absoluteStartBy(j)
		refundStart(j)
	}
}

func (q *Queue) requeueLaunchCapacity(j *Job) {
	if j != nil && q.s.Jobs[j.ID] == j {
		q.touchJob(j.ID)
	}
	// Fence every copy for every tier. Missing Started is never release proof.
	for i := range j.Copies {
		j.Copies[i].Recoverable = false
	}
	q.requeue(j, launchCapacityWaitReason, false)
}

func (q *Queue) launchCapacityBlocked(j *Job, m *Machine) bool {
	if len(j.LaunchCapacityWait) == 0 {
		return false
	}
	// A helper with uncertain cleanup prevents this logical job from moving
	// anywhere, including another host that happens to have free room.
	for _, c := range j.Copies {
		if !c.ReleaseConfirmed {
			return true
		}
	}
	h, ok := j.LaunchCapacityWait[targetKey(m)]
	if !ok {
		return false
	}
	if measuredRAMOffer(m, j.Spec.Needs) && h.Admission != nil && h.Admission.Subcheck == memoryWaitReason {
		return false
	}
	if worker := q.s.Machines[m.ID]; worker != nil && worker.HostRAMGate != nil && h.Admission != nil &&
		h.Admission.Subcheck == memoryWaitReason && h.Session == m.Session && worker.Session == m.Session {
		// Only a RAM read taken after the worker released the refused attempt
		// can reopen the route. Placement still requires the full demand to fit.
		return !hostRAMGateAfter(worker, j)
	}
	if h.Evidence == "" {
		// Refused before the first post-restart report. Only a committed
		// pass after that report records the baseline; views stay blocked.
		if !q.unreported[m.ID] && q.records != nil && q.records.updating {
			q.touchJob(j.ID)
			h.Evidence = q.launchCapacityEvidence(j, m)
			j.LaunchCapacityWait[targetKey(m)] = h
		}
		return true
	}
	return h.Evidence == q.launchCapacityEvidence(j, m)
}

func (q *Queue) launchCapacityPending(j *Job) bool {
	if len(j.LaunchCapacityWait) == 0 {
		return false
	}
	for _, hold := range j.LaunchCapacityWait {
		if hold.Attempt == j.Attempt && (j.State == "queued" || hold.Machine == j.Machine && hold.Session == j.Session) {
			return true
		}
	}
	return false
}
