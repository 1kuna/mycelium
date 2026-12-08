package myce

import (
	"slices"
	"time"
)

const priorityPreemptionCause = "priority_preemption"

// A batch that paid for release keeps that exact target until the worker
// reports its command started. Queue Started only authorizes the exec gate.
// A lost worker/session ends the commitment; cleanup custody remains separate.
type PreemptionPlacement struct {
	Machine  string   `json:"machine"`
	Session  string   `json:"session"`
	Device   string   `json:"device"`
	Releases []string `json:"releases,omitempty"`
}

func (q *Queue) clearPreemptionPlacements(machine, session string) {
	for _, j := range q.liveJobs() {
		if p := j.PreemptionPlacement; p != nil && p.Machine == machine && p.Session == session {
			q.touchJob(j.ID).PreemptionPlacement = nil
		}
	}
}

// PriorityPreemption is planned intent, not proof of delivery or release. D5's
// member facts still decide whether the command completed or was interrupted.
type PriorityPreemption struct {
	MemorySample *memoryStopSample `json:"memory_sample,omitempty"`
	MemoryPool   *MemoryPoolStop   `json:"memory_pool,omitempty"`
	DevicePool   *DevicePoolStop   `json:"device_pool,omitempty"`
	Cause        string            `json:"cause"`
	Demand       string            `json:"demand"`
	Victim       string            `json:"victim"`
	Policy       PriorityMatch     `json:"policy"`
}

const defaultPreemptionGrace = 10 * time.Second

func (q *Queue) preemptionGrace() time.Duration {
	return defaultPreemptionGrace
}

// Keep accelerator teardown inside the 150s production window: at most 15s
// to drain, 120s for cleanup escalation, and 15s for reporting/launch.
const maxGPUStopGrace = 15 * time.Second
const defaultGPUStopGrace = 10 * time.Second

func acceleratorStopGrace(d time.Duration) time.Duration {
	if d <= 0 {
		return defaultGPUStopGrace
	}
	return min(d, maxGPUStopGrace)
}

func priorityStop(j *Job) *PriorityPreemption {
	for _, c := range j.Copies {
		if c.Attempt == j.Attempt && c.Machine == j.Machine && c.Session == j.Session {
			return c.PriorityStop
		}
	}
	return nil
}
func plannedPriorityStop(j *Job) bool { return priorityStop(j) != nil }

// Pending cleanup is planning credit only. A slow kill must eventually stop
// attracting demand so another device can be reclaimed without releasing custody.
func (q *Queue) batchCreditUntil(j *Job) time.Time {
	if j.StopAt == nil {
		return time.Time{}
	}
	until := *j.StopAt
	if owner := q.s.Machines[j.Machine]; owner != nil && owner.Devices != nil {
		until = until.Add(q.preemptionGrace())
	}
	return until
}

func (q *Queue) preemption(demand *Job, victim string) *PriorityPreemption {
	return &PriorityPreemption{Cause: priorityPreemptionCause, Demand: demand.ID, Victim: victim, Policy: q.priorityMatch(demand.Spec)}
}
func (q *Queue) preparationStopping(m *Machine) bool {
	for _, l := range q.s.PreparationPlans {
		if l.Machine == m.ID && l.Session == m.Session && l.PriorityStop != nil {
			return true
		}
	}
	return false
}

// A live build holds its lane until exact release, including while it stops:
// a host-wide build the host, a device setup only its card.
func (q *Queue) preparationBlocksPayload(m *Machine, j *Job) bool {
	for _, l := range q.s.PreparationPlans {
		if l.Machine != m.ID || l.Session != m.Session || l.Kind != "environment" || !l.Started {
			continue
		}
		card := l.acceleratorSetup()
		if l.PreparationMemoryGB > 0 || card != "" && !j.Spec.Needs.cpuOnly() && (len(j.AllocatedDevices) == 0 || slices.Contains(j.AllocatedDevices, card)) {
			return true
		}
	}
	return false
}

func (q *Queue) preparationActive(m *Machine) bool {
	for _, l := range q.s.PreparationPlans {
		if l.Kind == "environment" && l.Machine == m.ID && l.Session == m.Session && l.Started {
			return true
		}
	}
	return false
}
