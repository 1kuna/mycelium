package myce

import (
	"errors"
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

// Unrelated free capacity cannot repay the teardown this demand requested.
// Reuse exact retained obligations; timers and projected headroom prove nothing.
func (q *Queue) preemptionReleasesPending(j *Job) bool {
	p := j.PreemptionPlacement
	if p == nil || len(p.Releases) == 0 || q.preemptionTargetLostDisk(j) {
		return false
	}
	for _, o := range q.hostObligations(q.executionHost(p.Machine)) {
		if slices.Contains(p.Releases, obligationKey(o)) {
			return true
		}
	}
	return false
}

// A planned target that no longer has the disk room this job needs cannot
// repay the teardown; any host with room may take the job instead.
func (q *Queue) preemptionTargetLostDisk(j *Job) bool {
	p := j.PreemptionPlacement
	if p == nil {
		return false
	}
	owner := q.s.Machines[p.Machine]
	return owner != nil && q.diskHeadroomReason(j, owner) != ""
}

func (q *Queue) retainPlacementReleases(p *placementPlan, demand *Job) {
	if demand.PreemptionPlacement == nil {
		return
	}
	add := func(o HostObligation) {
		key := obligationKey(o)
		if !slices.Contains(demand.PreemptionPlacement.Releases, key) {
			q.touchJob(demand.ID)
			demand.PreemptionPlacement.Releases = append(demand.PreemptionPlacement.Releases, key)
		}
	}
	for _, j := range p.jobs {
		add(HostObligation{Result: resultIdentity(j)})
	}
	for _, s := range p.slots {
		add(HostObligation{Engine: &HostEngineExecution{Machine: s.Machine, Session: s.Session, Model: s.Model, Device: s.Device, Attempt: s.Attempt}})
	}
	for _, c := range p.calls {
		add(c)
	}
	if p.preparations {
		for _, l := range q.s.PreparationPlans {
			if l.Machine == p.machine.ID && l.Session == p.machine.Session && l.Started && l.PriorityStop != nil && l.PriorityStop.Demand == demand.ID {
				copy := l
				add(HostObligation{Launch: &copy})
			}
		}
	}
}

func (q *Queue) preemptionPlacementAllows(j *Job, m *Machine) bool {
	p := j.PreemptionPlacement
	if p == nil || j.State != "queued" {
		return true
	}
	owner := q.s.Machines[p.Machine]
	if owner == nil || owner.Gone || owner.Session != p.Session {
		return true
	}
	if q.preemptionTargetLostDisk(j) {
		return true
	}
	return m.ID == p.Machine && m.Session == p.Session && m.Device == p.Device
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
	if q.productionGrace > 0 {
		return q.productionGrace
	}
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

func (q *Queue) gpuStopGrace() time.Duration {
	return min(q.preemptionGrace(), maxGPUStopGrace)
}
func gracefulGPUStop(j *Job) bool {
	return !j.Spec.Needs.cpuOnly() && !cancelled(j)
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
func plannedStop(j *Job) bool {
	return plannedMaintenanceStop(j) || plannedPriorityStop(j) || j.Spec.warmPieces() && j.State == "stopping" && (j.Reason == warmBoundaryYield || j.Reason == warmIdleYield)
}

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

// After two displacements a resumed payload gets one full checkpoint grace to
// make progress. Strict tiers still win after that bounded interval. Unstarted
// offers are always revocable; the protection begins only at Started.
func (q *Queue) batchPreemptible(j *Job, demand Spec) bool {
	if !batchReservesCapacity(j) || q.comparePriority(j.Spec, demand) <= 0 {
		return false
	}
	// Deadline retains its cooperative-only legacy interruption contract.
	if demand.Priority == "deadline" && !j.Spec.Resumable {
		return false
	}
	if j.State == "stopping" && !q.clock.Now().Before(q.batchCreditUntil(j)) {
		return false
	}
	return j.State == "stopping" || !q.preemptionProtected(j.PreemptionCount, j.StartedAt)
}
func (q *Queue) preemptionProtected(count int, since *time.Time) bool {
	return count >= 2 && since != nil && q.clock.Now().Before(since.Add(q.preemptionGrace()))
}
func (q *Queue) preemption(demand *Job, victim string) *PriorityPreemption {
	return &PriorityPreemption{Cause: priorityPreemptionCause, Demand: demand.ID, Victim: victim, Policy: q.priorityMatch(demand.Spec)}
}
func (q *Queue) stopBatchFor(j *Job, demand *Job) {
	q.touchJob(j.ID)
	if !q.batchPreemptible(j, demand.Spec) {
		return
	}
	if cancelled(j) {
		q.stopFor(j, demand.Spec.Priority, "job")
		return
	}
	if j.State == "running" {
		for i := range j.Copies {
			c := &j.Copies[i]
			if c.Attempt == j.Attempt && c.Machine == j.Machine && c.Session == j.Session {
				c.StopCause = priorityPreemptionCause
				c.PriorityStop = q.preemption(demand, j.ID)
				c.Recoverable = false
			}
		}
		j.PreemptionCount++
		q.recordProductionBackoff(j, allocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices), demand)
	}
	q.stopFor(j, demand.Spec.Priority, "job")
}

// The same enumeration as host maintenance supplies every stop adapter. Native
// sidecars belong to the batch obligation and stop under its exact-attempt gate.
func (q *Queue) preemptObligation(p HostObligation, demand *Job) {
	switch {
	case p.Call != nil:
		c := q.obligationCall(p.Call)
		if c == nil || q.comparePriority(callJob(c).Spec, demand.Spec) <= 0 {
			return
		}
		c.PriorityStop = q.preemption(demand, c.ID)
		now := q.clock.Now()
		boundStop(&c.StopAt, now)
		c.Error = priorityPreemptionCause
	case p.Engine != nil:
		e := p.Engine
		s := q.s.ModelSlots[slotKey(e.Machine, e.Model, e.Device)]
		if s == nil || s.Session != e.Session || s.Attempt != e.Attempt || !q.slotReclaimableFor(s, demand.Spec) {
			return
		}
		if s.State == "unloading" {
			return
		} // Never rewrite retained cleanup.
		// Idle same-tier cache eviction is not priority preemption.
		if q.comparePriority(q.slotSpec(s), demand.Spec) > 0 {
			q.recordEnginePreemption(s, demand)
			now := q.clock.Now()
			boundStop(&s.StopAt, now)
			for _, other := range q.hostObligations(q.executionHost(e.Machine)) {
				if other.Call != nil && other.Call.Machine == e.Machine && other.Call.Model == e.Model && other.Call.Attempt == e.Attempt {
					q.preemptObligation(other, demand)
				}
			}
		}
		loading := s.State == "loading"
		s.State = "draining"
		if loading && expired(s.StopAt, q.clock.Now()) {
			s.State = "unloading"
		}
	case p.Launch != nil:
		l, ok := q.s.PreparationPlans[p.Launch.Attempt]
		if !ok || l.Spec == nil || q.comparePriority(*l.Spec, demand.Spec) <= 0 {
			return
		}
		// An unstarted offer has no process custody. Revoke its exact launch
		// rather than inventing a cleanup wait that can block a free worker.
		if !l.Started {
			delete(q.s.PreparationPlans, l.Attempt)
			return
		}
		if j := q.touchJob(l.Demand); j != nil && l.PriorityStop == nil {
			if q.preemptionProtected(j.PreemptionCount, l.StartedAt) {
				return
			}
			j.PreemptionCount++
			q.recordProductionBackoff(j, allocationMachine(q.s.Machines[l.Machine], []string{l.Device}), demand)
		}
		l.PriorityStop = q.preemption(demand, "preparation/"+l.Attempt)
		now := q.clock.Now()
		boundStop(&l.StopAt, now)
		q.s.PreparationPlans[l.Attempt] = l
	default:
		r := p.Result
		if j := q.touchJob(r.ID); j != nil && j.Attempt == r.Attempt && j.Machine == r.Machine && j.Session == r.Session {
			q.stopBatchFor(j, demand)
		}
	}
}
func (q *Queue) recordEnginePreemption(s *ModelSlot, demand *Job) {
	if s.PriorityStop == nil {
		for _, c := range q.calls {
			if c.Model == s.Model && c.Machine == "" && c.Error == "" {
				c.PreemptionCount++
			}
		}
	}
	s.PriorityStop = q.preemption(demand, obligationKey(HostObligation{Engine: &HostEngineExecution{Machine: s.Machine, Session: s.Session, Model: s.Model, Device: s.Device, Attempt: s.Attempt}}))
}
func (q *Queue) preemptSlot(s *ModelSlot, demand *Job) {
	q.preemptObligation(HostObligation{Engine: &HostEngineExecution{Machine: s.Machine, Session: s.Session, Model: s.Model, Device: s.Device, Attempt: s.Attempt}}, demand)
}
func (q *Queue) preemptPreparations(m *Machine, demand *Job) {
	for _, p := range q.hostObligations(hostID(m)) {
		if p.Launch != nil && p.Launch.Machine == m.ID && p.Launch.Session == m.Session {
			l := *p.Launch
			// Preparation shared with the winner inherits its tier. Stopping a
			// build that the replacement also needs cannot release useful capacity.
			if q.preparationShared(m, demand, &l) && l.PriorityStop == nil {
				if l.Spec == nil || q.comparePriority(demand.Spec, *l.Spec) < 0 {
					spec := Spec{Project: demand.Spec.Project, Class: demand.Spec.Class, Priority: demand.Spec.Priority}
					l.Spec, l.Demand = &spec, demand.ID
					q.s.PreparationPlans[l.Attempt] = l
				}
				continue
			}
			q.preemptObligation(p, demand)
		}
	}
}
func (q *Queue) preparationStopping(m *Machine) bool {
	for _, l := range q.s.PreparationPlans {
		if l.Machine == m.ID && l.Session == m.Session && l.PriorityStop != nil {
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

// History belongs to a still-waiting load request, so cleanup
// cannot erase the runtime floor when a fresh engine attempt is made.
func (q *Queue) initEnginePreemption(s *ModelSlot) {
	now := q.clock.Now()
	s.RunSince = &now
	for _, c := range q.calls {
		if c.Model == s.Model && c.Project == s.Project && c.Machine == "" {
			s.PreemptionCount = max(s.PreemptionCount, c.PreemptionCount)
		}
	}
}

func (q *Queue) preparationShared(m *Machine, demand *Job, l *HostLaunch) bool {
	if l.Kind == "copy" {
		return demand.Spec.Needs.Model != "" && l.Key == demand.Spec.Needs.Model
	}
	key := environmentKey(demand, m)
	if model, ok := q.model(demand.Spec.Needs.Model); ok && model.Environment != "" {
		key = q.environments.Environments[model.Environment][m.GPU].Key
	}
	if e := qualifiedExtension(demand, m); e != nil {
		key = extensionPreparationKey(*e, m)
	}
	return l.Kind == "environment" && l.PreparationMemoryGB == 0 && l.Key == key
}

func (q *Queue) SetProductionGrace(d time.Duration) error {
	return q.SetPreemptionGrace(d)
}
func (q *Queue) SetPreemptionGrace(d time.Duration) error {
	if d <= 0 {
		return errors.New("preemption grace must be positive")
	}
	q.mu.Lock()
	q.productionGrace = d
	q.republishReads()
	q.mu.Unlock()
	return nil
}
func (q *Queue) stopFor(j *Job, priority, kind string) {
	q.touchJob(j.ID)
	j.PriorityPolicy = q.priorityMatch(j.Spec)
	if j.State == "running" {
		q.s.Preemptions = append(q.s.Preemptions, Preemption{At: q.clock.Now(), Job: j.ID, Project: j.Spec.Project, For: priority})
	}
	q.stop(j, "making room for "+priority+" "+kind)
	if j.State == "stopping" {
		grace := q.preemptionGrace()
		if priority == "deadline" {
			grace = StopGrace
		}
		if gracefulGPUStop(j) {
			grace = q.gpuStopGrace()
		} else if !j.Spec.Resumable {
			grace = 0
		}
		t := q.clock.Now().Add(grace)
		if j.StopAt == nil || t.Before(*j.StopAt) {
			j.StopAt = &t
			if !cancelled(j) {
				j.Reason = "making room for " + priority + " " + kind
			}
		}
	}
}
