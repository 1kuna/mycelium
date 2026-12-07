package myce

import "slices"

// A planned replacement is distinct from sudden host loss. Unknown custodian
// ownership survives an unhealthy update and operation rerun; a timeout is not
// permission to duplicate still-running non-resumable work on another host.
type workerHandover struct {
	Session  string      `json:"session"`
	PID      int         `json:"pid"`
	Attempts []Execution `json:"attempts"`
}

func (q *Queue) beginWorkerHandover(h *fleetUpgradeHost) {
	m := q.s.Machines[h.Machine]
	if m == nil || m.Fleet == nil || m.Fleet.Adoption == nil {
		return
	}
	v := workerHandover{Session: m.Session, PID: m.Fleet.PID}
	for _, o := range q.hostObligations(h.Host) {
		if o.Preparation {
			// The queue retains preparation plans and releases by session.
			continue
		}
		v.Attempts = append(v.Attempts, Execution{ID: o.Result.ID, Attempt: o.Result.Attempt})
	}
	if len(v.Attempts) == 0 {
		return
	}
	if q.s.WorkerHandovers == nil {
		q.s.WorkerHandovers = map[string]workerHandover{}
	}
	q.s.WorkerHandovers[m.ID] = v
}

// Does not refresh timestamps, inventory or admission. It retains only exact
// pre-replacement executions until a replacement proves adoption or those
// executions positively release. Operator cancellation remains authoritative.
func (q *Queue) retainWorkerHandover(m *Machine) bool {
	v, ok := q.s.WorkerHandovers[m.ID]
	if !ok {
		return false
	}
	// The startup hold can prove the records are available to transfer.
	// Adoption requires a replacement that has reconciled its custody.
	p := m.Fleet
	canAdopt := !(m.Recovering && m.AdmissionReason == startupCustodyHold) &&
		m.Session == v.Session && q.fleetProofFresh(p) && p.Session == v.Session &&
		p.PID != v.PID && p.Adoption != nil && p.Adoption.Protocol == custodianProtocol && p.Adoption.Reason == ""
	for _, o := range q.hostObligations(hostID(m)) {
		r := o.Result
		key := attemptKey{r.ID, r.Attempt, r.Session}
		if r.Machine == m.ID && r.Session == v.Session && slices.ContainsFunc(v.Attempts, key.matches) &&
			(!canAdopt || !slices.ContainsFunc(p.Adoption.Attempts, key.matches)) {
			return true
		}
	}
	delete(q.s.WorkerHandovers, m.ID)
	return false
}
