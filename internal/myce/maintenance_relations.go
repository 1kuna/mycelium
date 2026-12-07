package myce

// A transaction-local worklist propagates decisions through batch relations
// from the rows a request touched. The version contains only relation inputs.
// Ordinary progress/diagnostic touches do not repeat relation work.
type maintenanceVersion struct {
	state                                              string
	attempt                                            int
	cancelled, released, filesExpired, dependencyReady bool
	pauseRevision                                      uint64
	next, children, results                            int
}

func relationVersion(j *Job) maintenanceVersion {
	v := maintenanceVersion{state: j.State, attempt: j.Attempt, cancelled: cancelled(j), released: j.ReleaseConfirmed, filesExpired: j.FilesExpired, dependencyReady: dependencyReady(j), pauseRevision: j.PauseRevision}
	if j.FanOut != nil {
		v.next, v.children, v.results = j.FanOut.Next, len(j.FanOut.Children), len(j.FanOut.Results)
	}
	return v
}

type queueMaintenance struct {
	pending  []string
	queued   map[string]bool
	forced   map[string]bool
	seen     map[string]maintenanceVersion // A job's version when this transaction first touched it.
	draining bool
	passed   bool // The fleet state pass ran in this transaction.
}

// A new or replaced row runs every relation once, whatever it was before.
// Its after: binding is indexed now; a rolled-back member indexes it again.
func (q *Queue) maintenanceJob(j *Job) {
	if q.records != nil {
		q.indexDependency(j.ID, j)
	}
	q.enqueueMaintenance(j.ID, true)
}
func (q *Queue) enqueueMaintenance(id string, force bool) {
	m := q.maintenance
	if m == nil || id == "" {
		return
	}
	if m.queued == nil {
		m.queued, m.forced, m.seen = map[string]bool{}, map[string]bool{}, map[string]maintenanceVersion{}
	}
	if _, ok := m.seen[id]; !ok {
		if j := q.s.Jobs[id]; j != nil {
			m.seen[id] = relationVersion(j)
		}
	}
	if force {
		m.forced[id] = true
	}
	if !m.queued[id] {
		m.queued[id] = true
		m.pending = append(m.pending, id)
	}
}

func (q *Queue) settleMaintenance() {
	m := q.maintenance
	if m == nil || m.draining {
		return
	}
	m.draining = true
	defer func() { m.draining = false }()
	for len(m.pending) > 0 {
		id := m.pending[0]
		m.pending = m.pending[1:]
		delete(m.queued, id)
		force := m.forced[id]
		delete(m.forced, id)
		j := q.s.Jobs[id]
		if j == nil {
			continue
		}
		before := relationVersion(j)
		last, seen := m.seen[id]
		if seen && before == last && !force {
			continue
		}
		q.maintainJobPause(j)
		q.maintainCheckpointInputs(j)
		q.maintainFanOutJob(j)
		q.maintainPieceDependency(j)
		after := relationVersion(j)
		m.seen[id] = after
		if before != after {
			// A newly terminal parent must run its terminal branch too, so
			// sibling cancellation belongs to this same atomic decision.
			q.enqueueMaintenance(id, true)
		}
		if before == after && (!seen || before == last) {
			continue
		}
		if j.Batch != nil {
			q.enqueueMaintenance(j.Batch.Parent, true)
		}
		if j.FanOut != nil {
			for _, child := range j.FanOut.Children {
				q.enqueueMaintenance(child, true)
			}
		}
		for dependent := range q.records.dependents[id] {
			q.enqueueMaintenance(dependent, true)
		}
	}
}

func (q *Queue) maintenanceRemoved(j *Job) {
	if q.maintenance == nil || j == nil {
		return
	}
	if j.Batch != nil {
		q.enqueueMaintenance(j.Batch.Parent, true)
	}
	for dependent := range q.records.dependents[j.ID] {
		q.enqueueMaintenance(dependent, true)
	}
}
