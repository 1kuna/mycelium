package myce

import (
	"context"
	"errors"
	"slices"
)

// A removal holds admission closed for the exact installed session. After
// removal, the receipt fences late check-ins and acknowledges a retried commit.
type workerRemoval struct {
	Host    string `json:"host"`
	Session string `json:"session"`
	Retired bool   `json:"retired,omitempty"`
}

type workerRemovalRequest struct {
	Host    string `json:"host"`
	Session string `json:"session"`
	Now     bool   `json:"now,omitempty"`
	Stopped bool   `json:"stopped,omitempty"`
}

type workerRemovalReply struct {
	Ready bool `json:"ready"`
}

func (q *Queue) checkWorkerRemoval(m *Machine, c Checkin) error {
	r, ok := q.s.WorkerRemovals[m.ID]
	if !ok {
		return nil
	}
	old := q.s.Machines[m.ID]
	if r.Retired {
		if r.Session != m.Session && (old != nil || c.Fresh) {
			return nil
		}
	} else if old != nil && r.Host == hostID(m) {
		if r.Session == m.Session {
			return nil
		}
		// A restart can recover the pending drain, but must carry it over
		// before it can receive work. A retry reads the successor's local session.
		if c.Fresh && c.PreviousSession == r.Session {
			r.Session = m.Session
			q.s.WorkerRemovals[m.ID] = r
			m.Leaving = true
			return nil
		}
	}
	return errors.New("worker session is being uninstalled or has been retired")
}

func (q *Queue) removeWorker(ctx context.Context, id string, req workerRemovalRequest) (bool, error) {
	ready := false
	err := q.updateRequest(ctx, func() error {
		if id == "" || req.Host == "" {
			return errors.New("worker and physical host are required")
		}
		m := q.s.Machines[id]
		r, exists := q.s.WorkerRemovals[id]
		sameRemoval := exists && r.Host == req.Host && r.Session == req.Session
		// An unregistered service can write its first session while uninstall
		// is disabling it. The pending receipt bars that check-in until stop.
		unregistered := exists && m == nil && !r.Retired && r.Host == req.Host && r.Session == ""
		if m == nil && sameRemoval && r.Retired {
			ready = true
			return nil
		}
		if m != nil && (m.Session != req.Session || hostID(m) != req.Host || m.Replacement != nil) || exists && !r.Retired && !sameRemoval && !unregistered {
			return errors.New("uninstall requires the exact installed worker session")
		}
		if req.Stopped && !sameRemoval && !unregistered {
			return errors.New("worker uninstall has no drain receipt")
		}
		q.maintain()
		if !req.Stopped {
			if q.s.WorkerRemovals == nil {
				q.s.WorkerRemovals = make(map[string]workerRemoval)
			}
			q.s.WorkerRemovals[id] = workerRemoval{Host: req.Host, Session: req.Session}
			if m != nil {
				q.leaveMachine(m, req.Now)
			}
		}
		ready = (m == nil || m.Gone) && !slices.ContainsFunc(q.hostObligations(req.Host), func(o HostObligation) bool {
			machine, _ := obligationSession(o)
			return machine == id
		})
		if !req.Stopped {
			return nil
		}
		if !ready {
			return errors.New("worker still has execution custody")
		}

		q.s.WorkerRemovals[id] = workerRemoval{Host: req.Host, Session: req.Session, Retired: true}
		q.touchMachine(id)
		delete(q.s.Machines, id)
		delete(q.s.WorkerRestarts, id)
		delete(q.s.WorkerPowerEpochs, id)
		delete(q.s.WorkerHandovers, id)
		delete(q.s.ContactEvidence, id)
		delete(q.unreported, id)
		q.contactMu.Lock()
		q.editContact(id) // Journal the deletion for a failed queue commit.
		delete(q.contacts, id)
		q.contactMu.Unlock()
		q.clearPreemptionPlacements(id, req.Session)
		for _, sibling := range q.s.Machines {
			if hostID(sibling) == req.Host {
				return nil
			}
		}
		if m != nil {
			delete(q.s.HostMaintenance, req.Host)
			delete(q.s.DeviceMaintenance, req.Host)
		}
		return nil
	}, nil)
	return ready, err
}
