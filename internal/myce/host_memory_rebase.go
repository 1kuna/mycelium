package myce

import (
	"errors"
	"maps"
	"time"
)

// The operator identifies a permanent host change. One hour of continuous
// idle readings is the recovery target and guards against using a momentary
// low reading as the new capacity. Until then the old evidence stays live.
const hostMemoryRebaseDuration = time.Hour

type hostMemoryRebase struct {
	RequestedAt    time.Time             `json:"requested_at"`
	ContinuousFrom time.Time             `json:"continuous_from,omitzero"`
	Session        string                `json:"session,omitempty"`
	TotalGB        float64               `json:"total_gb,omitempty"`
	Idle           *externalMemoryBucket `json:"idle,omitempty"`
}

func (q *Queue) requestHostMemoryRebase(host string) error {
	policy := q.s.HostMaintenance[host]
	if policy.SharedHost != nil && (policy.MemoryBudget == nil || !policy.MemoryBudget.Measured) {
		return errors.New("memory baseline rebase requires measured host memory mode")
	}
	if !q.maintenanceBlocked(host) {
		return errors.New("drain or disable the host before rebasing its memory baseline")
	}
	if r := q.s.ExternalMemory[host]; r == nil || r.Rebase == nil {
		q.setHostMemoryRebase(host, &hostMemoryRebase{RequestedAt: q.clock.Now()})
	}
	return nil
}

func (q *Queue) setHostMemoryRebase(host string, rebase *hostMemoryRebase) {
	r := q.s.ExternalMemory[host]
	var next externalMemoryRing
	if r != nil {
		next = *r
	} else {
		next.Buckets = map[int]*externalMemoryBucket{}
	}
	if q.s.ExternalMemory == nil {
		q.s.ExternalMemory = map[string]*externalMemoryRing{}
	}
	next.Rebase = rebase
	q.touchCatalog("external_memory/" + host)
	q.s.ExternalMemory[host] = &next
}

func (q *Queue) cancelHostMemoryRebase(host string) {
	if r := q.s.ExternalMemory[host]; r != nil && r.Rebase != nil {
		q.setHostMemoryRebase(host, nil)
	}
}

// Called after the ordinary history and owners-hold observations, in the
// same transaction as the check-in. Queue receipt time keeps a report sent
// before the operator request from counting towards the new window.
func (q *Queue) observeHostMemoryRebase(m *Machine, received time.Time, gap time.Duration) {
	host := hostID(m)
	r := q.s.ExternalMemory[host]
	if r == nil || r.Rebase == nil || !received.After(r.Rebase.RequestedAt) {
		return
	}
	pending := *r.Rebase
	if pending.Idle != nil && !received.After(pending.Idle.End) {
		return
	}
	// Silence or an input delayed beyond the worker's normal delivery
	// allowance cannot prove quiescence.
	age := q.clock.Now().Sub(received)
	o := m.MemoryObservation
	if age < 0 || age >= gap || !validHostMemoryObservation(o) || o.AttributionUnknown || !r.WasQuiescent {
		if !pending.ContinuousFrom.IsZero() {
			pending.ContinuousFrom = time.Time{}
			q.setHostMemoryRebase(host, &pending)
		}
		return
	}
	idle := externalMemoryBucket{Start: received}
	if pending.Idle != nil && pending.TotalGB == o.TotalGB && received.Sub(pending.Idle.Start) < 7*24*time.Hour {
		idle = *pending.Idle
		if pending.Session != m.Session || received.Sub(idle.End) >= gap {
			pending.ContinuousFrom = time.Time{}
		}
	} else {
		pending.ContinuousFrom = time.Time{}
	}
	// A gap restarts the proof of sustained quiescence. It cannot make a
	// higher reading since the operator request disappear from the evidence.
	if pending.ContinuousFrom.IsZero() {
		pending.ContinuousFrom = received
		idle.Windows++
	}
	idle.observeIdle(received, o.UsedGB)
	if received.Sub(pending.ContinuousFrom) < hostMemoryRebaseDuration {
		pending.Session, pending.TotalGB, pending.Idle = m.Session, o.TotalGB, &idle
		q.setHostMemoryRebase(host, &pending)
		return
	}

	// Replace the idle buckets together, keeping the independent residual
	// history. Future qualified readings include any returning peak at once.
	next := *r
	next.Rebase, next.RebasedFrom = nil, idle.Start
	next.Buckets = maps.Clone(r.Buckets)
	current := externalBucketIndex(r.LastAt, r.Slots)
	for i, b := range next.Buckets {
		if b.Quiescent == nil && i != current {
			continue
		}
		copy := *b
		copy.Quiescent = nil
		if i == current {
			copy.Quiescent = &idle
		}
		next.Buckets[i] = &copy
	}
	q.touchCatalog("external_memory/" + host)
	q.s.ExternalMemory[host] = &next

	// With zero custody, physical use is the RAM owners' use. Only an
	// existing stop hold is rebased. Its decay and recurrence window carry
	// forward, and subsequent within-peak stops still raise its forecast.
	key := ownersKey(m, "ram")
	if hold := q.currentMemoryEvidence().owners[key]; hold.PeakGB > 0 && hold.PeakGB != idle.MaxGB {
		hold = hold.clearProof()
		hold.PeakGB = idle.MaxGB
		q.stagedMemoryEvidence().writeOwners(key, hold)
	}
}
