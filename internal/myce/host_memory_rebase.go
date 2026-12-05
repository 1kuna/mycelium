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
	LastReceipt    time.Time             `json:"last_receipt,omitzero"`
	Unobserved     time.Duration         `json:"unobserved,omitempty"`
	Session        string                `json:"session,omitempty"`
	TotalGB        float64               `json:"total_gb,omitempty"`
	Idle           *externalMemoryBucket `json:"idle,omitempty"`
	LastReset      HostMemoryRebaseEvent `json:"last_reset,omitzero"`
	LastDelivery   HostMemoryRebaseEvent `json:"last_delivery_issue,omitzero"`
}

type HostMemoryRebaseProgress struct {
	ContinuousFrom   time.Time             `json:"continuous_from,omitzero"`
	QualifiedThrough time.Time             `json:"qualified_through,omitzero"`
	QualifiedSeconds float64               `json:"qualified_seconds"`
	LastReset        HostMemoryRebaseEvent `json:"last_reset,omitzero"`
	LastDelivery     HostMemoryRebaseEvent `json:"last_delivery_issue,omitzero"`
}

type HostMemoryRebaseEvent struct {
	Action              string    `json:"action"`
	Reason              string    `json:"reason"`
	Worker              string    `json:"worker"`
	SessionChanged      bool      `json:"session_changed"`
	ReceivedAt          time.Time `json:"received_at"`
	ProcessedAt         time.Time `json:"processed_at"`
	PreviousQualifiedAt time.Time `json:"previous_qualified_at,omitzero"`
	GapLimitSeconds     float64   `json:"gap_limit_seconds"`
}

func (r *hostMemoryRebase) progress() *HostMemoryRebaseProgress {
	p := &HostMemoryRebaseProgress{ContinuousFrom: r.ContinuousFrom, LastReset: r.LastReset, LastDelivery: r.LastDelivery}
	if !r.ContinuousFrom.IsZero() && r.Idle != nil {
		p.QualifiedThrough = r.Idle.End
		p.QualifiedSeconds = max(0, r.Idle.End.Sub(r.ContinuousFrom)-r.Unobserved).Seconds()
	}
	return p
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
	if (r != nil && r.Rebase != nil) != (rebase != nil) {
		q.invalidateDependentSnapshots()
	}
}

func (q *Queue) cancelHostMemoryRebase(host string) {
	if r := q.s.ExternalMemory[host]; r != nil && r.Rebase != nil {
		q.setHostMemoryRebase(host, nil)
	}
}

// Called after the ordinary history and owners-hold observations, in the
// same transaction as the check-in. Queue receipt time keeps a report sent
// before the operator request from counting towards the new window.
func (q *Queue) observeHostMemoryRebase(m *Machine, received time.Time, qualification hostMemoryQuiescence) {
	host := hostID(m)
	r := q.s.ExternalMemory[host]
	if r == nil || r.Rebase == nil || !received.After(r.Rebase.RequestedAt) {
		return
	}
	pending := *r.Rebase
	var lastQualified time.Time
	if pending.Idle != nil {
		lastQualified = pending.Idle.End
	}
	// Idle.End also fences requests persisted by queues before LastReceipt.
	if !received.After(maxTime(lastQualified, pending.LastReceipt)) {
		return
	}
	processed := q.clock.Now()
	event := func(action, reason string) HostMemoryRebaseEvent {
		return HostMemoryRebaseEvent{
			Action: action, Reason: reason, Worker: m.ID,
			SessionChanged: pending.Session != "" && pending.Session != m.Session,
			ReceivedAt:     received, ProcessedAt: processed, PreviousQualifiedAt: lastQualified,
			GapLimitSeconds: fleetProofMaxAge.Seconds(),
		}
	}
	if processed.Before(received) {
		pending.LastDelivery = event("skipped", "receipt_after_processing")
		q.setHostMemoryRebase(host, &pending)
		return
	}
	pending.LastReceipt = received
	if qualification == memoryUnavailable || qualification == memoryWorkerLeaving {
		// An absent probe cannot hide preparation or custody already observed
		// by the queue, even if that custody ends before the next good sample.
		if hostPreparing(m) || len(q.hostObligations(host)) != 0 {
			qualification = memoryHostBusy
		}
	}
	switch qualification {
	case memoryWorkerBusy, memoryHostBusy, memoryDevWorkload:
		if !pending.ContinuousFrom.IsZero() {
			pending.LastReset = event("reset", string(qualification))
		} else {
			pending.LastDelivery = event("skipped", string(qualification))
		}
		pending.ContinuousFrom, pending.Unobserved = time.Time{}, 0
		q.setHostMemoryRebase(host, &pending)
		return
	}
	var skipReason string
	switch {
	case qualification != memoryIdle:
		skipReason = string(qualification)
	case processed.Sub(received) > fleetProofMaxAge:
		skipReason = "receipt_too_old"
	}
	if skipReason != "" {
		pending.LastDelivery = event("skipped", skipReason)
		q.setHostMemoryRebase(host, &pending)
		return
	}

	o := m.MemoryObservation
	idle := externalMemoryBucket{Start: received}
	if pending.Idle != nil {
		switch {
		case pending.TotalGB != o.TotalGB:
			pending.LastReset = event("reset", "physical_ram_changed")
			pending.ContinuousFrom, pending.Unobserved = time.Time{}, 0
		case received.Sub(pending.Idle.Start) >= 7*24*time.Hour:
			pending.LastReset = event("reset", "history_expired")
			pending.ContinuousFrom, pending.Unobserved = time.Time{}, 0
		default:
			idle = *pending.Idle
			// Short delivery gaps can include a missed check-in or a slow
			// queue turn. Longer gaps cannot earn idle time, even if the
			// same worker comes back. Preserve the proof on either side.
			if gap := received.Sub(lastQualified); !pending.ContinuousFrom.IsZero() && gap > fleetProofMaxAge {
				pending.Unobserved += gap
				pending.LastDelivery = event("paused", "qualified_sample_gap")
			}
		}
	}
	// Real activity restarts the hour. It cannot erase a higher qualified
	// reading since the request from the candidate baseline.
	if pending.ContinuousFrom.IsZero() {
		pending.ContinuousFrom = received
		idle.Windows++
	}
	idle.observeIdle(received, o.UsedGB)
	if received.Sub(pending.ContinuousFrom)-pending.Unobserved < hostMemoryRebaseDuration {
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
