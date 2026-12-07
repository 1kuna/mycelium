package myce

import (
	"context"
	"reflect"
)

// The receipt carries the priority match of the accepted commit's policy.
// Where a queued job waits is its ordinary status reason.
func (q *Queue) submitWithPolicy(ctx context.Context, s Spec) (*Job, error) {
	var policy *PriorityPolicyRecord
	j, err := q.submitContext(ctx, s, func() { policy = q.s.PriorityPolicy })
	if err != nil {
		return j, err
	}
	view := Queue{s: state{PriorityPolicy: policy}}
	j.PriorityPolicy = view.priorityMatch(j.Spec)
	return j, nil
}

// captureResolveView is the planner resolve and submission advice use: the
// published plan's committed view with live machines and configuration, which
// check-ins and setters change without a commit. Under q.mu it copies only
// configuration, machines and scalar ledgers. It owns the live jobs, machine
// ledgers and planner caches; catalogs stay borrowed read-only.
func (q *Queue) captureResolveView(ctx context.Context) (*Queue, error) {
	unlock, err := requestObservationLock(ctx, &q.mu)
	if err != nil {
		return nil, err
	}
	v := &Queue{clock: frozenClock(q.clock.Now()), nasAvailable: q.nasAvailable,
		lossTimeouts:                    q.lossTimeouts,
		productionInfrastructureRetries: q.productionInfrastructureRetries,
		networkQuiet:                    q.networkQuiet, root: q.root,
		hostMemorySamples: q.readSamples, hostMemoryLedgers: q.hostMemoryLedgers,
		memoryEvidence: q.memoryEvidence, detachedRead: true}
	v.sharedFilesBlocked = !q.sharedFilesReady()
	generation := q.readGeneration
	ledgers := make(map[string]observationMachineLedger, len(q.s.Machines))
	for key, m := range q.s.Machines {
		ledgers[key] = observationMachineLedger{healthDelivery: q.freezeHostHealthDelivery(m),
			toolInventory: m.toolInventory, cpuLedger: m.cpuLedger,
			memoryShadow:            m.MemoryShadow,
			deviceReservationDebtGB: m.deviceReservationDebtGB, hostReservationDebtGB: m.hostReservationDebtGB}
	}
	q.freezeContactView(v)
	config := observationState{State: state{Machines: q.s.Machines}, Environments: q.environments, Unreported: q.unreported}
	if err := chargeProjectionValue(ctx, config); err != nil {
		unlock()
		return nil, err
	}
	owned := copyObservation(config)
	unlock()

	v.s, err = generation.live(ctx)
	if err != nil {
		return nil, err
	}
	if err := chargeProjectionValue(ctx, v.s.Jobs); err != nil {
		return nil, err
	}
	v.s.Jobs = copyObservationValue(reflect.ValueOf(v.s.Jobs)).Interface().(map[string]*Job)
	v.observationLive = v.s.Jobs
	v.environments, v.unreported = owned.Environments, owned.Unreported
	v.s.Machines = owned.State.Machines
	if v.s.Machines == nil {
		v.s.Machines = map[string]*Machine{}
	}
	for key, m := range v.s.Machines {
		l := ledgers[key]
		if m.HostHealth != nil {
			m.HostHealth.delivery = l.healthDelivery
		}
		m.toolInventory, m.cpuLedger = l.toolInventory, l.cpuLedger
		m.MemoryShadow = l.memoryShadow // Preserve the negotiated sizing protocol, as status does.
		m.deviceReservationDebtGB, m.hostReservationDebtGB = l.deviceReservationDebtGB, l.hostReservationDebtGB
	}
	// Catalog construction copies each curve and builds private lookup maps
	// and slices even when immutable decoding is warm. Reserve the full curve
	// representation first.
	if err := chargeProjectionValue(ctx, v.s.WorkObservations); err != nil {
		return nil, err
	}
	v.memoryPlanning = newMemoryPlanningCache()
	return v, nil
}
