package myce

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strconv"
	"time"
)

// Normal heartbeat period used by Worker.Run when no interval is configured.
const defaultWorkerInterval = time.Second

// HostLaunch is exact queue custody for a preparation, or an engine attempt.
// A cached reply is an offer, never permission to launch.
type HostLaunch struct {
	NativeStartup    string   `json:"native_startup,omitempty"`
	NativeResidentGB *float64 `json:"native_resident_gb,omitempty"`
	// Positive only for a shared-host environment build, which owns its host turn.
	PreparationMemoryGB float64 `json:"preparation_memory_gb,omitempty"`
	// Zero preserves legacy preparation sharing with an execution reservation.
	CPUCores     int                 `json:"cpu_cores,omitempty"`
	Device       string              `json:"device,omitempty"`
	StartedAt    *time.Time          `json:"started_at,omitempty"`
	Spec         *Spec               `json:"spec,omitempty"`
	Demand       string              `json:"demand,omitempty"`
	PriorityStop *PriorityPreemption `json:"priority_stop,omitempty"`
	StopAt       *time.Time          `json:"stop_at,omitempty"`
	Machine      string              `json:"machine"`
	Session      string              `json:"session"`
	Kind         string              `json:"kind"`
	Key          string              `json:"key"`
	Attempt      string              `json:"attempt"`
	Started      bool                `json:"started,omitempty"`
}

type workerLaunchRequest struct {
	HostLaunch
	Custody *nativeLaunchCustody `json:"custody,omitempty"`
}

type nativeLaunchRetry struct {
	key     attemptKey
	custody nativeLaunchCustody
}

// A local availability check can fail after the queue commits the reservation.
// Only the live launch owner knows this supervisor has not forked. Its next
// try sends the same generation through the full launch fence again.
func (w Worker) reserveInitialNativeLaunch(s *workerStore, j Job, l HostLaunch, c nativeLaunchCustody) error {
	err := w.authorizeLaunchWithCustody(w.launchContext(), l, &c)
	if errors.Is(err, errWorkerUnavailable) {
		s.nativeLaunchRetry = &nativeLaunchRetry{key: jobKey(j), custody: c}
		return err
	}
	if err != nil {
		return s.recordStartFailure(j, launchRefused, err, w.Clock.Now(), true)
	}
	return nil
}

func launchAttempt(l *HostLaunch) string {
	if l == nil {
		return ""
	}
	return l.Attempt
}
func (q *Queue) issuePreparationFor(m *Machine, kind, key string, demand *Job) HostLaunch {
	if q.s.PreparationPlans == nil {
		q.s.PreparationPlans = map[string]HostLaunch{}
	}
	for _, l := range q.s.PreparationPlans {
		if l.Machine == m.ID && l.Session == m.Session && l.Kind == kind && l.Key == key && (kind == "copy" || l.Device == targetDevice(m)) {
			return l
		}
	}
	l := HostLaunch{Device: targetDevice(m), Machine: m.ID, Session: m.Session, Kind: kind, Key: key, Attempt: ID()}
	if kind == "environment" {
		l.CPUCores = 1 // Background builds do not borrow unrelated command cores.
	}
	if demand != nil {
		spec := Spec{Project: demand.Spec.Project, Priority: demand.Spec.Priority, Class: demand.Spec.Class}
		l.Spec = &spec
		l.Demand = demand.ID
	}
	q.s.PreparationPlans[l.Attempt] = l
	return l
}
func (q *Queue) hostLaunchAllowed(m *Machine, session string) bool {
	return q.hostSessionLaunchAllowed(m, session) && !q.workerSuspect(m, q.clock.Now())
}

// An already assigned batch retains its authorization/custody across suspicion.
// New preparation launches still require live arrival evidence.
func (q *Queue) hostSessionLaunchAllowed(m *Machine, session string) bool {
	return m != nil && !q.fleetTakeoverFence(hostID(m)) && q.hostHygieneReason(m) == "" && q.hostSessionOpen(m, session)
}

// A launch can reach a replacement queue before the same worker's check-in.
// Let only exact batches wait through the SQLite recovery window. Shared
// handover already reconciles all launch types this way.
func (q *Queue) workerAwaitingLaunchCheckin(m *Machine, session string, exactBatch bool) bool {
	return m != nil && m.Session == session && !m.Gone && q.unreported[m.ID] &&
		(q.sharedWriter != nil || exactBatch && q.restartProtectsWorker(m, q.clock.Now()))
}

func (q *Queue) hostSessionOpen(m *Machine, session string) bool {
	return m != nil && !m.Recovering && m.Session == session && !m.Gone && !m.Leaving && !q.unreported[m.ID] && !q.maintenanceBlocked(hostID(m)) && !availabilityBlocked(m)
}

// #1299: placement refuses drained hosts, so a drain present when an assigned
// production attempt reaches its main gate was raised after its admission. A
// memory drain alone (pressure or swap growth) then does not refuse main; that
// would discard prepared work for a signal the attempt already passed. It still
// refuses when the condition is real: measured available memory is unknown or
// below the attempt pressure floor (hostPressureEvidence's AvailableFloorGB),
// or the drain is any other hygiene fault.
func (q *Queue) assignedLaunchAllowed(m *Machine, session string, j *Job) bool {
	if !q.hostSessionOpen(m, session) {
		return false
	}
	switch q.hostHygieneReason(m) {
	case "":
		return true
	case "host_memory_pressure", "host_swap_growth":
		return j != nil && j.Spec.Priority == "production" && assignedHeadroomSufficient(m, j)
	}
	return false
}

func assignedHeadroomSufficient(m *Machine, j *Job) bool {
	if !m.HostMemoryMeasured || !validMemoryValue(m.HostAvailableMemoryGB) {
		return false
	}
	reserve := 0.0
	if o := m.MemoryObservation; o != nil && validMemoryValue(o.ReserveGB) {
		reserve = o.ReserveGB
	}
	floor := max(reserve, .125, hostNeed(m, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB)*.25)
	return m.HostAvailableMemoryGB >= floor
}
func (q *Queue) AuthorizeLaunch(l HostLaunch) error {
	return q.authorizeLaunchContext(context.Background(), l)
}

func (q *Queue) authorizeLaunchContext(ctx context.Context, l HostLaunch) error {
	return q.authorizeLaunchWithCustody(ctx, workerLaunchRequest{HostLaunch: l})
}

func (q *Queue) authorizeLaunchWithCustody(ctx context.Context, request workerLaunchRequest) error {
	l := request.HostLaunch
	if request.Custody != nil && (l.Kind != "batch" || !request.Custody.valid()) {
		return invalidNativeCustody()
	}
	timing := newQueueUpdateTiming()
	var rejected error
	var batch *Job
	var rejectionFence, rejectionReason string
	var placementCPUFits bool
	reject := func(fence string) {
		rejectionFence = fence
		if fence == "host_launch" || fence == "preparation_stopping" {
			q.recordStartRefusal(batch, fence)
		}
		rejected = ErrStale
		if l.Kind == "batch" {
			boundary := queueLaunchRefused
			if batch == nil {
				boundary = launchRPCStale
			}
			rejected = &batchLaunchConflict{boundary: boundary}
		}
	}
	err := q.updateRequest(ctx, func() error {
		q.maintainGate(q.launchPlanningMatters(l))
		q.refreshHostMemory()
		if l.Kind == "batch" {
			attempt, err := strconv.Atoi(l.Attempt)
			if err != nil {
				reject("attempt_number")
				return nil
			}
			batch, err = q.current(Result{Machine: l.Machine, Session: l.Session, Execution: Execution{ID: l.Key, Attempt: attempt}})
			if err != nil {
				reject("attempt_custody")
				return nil
			}
			// Control can change while the worker prepares an offered attempt.
			if jobPaused(batch) {
				reject("job_paused")
				return nil
			}
			if cancelled(batch) {
				reject("cancelled")
				return nil
			}
		}
		m := q.s.Machines[l.Machine]
		if q.workerAwaitingLaunchCheckin(m, l.Session, batch != nil && batch.State == "running" && !batch.ReleaseConfirmed) {
			return sharedQueueControlRetry()
		}
		if l.Kind == "batch" && q.sharedFileHold(batch) || l.Kind != "batch" && !q.sharedFilesReady() {
			return sharedFileStoreUnready()
		}
		allowed := q.hostLaunchAllowed(m, l.Session)
		p := q.s.PreparationPlans[l.Attempt]
		// Repeated gates within an already started preparation retain its exact
		// custody, just as an assigned batch does. Suspicion blocks new starts;
		// the current session, stop and preparation fences still apply below.
		continuing := p.Started && p.Machine == l.Machine && p.Session == l.Session && p.Kind == l.Kind && p.Key == l.Key
		if l.Kind == "batch" {
			allowed = q.assignedLaunchAllowed(m, l.Session, batch)
		} else if continuing {
			allowed = q.hostSessionLaunchAllowed(m, l.Session)
		}
		if !allowed {
			reject("host_launch")
			return nil
		}
		if q.s.HostMaintenance[hostID(q.s.Machines[l.Machine])].SharedHost != nil && l.Kind != "batch" && l.Kind != "environment" {
			reject("shared_host_preparation")
			return nil
		}
		if (l.Kind == "batch" || l.Kind == "engine") && q.preparationStopping(q.s.Machines[l.Machine]) {
			reject("preparation_stopping")
			return nil
		}
		if l.Kind == "batch" {
			j := batch
			switch {
			case j.State != "running":
				reject("job_state")
			case j.ReleaseConfirmed:
				reject("execution_released")
			default:
				predicate := q.startPlacementRejection(j)
				if predicate == startStorageProbePending {
					// A cold worker's first probe has not established access.
					// Keep exact custody and retry before permitting any launch.
					return sharedQueueControlRetry()
				}
				if predicate == "" {
					q.clearStartRefusal(j)
					if request.Custody != nil {
						rejectionFence = "native_custody"
						return q.recordNativeLaunchCustody(j, *request.Custody)
					}
					break
				}
				m := allocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices)
				placementCPUFits = m != nil && cpuFits(j, m)
				rejectionReason = predicate
				q.recordStartRefusal(j, predicate)
				reject("start_placement")
			}
			return nil
		}
		if l.Kind == "engine" {
			s := q.s.ModelSlots[slotKey(l.Machine, l.Key, l.Device)]
			if s == nil || s.Session != l.Session || s.Attempt != l.Attempt || s.State != "loading" || !q.reservationAllows(nil, allocationMachine(q.s.Machines[l.Machine], []string{l.Device})) || q.deviceAdmissionBlocked(allocationMachine(q.s.Machines[l.Machine], []string{l.Device})) {
				reject("engine_custody")
			} else {
			}
			return nil
		}
		p, ok := q.s.PreparationPlans[l.Attempt]
		switch {
		case !ok:
			rejectionReason = "attempt_missing"
		case p.PriorityStop != nil:
			rejectionReason = "priority_stop"
		case p.Machine != l.Machine || p.Session != l.Session || p.Kind != l.Kind || p.Key != l.Key:
			rejectionReason = "identity_mismatch"
		}
		if rejectionReason != "" {
			reject("preparation_custody")
			return nil
		}
		target := allocationMachine(m, []string{p.Device})
		if p.PreparationMemoryGB > 0 || q.s.HostMaintenance[hostID(m)].SharedHost != nil {
			target = cpuMachineView(m)
			if p.Kind != "environment" || p.PreparationMemoryGB <= 0 || target.SharedHost == nil ||
				target.SharedHostReason != "" || p.CPUCores != target.EffectiveCPUCores ||
				!p.Started && p.PreparationMemoryGB > target.FreeHostMemoryGB ||
				q.sharedHostPreparationRecipe(target, p).Key == "" {
				reject("shared_host_preparation")
				return nil
			}
		} else if j := q.s.Jobs[p.Demand]; p.Kind == "environment" && j != nil && j.CommandDiscovery != nil {
			// Device-less discovery offers from accelerator hosts use the CPU
			// target that the planner used to derive the recipe key.
			if m.Devices != nil && p.Device == "" {
				target = cpuMachineView(m)
			}
			var allowed bool
			if p.Started {
				allowed = q.placementDemandAllowed(j, target)
			} else {
				// A locked environment can build before useful work fits RAM.
				// Host, device, reservation and core launch fences still apply below.
				allowed = q.structuralDemandPolicy(j, target) && q.diskHeadroomReason(j, target) == ""
			}
			// A delayed offer must retain live demand for this exact frozen
			// target/recipe, even before another heartbeat withdraws it.
			if j.State != "queued" || cancelled(j) || j.Pause != nil || !allowed || !commandDiscoveryAllows(j, target) || !slices.ContainsFunc(commandEnvironmentRecipes(j, target), func(r EnvironmentRecipe) bool { return r.Key == p.Key }) {
				reject("discovery_demand")
				return nil
			}
		}
		if !p.Started && p.Kind == "environment" && p.PreparationMemoryGB == 0 &&
			p.Spec != nil && p.Spec.Priority == "production" && q.hasProductionHold(m) {
			if m.Devices != nil && p.Device == "" {
				target = cpuMachineView(m)
			}
			j := q.s.Jobs[p.Demand]
			if j == nil || j.State != "queued" || cancelled(j) || j.Pause != nil ||
				!q.preemptionPlacementAllows(j, target) || q.preemptionReleasesPending(j) {
				reject("production_preparation_release")
				return nil
			}
			exclusive := target.GPU != "cpu" && slices.ContainsFunc(j.Extensions, func(e Extension) bool {
				return extensionPreparationKey(e, target) == p.Key
			})
			if !q.preparationAvailable(target, exclusive) {
				reject("production_preparation_capacity")
				return nil
			}
		}
		if !p.Started && p.Kind == "environment" && q.preparationActive(m) {
			rejectionReason = "another_preparation_active"
			reject("preparation_custody")
			return nil
		}
		if !p.Started {
			if j := q.s.Jobs[p.Demand]; j != nil && q.productionAdmissionHold(j, target) != nil {
				reject("production_admission")
				return nil
			}
			if q.s.FleetUpgrade != nil && q.s.FleetUpgrade.State == "running" && (p.CPUCores > 0 || !q.workerHasCPUReservation(m)) {
				claim := &Job{ID: p.Attempt}
				if p.Spec != nil {
					claim.Spec = *p.Spec
				}
				claim.Spec.Needs = ResourceNeeds{CPUCores: max(1, p.CPUCores)}
				if !q.fleetProbeBackfillAllows(claim, m) {
					reject("host_capacity_accumulation")
					return nil
				}
			}
		}
		if !p.Started && !q.reservationAllows(q.s.Jobs[p.Demand], target) {
			reject("reservation")
			return nil
		}
		// A model-cache copy writes shared host storage, not the selected GPU.
		if !p.Started && p.Kind != "copy" && p.Device != "" && q.deviceAdmissionBlocked(target) {
			reject("device_admission")
			return nil
		}
		if !p.Started && (p.CPUCores > 0 || !q.workerHasCPUReservation(m)) && !cpuAllocationFits(m, max(1, p.CPUCores)) {
			reject("preparation_cpu")
			return nil
		}
		p.Started = true
		if p.StartedAt == nil {
			now := q.clock.Now()
			p.StartedAt = &now
		}
		q.s.PreparationPlans[l.Attempt] = p
		return nil
	}, timing)
	// The transaction has released q.mu, including on a rollback.
	if err == nil {
		err = rejected
	}
	timing.logLaunch(err == nil)
	if errors.Is(err, ErrStale) || stale(err) {
		if rejectionFence == "start_placement" {
			attempt, _ := strconv.Atoi(l.Attempt)
			log.Printf("event=launch_placement_rejected job=%s attempt=%d predicate=%s cpu_fits=%t",
				safeLogID(l.Key), attempt, rejectionReason, placementCPUFits)
		}
		logLaunchConflict(l, rejectionFence, rejectionReason)
	}
	return err
}

// Planning never creates the exact job, slot or preparation attempt a stale
// request names, so a missing one refuses either way. An undemanded
// preparation has no tier to compare: plan.
func (q *Queue) launchPlanningMatters(l HostLaunch) bool {
	switch l.Kind {
	case "batch":
		j := q.s.Jobs[l.Key]
		return j != nil && q.gatePlanningMatters(j.Spec)
	case "engine":
		s := q.s.ModelSlots[slotKey(l.Machine, l.Key, l.Device)]
		return s != nil && q.gatePlanningMatters(q.slotSpec(s))
	}
	p, ok := q.s.PreparationPlans[l.Attempt]
	return ok && (p.Spec == nil || q.gatePlanningMatters(*p.Spec))
}

func (q *Queue) reconcilePreparationPlans(c Checkin) {
	for id, l := range q.s.PreparationPlans {
		if l.Machine != c.Machine.ID {
			continue
		}
		if c.Fresh && c.PreviousSession == l.Session && c.Machine.Session != l.Session {
			delete(q.s.PreparationPlans, id)
			continue
		}
		if l.Session != c.Machine.Session {
			continue
		}
		done := false
		if l.Kind == "environment" {
			for _, r := range c.Machine.EnvironmentReports {
				if r.Key == l.Key && r.Attempt == l.Attempt && (r.State == "ready" || r.State == "failed" || r.State == "uploading" || r.State == "paused") {
					done = true
				}
			}
		} else if l.Kind == "copy" {
			for _, r := range c.Machine.CopyReports {
				if r.Model == l.Key && r.Attempt == l.Attempt && (r.State == "ready" || r.State == "failed" || r.State == "paused") {
					done = true
				}
			}
		} else if l.Kind == "benchmark" {
			done = true // The onboarding benchmark is retired (MY-49).
		}
		if done {
			delete(q.s.PreparationPlans, id)
		}
	}
}
func (w Worker) authorizeLaunch(l HostLaunch) error {
	return w.authorizeLaunchContext(w.launchContext(), l)
}

func (w Worker) authorizeLaunchContext(ctx context.Context, l HostLaunch) error {
	return w.authorizeLaunchWithCustody(ctx, l, nil)
}

func (w Worker) authorizeLaunchWithCustody(ctx context.Context, l HostLaunch, custody *nativeLaunchCustody) error {
	defer w.launchTiming.within(launchAuthorization)()
	w.launchCtx = ctx
	if err := w.checkAvailability(); err != nil {
		return err
	}
	var reply struct {
		OK           bool   `json:"ok"`
		StartGate    string `json:"start_gate"`
		NativeLaunch string `json:"native_launch_protocol"`
	}
	request := workerLaunchRequest{HostLaunch: l, Custody: custody}
	if _, err := w.controlHandshake("/api/workers/launch", request, &reply); err != nil {
		err = fmt.Errorf("%w: %w", errWorkerStartAuthorization, err)
		if l.Kind == "batch" {
			err = &launchRPCError{err}
		}
		return err
	}
	if !reply.OK || reply.StartGate != startGateProtocol || custody != nil && reply.NativeLaunch != nativeLaunchProtocol {
		if l.Kind == "batch" {
			return &launchRPCError{errWorkerStartAuthorization}
		}
		return errWorkerStartAuthorization
	}
	if l.Kind == "batch" {
		if err := w.checkLocalBatchAdmission(l); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return w.checkAvailability()
}

func (w Worker) checkLocalBatchAdmission(l HostLaunch) error {
	if w.batchAdmission == nil {
		return nil
	}
	defer w.launchTiming.within(launchAdmission)()
	return w.batchAdmission(w.launchContext(), l)
}

type launchGateKey struct{}

func withLaunchGate(ctx context.Context, gate func(context.Context) error) context.Context {
	return context.WithValue(ctx, launchGateKey{}, gate)
}

// Wrappers capture the prior gate before installing their own, but pass the
// invoking operation's context through it. A build/readiness child may stop
// while its enclosing preparation still owns the same offer.
func launchGateFrom(ctx context.Context) func(context.Context) error {
	if gate, ok := ctx.Value(launchGateKey{}).(func(context.Context) error); ok {
		return gate
	}
	return func(context.Context) error { return nil }
}

func checkLaunchGate(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return launchGateFrom(ctx)(ctx)
}

func (q *Queue) cancelUnofferedPreparations(m *Machine, reply Reply) {
	offered := map[string]bool{}
	for _, r := range reply.EnvironmentPlan {
		offered[launchAttempt(r.Launch)] = true
	}
	for id, l := range q.s.PreparationPlans {
		if l.Machine == m.ID && l.Session == m.Session && !l.Started && !offered[id] {
			delete(q.s.PreparationPlans, id)
		}
	}
}

func (q *Queue) untrackedPreparations(m *Machine) int {
	tracked := func(kind, key, attempt string) bool {
		l, ok := q.s.PreparationPlans[attempt]
		return ok && l.Machine == m.ID && l.Session == m.Session && l.Kind == kind && l.Key == key
	}
	count := 0
	for _, r := range m.EnvironmentReports {
		if r.State == "building" && !tracked("environment", r.Key, r.Attempt) {
			count++
		}
	}
	for _, r := range m.CopyReports {
		if r.State == "copying" && !tracked("copy", r.Model, r.Attempt) {
			count++
		}
	}
	return count
}
