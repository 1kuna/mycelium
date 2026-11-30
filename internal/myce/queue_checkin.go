package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"
)

func (q *Queue) CheckinKeyed(c Checkin) (Reply, error) {
	return q.CheckinKeyedContext(context.Background(), c)
}

func (q *Queue) CheckinKeyedContext(ctx context.Context, c Checkin) (Reply, error) {
	contact, settle := q.trackWorkerCheckin(c.Machine.ID, c.Machine.Session, c.period, true, ctx)
	c.contact = contact
	defer settle(false)
	reply, err := q.checkinContext(ctx, c)
	settle(err == nil)
	return reply, err
}

// Callers already own contact tracking, including HTTP and direct queue calls.
func (q *Queue) checkinContext(ctx context.Context, c Checkin) (Reply, error) {
	return q.checkinResponseContext(ctx, c, nil)
}

// The HTTP caller keeps the same request lifecycle through NAS instructions
// and response encoding. Direct queue callers complete it when their reply is
// ready. The synchronous response callback runs outside q.mu. Neither path
// can leave pending credit after error, panic or cancellation.
func (q *Queue) checkinResponseContext(ctx context.Context, c Checkin, respond func(Reply, error)) (Reply, error) {
	healthReportOrder := q.hostHealthReports.Add(1)
	receivedAt := q.clock.Now()
	healthPreparation := q.beginHostHealthPreparation(ctx, c.Machine, healthReportOrder)
	defer q.finishHostHealthPreparation(healthPreparation, false)
	if healthPreparation != nil {
		stopCancellation := context.AfterFunc(ctx, func() { q.finishHostHealthPreparation(healthPreparation, false) })
		defer stopCancellation()
	}
	reply, err := q.processCheckinContext(ctx, c, healthReportOrder, receivedAt, healthPreparation)
	if respond != nil {
		respond(reply, err)
	}
	q.finishHostHealthPreparation(healthPreparation, err == nil)
	return reply, err
}

func (q *Queue) processCheckinContext(ctx context.Context, c Checkin, healthReportOrder uint64, memoryReceivedAt time.Time, healthPreparation *hostHealthPreparation) (Reply, error) {
	var reportedHealthAge float64
	if c.Machine.HostHealth != nil {
		reportedHealthAge = c.Machine.HostHealth.AgeSeconds
	}
	if err := ctx.Err(); err != nil {
		return Reply{}, err
	}
	var err error
	c, err = normalizeAttemptCheckin(c)
	if err != nil {
		return Reply{}, err
	}
	if err := validateCurrentCheckin(c); err != nil {
		return Reply{}, err
	}
	preparedInventory, err := prepareCheckinToolInventory(c)
	if err != nil {
		return Reply{}, err
	}
	c.Machine.ToolInventory, c.Machine.toolInventory = nil, nil
	if machineTarget(&c.Machine).OS != "darwin" || c.Machine.DarwinDeveloperTools.reason() == "" {
		c.Machine.DarwinDeveloperTools = ""
	}
	c = receivedDeviceTelemetry(c, q.clock.Now())
	preparedMachine := cloneMachine(&c.Machine)
	preparedMachine.EphemeralRefusal = c.ephemeralRefusal
	preparedMachine.FleetProofIssue = c.fleetProofIssue
	ctx = context.WithValue(ctx, writerTurnClassKey{}, writerCheckin)
	reply := Reply{OwnerFreeze: true, NativeLaunchProtocol: nativeLaunchProtocol, AttemptProtocol: keyedAttemptProtocol, WorkerDiskBudgetProtocol: workerDiskBudgetProtocol, WorkerDiskHeadroomProtocol: workerDiskHeadroomProtocol, WorkerDiskTrendProtocol: workerDiskTrendProtocol, DeviceHealthProtocol: deviceHealthProtocol, DeviceRecoveryProtocol: deviceRecoveryProtocol, HostMountProgressProtocol: hostMountProgressProtocol, DeviceTelemetryProtocol: deviceTelemetryProtocol, HostProbeProtocol: hostProbeProtocol, ProbeMemoryProtocol: probeMemoryProtocol, HostMemorySampleProtocol: hostMemorySampleProtocol, UnifiedMemoryProtocol: unifiedMemoryProtocol, HostCollectionProtocol: hostCollectionProtocol, HostHygieneProtocol: hostHygieneProtocol, HostForeignProtocol: hostForeignProtocol, ToolInventoryProtocol: toolInventoryProtocol, CheckpointExpiryProtocol: checkpointExpiryProtocol, FileCheckpoints: q.fileCheckpoints, CheckpointRoot: q.root}
	q.kickCheckpointShards()
	reports := c.Attempts
	progresses := make([]attemptProgress, len(reports))
	if q.mayReadLegacyCheckpoint(reports) {
		// Only NAS recovery needs a separate snapshot before reading files.
		// File-backed progress is resolved in the check-in transaction itself.
		unlock := requestLock(ctx, classifiedQueueMutex{&q.mu, writerCheckin})
		for i := range reports {
			report, progress := &reports[i], &progresses[i]
			if j := q.s.Jobs[report.ID]; j != nil && !j.FileTransport && (j.State == "queued" || j.State == "running" || j.State == "stopping") && j.Spec.Resumable && j.Attempt != report.Attempt && !knownBelowCheckpointFloor(j, report.Progress) {
				// Only a known recoverable execution can open a resume decision.
				// Ordinary or already rejected stale heartbeats do no share I/O.
				for _, copy := range j.Copies {
					if copy.Recoverable && copy.Attempt == report.Attempt && copy.Machine == c.Machine.ID && copy.Session == c.Machine.Session {
						progress.path = attemptCheckpoint(*j)
						progress.event = fmt.Sprintf("recovery:%d:%d:%s:%d", j.Attempt, report.Attempt, report.Session, report.Progress)
						break
					}
				}
			}
		}
		unlock()
	}
	for i := range progresses {
		progress := &progresses[i]
		if progress.path != "" {
			// Preserve the event key's current-attempt fence from the snapshot.
			progress.durable, progress.err = q.nasProgress.event(q.clock, progress.event, progress.path, func() (int64, error) {
				if q.nasProgress.scan != nil {
					return q.nasProgress.scan(progress.path)
				}
				return checkpointProgress(progress.path)
			})
			if errors.Is(progress.err, os.ErrNotExist) {
				progress.durable, progress.err = 0, nil
			}
		}
	}
	var releaseStops []AttemptDirective
	var shadow shadowObservation
	var controlReply []byte
	var controlReplyErr error
	err = q.updateTransaction(ctx, func() error {
		body := q.startBodyPhase("checkin_inventory")
		defer body.finish()
		if err := ctx.Err(); err != nil {
			return err
		}
		m := preparedMachine
		if err := q.checkWorkerRemoval(&m, c); err != nil {
			return err
		}
		m.ExternalMemory = nil // Summary is queue-owned, never worker-supplied.
		m.HostMemoryDerivation = nil
		// Worker clocks are unrelated to queue time. Translate local proof age
		// into a queue-owned receipt timestamp; cached observations keep aging.
		// Freshness is judged later against the process's own cadence.
		if m.Fleet != nil {
			age := m.Fleet.ObservationAgeSeconds
			if math.IsNaN(age) || math.IsInf(age, 0) || age < 0 || age >= fleetProofMaxAge.Seconds() {
				m.Fleet = nil
				m.FleetProofIssue = fleetProofAgeInvalid
			} else {
				m.FleetProofIssue = ""
				m.Fleet.ObservedAt = q.clock.Now().Add(-time.Duration(age * float64(time.Second)))
				var prev *FleetRuntimeProof
				if old := q.s.Machines[m.ID]; old != nil {
					prev = old.Fleet
				}
				q.noteFleetProof(prev, m.Fleet, q.clock.Now())
			}
		}
		if err := inventoryTarget(&m); err != nil {
			return err
		}
		// Dev and the event simulator intentionally use synthetic per-component
		// workers on one shared host ledger; neither creates native workers.
		if _, simulated := q.clock.(*devClock); !simulated && !q.simulation {
			for _, owner := range q.s.Machines {
				if owner.ID != m.ID && (m.Devices != nil || owner.Devices != nil) && owner.Replacement == nil && !owner.Gone && hostID(owner) == hostID(&m) {
					return &HTTPError{Status: 409, Code: "machine_worker_conflict", Message: rejectionMessages["machine_worker_conflict"]}
				}
			}
		}
		m.Disabled = ""
		m.LastResort = false
		for _, progress := range progresses {
			if progress.err != nil {
				m.CheckpointUnavailable = true
			}
		}
		if _, err := MemoryCeilingConfig(m.HostMemoryBudgetGB, m.MemoryCeilingSlackGB, 0); err != nil {
			return err
		}
		if !validMemoryValue(m.HostAvailableMemoryGB) || !validMemoryValue(m.HostMemoryBudgetGB) || !validMemoryValue(m.MemoryCeilingSlackGB) {
			return errors.New("invalid host memory report")
		}
		if m.CPUReserveCores < 0 || m.CPUBudgetCores < 0 {
			return errors.New("CPU reserve and allowance must be nonnegative")
		}
		if m.MaxJobs < 0 {
			return errors.New("max-jobs must be nonnegative")
		}
		if m.ID == "" || m.Session == "" || !validGPU(m.GPU) || !validMemoryValue(m.TotalMemoryGB) || m.FreeMemoryGB < 0 || math.IsNaN(m.FreeMemoryGB) || math.IsInf(m.FreeMemoryGB, 0) {
			return errors.New("invalid machine report")
		}
		old := q.s.Machines[m.ID]
		m.memoryShadowOrder = healthReportOrder
		if old != nil && old.Session == m.Session && old.memoryShadowOrder > healthReportOrder {
			m.MemoryShadow, m.memoryShadowOrder, m.ramOwners = old.MemoryShadow, old.memoryShadowOrder, old.ramOwners
		} else if m.MemoryShadow != nil {
			defer func() {
				reply.MemoryShadowSettings = &memoryShadowSettings{KeepGB: q.pooledBaseKeep(&m), GraceSeconds: q.preemptionGrace().Seconds()}
				shadow = q.shadowObservation(&m, memoryReceivedAt)
			}()
		}
		if m.MemoryShadow != nil && m.MemoryShadow.stopForecast {
			for i := range m.Devices {
				d := &m.Devices[i]
				if !d.UnifiedMemory {
					d.FreeMemoryGB = max(0, d.FreeMemoryGB-cardStopKeep(d.Platform))
				}
			}
		}
		if m.HostRAMGate != nil && !m.HostRAMGate.valid() {
			m.HostRAMGate = nil
		}
		m.hostRAMGateOrder, m.hostRAMGateSeen = healthReportOrder, nil
		if m.HostRAMGate != nil {
			// The worker snapshots its attempts before the RAM probe, and drops
			// an attempt only after the queue acknowledges its result.
			m.hostRAMGateSeen = make(map[attemptKey]bool, len(c.Attempts))
			for _, a := range c.Attempts {
				m.hostRAMGateSeen[attemptKey{a.ID, a.Attempt, a.Session}] = true
			}
		}
		if old != nil && old.Session == m.Session && healthReportOrder < old.hostRAMGateOrder {
			// Preparation runs outside q.mu: an earlier arrival can commit
			// later. Keep the gate of the later arrival.
			m.HostRAMGate, m.hostRAMGateOrder, m.hostRAMGateSeen = old.HostRAMGate, old.hostRAMGateOrder, old.hostRAMGateSeen
		}
		if old != nil && m.ModelConfigHash == "" && q.catalogStale(old) {
			return errors.New("worker model config does not match queue")
		}
		catalogStale := q.catalogStale(&m)
		if catalogStale && (old == nil || hostID(old) != hostID(&m) || !q.maintenanceBlocked(hostID(&m)) ||
			len(reports) != 0 || !modelReportsQuiescent(c.ModelReports) || hostPreparing(&m) || len(q.hostObligations(hostID(&m))) != 0) {
			return errors.New("worker model config does not match queue")
		}
		if old != nil && old.Session != m.Session && q.retainWorkerHandover(old) {
			return errors.New("planned worker takeover retains exact prior-session custody; recover that session before replacing it")
		}
		q.receiveDeviceRecovery(&m, old)
		if old != nil && old.Replacement != nil {
			return q.validateMachineNames([]string{m.ID})
		}
		if old != nil && m.Devices != nil {
			for _, d := range old.Devices {
				if !slices.ContainsFunc(m.Devices, func(current MachineDevice) bool { return current.ID == d.ID }) {
					d.Reason, d.FreeMemoryGB = "device_probe_unavailable", 0
					m.Devices = append(m.Devices, d)
				}
			}
		}
		if old != nil && hostID(old) != hostID(&m) {
			return errors.New("machine physical host identity changed")
		}
		retainInventoryRefusals(&m, old)
		projectInventoryTarget(&m)
		if err := q.registerMaintenanceHost(&m); err != nil {
			return err
		}
		budget := *q.s.HostMaintenance[hostID(&m)].MemoryBudget
		reply.HostMemoryBudget = &budget
		reply.SharedHost = cloneSharedHost(q.s.HostMaintenance[hostID(&m)].SharedHost)
		if reply.SharedHost == nil {
			reply.SharedHost = &SharedHostProfile{} // Explicitly clear a removed profile.
		}
		if cores := q.s.HostMaintenance[hostID(&m)].CPUBudgetCores; cores != nil {
			value := *cores
			reply.CPUBudgetCores = &value
		}
		reply.HostMaintenance = q.s.HostMaintenance[hostID(&m)].Mode
		if old != nil && old.Session != m.Session && !(c.Fresh && c.PreviousSession == old.Session) {
			if h := q.s.Hosts[hostID(old)]; q.maintenanceKnown(hostID(old)) || old.HostMemoryBudgetGB > 0 || old.EffectiveHostMemoryBudgetGB > 0 || h != nil && h.Policy.ProductionHold {
				for _, slot := range q.s.ModelSlots {
					if slot.Machine == m.ID && slot.Session == old.Session {
						return errors.New("previous model execution release unknown; prior-session cleanup required")
					}
				}
			}
		}
		if !catalogStale {
			q.reconcileHostReleases(c)
			releaseStops = q.unheldCopyStops(c.Machine.ID, c.Machine.Session, reports)
		}
		if m.TotalMemoryGB == 0 {
			m.TotalMemoryGB = m.FreeMemoryGB
			if old != nil {
				m.TotalMemoryGB = max(m.TotalMemoryGB, old.TotalMemoryGB)
			}
		}
		if m.CapabilityProfile != nil {
			m.UnifiedMemory = m.CapabilityProfile.MemoryLayout == "unified"
		}
		if old != nil && old.Session != m.Session && !old.Gone && !(c.Fresh && c.PreviousSession == old.Session) {
			return errors.New("machine name already joined; leave the other worker first")
		}
		if old != nil && old.Session == m.Session {
			m.Leaving = old.Leaving || m.Leaving
		}
		if old != nil && old.Session != m.Session && c.Fresh {
			for _, j := range q.liveJobs() {
				if j.Machine == m.ID && j.Session == old.Session && (j.State == "running" || j.State == "stopping") {
					q.touchJob(j.ID)
					if cancelled(j) {
						q.finishCancellation(j)
						continue
					}
					if q.launchCapacityPending(j) {
						q.requeueLaunchCapacity(j)
						continue
					}
					if j.State == "running" {
						j.Losses++
						q.chargeLoss(j)
					}
					q.retry(j, "worker restarted after cleaning old processes")
				}
			}
		}
		delete(q.unreported, m.ID)
		q.workerReturned(m.ID, c.contact)
		m.Gone = false
		q.touchMachine(m.ID)
		m.LastSeen = q.clock.Now()
		m.DiskReceivedAt = m.LastSeen // Ignore worker-supplied queue timestamps.
		// Recovery is queue-observed admission state, not worker-supplied status.
		m.Recovering, m.RecoveringSince, m.RecoveryNeedsAttention = c.Recovering, nil, false
		if m.Recovering {
			since := m.LastSeen
			if old != nil && old.Recovering && old.RecoveringSince != nil {
				since = *old.RecoveringSince
			}
			m.RecoveringSince = &since
		}
		if err := q.acceptToolInventory(c, &m, old, preparedInventory, &reply); err != nil {
			return err
		}
		q.acceptExtensionQualifications(&m)
		processedAt := q.clock.Now()
		ageHostObservations(&m, memoryReceivedAt, processedAt)
		q.acceptHostHealthDelivery(&m, old, healthReportOrder, reportedHealthAge, healthPreparation)
		acceptHostAvailability(&m, q.clock.Now())
		q.acceptSharedPressure(&m, old, memoryReceivedAt, processedAt)
		m.IOPressure = safeIOPressure(m.IOPressure)
		if m.IOPressure != nil {
			m.IOPressure.ReceivedAt = q.clock.Now()
		}
		acceptHostHygiene(&m)
		if old != nil && (old.Gone || old.Session != m.Session) {
			q.clearPreemptionPlacements(old.ID, old.Session)
		}
		q.acceptEnvironmentFailures(&m, old)
		// Assess the previous fleet before this arrival or replacement can
		// conceal the outage. Pending reconnects are new evidence, not accepted
		// survivors from before recovery, even when several arrive together.
		if old != nil && !old.Gone && !q.inRestartGrace(m.LastSeen) && q.s.NetworkRecoveryAt.IsZero() &&
			(q.networkQuiet || q.fleetQuiet(m.LastSeen, false)) {
			q.startNetworkRecovery(m.LastSeen)
		}
		q.touchMachine(m.ID)
		q.s.Machines[m.ID] = &m
		q.convertPendingParity()
		if old != nil && (old.Gone || q.unreported[m.ID] || q.networkQuiet || !q.s.NetworkRecoveryAt.IsZero() && old.LastSeen.Before(q.s.NetworkRecoveryAt)) {
			q.discontinueContactCadence(m.ID)
		}
		ownersAge := 2 * checkinPeriod(c.period)
		if m.memoryShadowOrder == healthReportOrder {
			// The preceding delivered cadence accounts for time spent serving
			// check-ins. An outage cannot qualify itself as a longer cadence.
			ownersAge = max(ownersAge, min(q.workerArrivalAllowanceFrom(&m, ownersAge), fleetProofMaxAge))
		}
		q.acceptContactPeriod(&m, c.period, c.contact)
		if catalogStale {
			// Keep installer custody evidence current. A drained worker with the
			// previous catalog must not enter reconciliation or receive any plans.
			m.ModelURL, m.AdmissionReason = "", "model_catalog_stale"
			budget, _ := q.measuredHostMemoryBudget(&m, budget)
			reply.HostMemoryBudget = &budget
			reply.AdmissionBlocked, reply.Leave = true, m.Leaving
			reply.FleetInstructionProtocol = fleetInstructionProtocol
			reply.CustodianProtocol = custodianProtocol
			q.s.LastWorkerContact = m.LastSeen
			if m.Leaving && !c.Recovering {
				m.Gone = true
			}
			return nil
		}
		body.next("checkin_memory")
		idleQualification := q.recordExternalMemory(&m)
		if m.memoryShadowOrder == healthReportOrder {
			q.observeMemoryOwners(&m, old, memoryReceivedAt, ownersAge)
			if idleQualification == memoryWorkerLeaving && len(reports) != 0 {
				idleQualification = memoryWorkerBusy
			}
			q.observeHostMemoryRebase(&m, memoryReceivedAt, idleQualification)
		}
		q.observePoolAvailability(&m, c.period, memoryReceivedAt)
		if sample := q.poolAvailability[m.ID]; sample.session == m.Session && sample.at.Equal(memoryReceivedAt) {
			q.maintenance.memoryCheckin = m.ID
		}
		if q.hostMemorySamples == nil {
			q.hostMemorySamples = map[string]map[attemptKey]hostMemorySample{}
		}
		q.retainHostMemoryCharges(m.ID, q.clock.Now())
		q.hostMemorySamples[m.ID] = updateHostMemorySamples(reports, memoryReceivedAt, q.hostMemorySamples[m.ID])
		q.retainHostMemoryCharges(m.ID, q.clock.Now())
		q.refreshHostMemory()
		body.next("checkin_reconcile")
		q.reconcilePreparationPlans(c)
		q.checkinCheckpointExpiry(c, &m, &reply)
		q.s.LastWorkerContact = m.LastSeen
		delete(q.s.BatchReleases, m.ID) // This report supersedes acknowledgement credit.
		for _, d := range m.Devices {
			delete(q.s.BatchReleases, m.ID+"/"+d.ID)
		}
		q.reconcileModels(&m, c.ModelReports)
		if e := q.reconcileEnvironments(&m); e != nil {
			return e
		}
		reservation := q.modelReservation(&m, c.ModelReports)
		m.modelReservationDebtGB = max(0, reservation-m.FreeMemoryGB)
		m.FreeMemoryGB = max(0, m.FreeMemoryGB-reservation)
		q.withdrawUnavailable(&m)
		q.acceptFaultEvidence(&m)
		q.quarantineDeviceAttempts(&m)
		if m.memoryShadowOrder == healthReportOrder {
			q.stopShortMemoryPool(&m, memoryReceivedAt, c.period)
		}
		body.next("checkin_maintain")
		q.observeRestartService(c.contact)
		// The periodic tick refreshes compact startup explanations. Detailed
		// reads project their own explanation from the latest committed state.
		q.maintainControl(false)
		body.next("checkin_attempts")
		reply.FleetInstructionProtocol, reply.FleetInstructionWaiting = fleetInstructionProtocol, q.fleetInstructionWaiting(hostID(&m))
		reply.CustodianProtocol = custodianProtocol
		q.guardLegacyCardPressure(&m)
		defer func() {
			body.next("checkin_plans")
			budget, _ := q.measuredHostMemoryBudget(&m, *q.s.HostMaintenance[hostID(&m)].MemoryBudget)
			reply.HostMemoryBudget = &budget
			m.AdmissionReason = q.machineLimitReason(&m)
			if a := machineAvailability(&m); a != nil && !a.Available {
				m.AdmissionReason = a.Reason
			}

			// AdmissionBlocked also holds existing supervisors' result replay.
			// Recovery gates new offers/planning separately so saved results drain.
			reply.AdmissionBlocked = availabilityBlocked(&m) || m.HostMemoryBudgetStatus() != "" || q.maintenanceBlocked(hostID(&m))
			for _, p := range q.hostObligations(hostID(&m)) {
				if p.Preparation && p.Result.Machine == m.ID && p.Result.Session == m.Session {
					if r, ok := q.s.HostReleases[releaseKey(HostRelease{Job: p.Result.ID, Machine: m.ID, Session: m.Session})]; ok && !r.Until.IsZero() {
						boundStop(&reply.PreparationStopAt, r.Until)
					}
				}
			}
			// Onboarding reports health and exact custody before any ordinary
			// admission. Do not return offers that this startup phase cannot run.
			if hold := workerMemoryHold(&m); hold != nil {
				m.AdmissionReason = hold.Kind + ": " + hold.Reason
			}
			boundPreparationStops := func() {
				for _, l := range q.s.PreparationPlans {
					if l.Machine == m.ID && l.Session == m.Session && l.StopAt != nil {
						boundStop(&reply.PreparationStopAt, *l.StopAt)
					}
				}
			}
			if !q.sharedFilesReady() {
				boundPreparationStops()
				deferSharedFileOffers(&reply)
				q.cancelUnofferedPreparations(&m, reply)
				return
			}
			if c.Recovering || q.workerSuspect(&m, q.clock.Now()) || workerMemoryHold(&m) != nil {
				// Preserve retained engines and deliver their cleanup deadlines.
				// A retention-only plan cannot start a missing engine: the worker
				// starts only loading plans. New launch authorization also refuses
				// suspect sessions, including cached preparation plans.
				if !c.Recovering {
					for _, slot := range q.modelPlan(m.ID) {
						if slot.State == "loading" {
							slot.State = "ready"
						}
						reply.ModelPlan = append(reply.ModelPlan, slot)
					}
				}
				q.cancelUnofferedPreparations(&m, reply)
				return
			}
			boundPreparationStops()
			if len(reply.EnvironmentPlan) == 0 {
				reply.EnvironmentPlan = q.checkinEnvironmentPlan(&m)
			}
			for _, target := range q.machineTargets(&m) {
				reply.ExtensionQualificationPlan = append(reply.ExtensionQualificationPlan, q.extensionQualificationPlan(target)...)
			}
			reply.ModelPlan = q.modelPlan(m.ID)
			q.cancelUnofferedPreparations(&m, reply)
		}()
		q.beginAdmissionCheckin(&m)
		reply.Leave = m.Leaving
		if m.Leaving {
			for _, j := range q.liveJobs() {
				if j.Machine == m.ID && j.Session == m.Session && j.Spec.Resumable {
					q.stop(j, "machine leaving")
				}
			}
		}
		if m.Devices != nil {
			q.checkinMachineAttempts(&m, reports, progresses, c.Recovering, &reply)
			q.settleMaintenance()
			return nil
		}

		if len(reports) != 0 {
			q.skipAdmissionSelection(&m, predicateAttemptReports)
			seen := map[attemptKey]bool{}
			for i := range reports {
				a := q.reconcileAttemptReport(&m, &reports[i], progresses[i])
				reply.Attempts = append(reply.Attempts, a)
				seen[attemptKey{a.ID, a.Attempt, a.Session}] = true
			}
			// A report for another key neither acknowledges an omitted stop nor
			// hides it. Keep every outstanding control individually addressed.
			for _, j := range q.liveJobs() {
				if j.Machine == m.ID && j.Session == m.Session && j.State == "stopping" && !seen[attemptKey{j.ID, j.Attempt, j.Session}] {
					if j.ReleaseConfirmed {
						q.retry(j, j.Reason)
						continue
					}
					reply.Attempts = append(reply.Attempts, AttemptDirective{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, Stop: true, Kill: expired(j.StopAt, q.clock.Now()), GraceSeconds: j.StopAt.Sub(q.clock.Now()).Seconds(), PriorityStop: priorityStop(j), UserCancel: cancelled(j)})
				}
			}
			return nil
		}
		// Re-deliver an assignment if its HTTP response was lost before startup.
		q.skipAdmissionSelection(&m, predicateExistingAssignment)
		for _, j := range q.liveJobs() {
			if j.State == "running" && j.ReleaseConfirmed {
				continue // Final result publication is not an execution offer.
			}
			if j.Machine == m.ID && j.Session == m.Session && (j.State == "running" || j.State == "stopping") {
				if j.State == "stopping" {
					// Omission only finishes a keyed stop after an exact release ack.
					if !j.ReleaseConfirmed {
						reply.Attempts = []AttemptDirective{{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, Stop: true, Kill: expired(j.StopAt, q.clock.Now()), GraceSeconds: j.StopAt.Sub(q.clock.Now()).Seconds(), PriorityStop: priorityStop(j), UserCancel: cancelled(j)}}
						return nil
					}
					if cancelled(j) {
						q.settleRelease(Result{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Machine: j.Machine, Session: j.Session}, false)
						q.finishCancellation(j)
					} else {
						q.retry(j, j.Reason)
					}
					break
				}
				if c.Recovering || q.maintenanceBlocked(hostID(&m)) || !logPolicyFits(j.Spec.Logs, &m) || !workerDataFits(j.Spec, &m) || !sharedInputsFit(j.Spec, &m) || !q.checkpointReady(j, &m) {
					return nil
				}
				out := cloneJob(j)
				out.LedgerEntries = nil
				reply.Attempts = append(reply.Attempts, attemptOffer(&out))
				return nil
			}
		}
		if m.Leaving {
			q.skipAdmissionSelection(&m, predicateLeaving)
		} else if c.Recovering {
			q.skipAdmissionSelection(&m, predicateRecovering)
		}
		if !m.Leaving && !c.Recovering && workerMemoryHold(&m) == nil {
			q.skipAdmissionSelection(&m, predicateSelectionNotReached)
			scan := q.placementScan()
			j := q.plannedPick(&m, scan)
			if j != nil && !q.offerExtensionPreparationBeforeAssignment(&m, &m, j, &reply) {
				q.recordAdmissionSelection(j, &m)
				out := q.assign(j, &m, scan)
				reply.Attempts = append(reply.Attempts, attemptOffer(&out))
			}
		}
		if m.Leaving && len(q.modelPlan(m.ID)) == 0 {
			q.touchMachine(m.ID)
			m.Gone = true
			m.Models = nil
		}
		q.settleMaintenance()
		return nil
	}, nil, false, func() {
		if q.sharedWriter != nil || len(reply.EnvironmentPlan) != 0 || len(reply.ModelPlan) != 0 ||
			slices.ContainsFunc(reply.Attempts, func(d AttemptDirective) bool { return d.Job != nil }) {
			return
		}
		// A standalone reply with only control needs no file-store access.
		// Detach any pointers into queue state before releasing this turn.
		reply.Attempts = append(reply.Attempts, releaseStops...)
		releaseStops = nil
		controlReply, controlReplyErr = json.Marshal(reply)
	})
	if err == nil && shadow.report != nil {
		q.memoryShadow.observe(shadow)
	}
	for i := range reply.Attempts {
		if j := reply.Attempts[i].Job; j != nil {
			relative, e := filepath.Rel(q.root, j.Checkpoint)
			if e != nil {
				return Reply{}, e
			}
			j.Checkpoint = relative
		}
	}
	if err == nil {
		switch {
		case controlReplyErr != nil:
			err = controlReplyErr
		case controlReply != nil:
			var owned Reply
			if err = json.Unmarshal(controlReply, &owned); err == nil {
				reply = owned
			}
		default:
			reply.Attempts = append(reply.Attempts, releaseStops...)
			err = q.hydrateReply(&reply, ctx)
		}
	}
	return reply, err
}

// The immutable job shape answers whether a NAS snapshot can be needed.
// Checkpoint generations and attempt custody are read from live state when
// reconciling. Unknown jobs or a queue without a publication take the normal
// recovery snapshot.
func (q *Queue) mayReadLegacyCheckpoint(reports []AttemptReport) bool {
	if len(reports) == 0 {
		return false
	}
	index := q.publishedReads.Load()
	if index == nil || index.capture == nil || index.capture.generation == nil {
		return true
	}
	for _, report := range reports {
		j, err := index.capture.generation.job(context.Background(), report.ID)
		if err != nil || j == nil || j.Spec.Resumable && !j.FileTransport {
			return true
		}
	}
	return false
}
