package myce

import (
	"encoding/json"
	"strings"
	"time"
)

const (
	idleMissingReport     = "missing_report"
	idleStaleInventory    = "stale_inventory"
	idleDisplacedCapture  = "displaced_capture"
	idleUnknownTarget     = "unknown_target"
	idleAwaitingAdmission = "awaiting_admission"
)

type idleSeries struct {
	kind string
	key  string
}

const (
	slotSeries = "s"
	fitSeries  = "f"
)

type IdleSlotIdentity struct {
	Host     string `json:"host"`
	Machine  string `json:"machine"`
	Device   string `json:"device"`
	Platform string `json:"platform"`
}

func slotIdleSeries(m *Machine) idleSeries {
	device := m.Device
	if device == "" {
		device = m.GPU
	}
	// JSON preserves the boundaries even when identifiers contain separators.
	data, _ := json.Marshal(IdleSlotIdentity{hostID(m), m.ID, device, m.GPU})
	return idleSeries{slotSeries, string(data)}
}

const (
	slotIdle       = "idle"
	slotRunning    = "running"
	slotProduction = "production"
)

type SlotRefusal struct {
	Activity  string             `json:"activity,omitempty"`
	Predicate AdmissionPredicate `json:"predicate,omitempty"`
	HoldKind  string             `json:"hold_kind,omitempty"`
	Source    string             `json:"source,omitempty"`
	WouldFit  string             `json:"would_fit,omitempty"`
}

type SlotIdleInterval struct {
	IdleSlotIdentity
	Start  time.Time `json:"start"`
	End    time.Time `json:"end"`
	State  string    `json:"state"`
	Reason string    `json:"reason,omitempty"`
	SlotRefusal
}

type idleSlotDemand struct {
	target *Machine
	rows   []IdleDemand
}

func (q *Queue) observeSlot(m, target *Machine, demand []idleSlotDemand, jobs map[string]*Job, fresh bool, until time.Time, fits map[idleSeries]idleObservation) (e idleObservation) {
	now := q.clock.Now()
	e = idleObservation{HostIdleEvidence: HostIdleEvidence{Class: target.GPU}, validUntil: until, inventoryUntil: until}
	switch {
	case q.unreported[m.ID] || m.LastSeen.IsZero():
		e.State, e.Reason = cardUnknown, idleMissingReport
	case !fresh || target.GPU != "cpu" && inventoryWaitingReason(m) != "":
		e.State, e.Reason = cardUnknown, idleStaleInventory
	}
	if e.State != "" {
		e.validUntil, e.inventoryUntil = time.Time{}, time.Time{}
		return e
	}
	if probe := m.InventoryProbe; target.GPU != "cpu" && probe != nil && probe.Probe.valid() {
		e.expire(probe.At.Add(probe.Probe.freshness()))
		e.inventoryUntil = e.validUntil
		if !now.Before(e.validUntil) {
			e.State, e.Reason = cardUnknown, idleStaleInventory
			e.validUntil, e.inventoryUntil = time.Time{}, time.Time{}
			return e
		}
	}
	busy, activity := q.targetActivity(target)
	if target.GPU != "cpu" {
		defer func() { e.slot.Activity = activity }()
	}
	switch {
	case m.Leaving:
		e.slot.Predicate = predicateLeaving
	case q.deviceAdmissionBlocked(target):
		e.slot.Predicate = predicateDeviceAdmission
	case m.Disabled != "" || q.maintenanceBlocked(hostID(m)):
		e.slot.Predicate = predicateMaintenance
	}
	if e.slot.Predicate != "" {
		e.State, e.Reason, e.slot.Source = cardHeld, "drain_maintenance", "policy"
		if busy {
			e.State = cardBusy
		}
		return e
	}

	var waiting, unknown, paused bool
	var portability SlotRefusal
	var portabilityUntil time.Time
	for _, route := range demand {
		for _, d := range route.rows {
			unknown = unknown || d.Compatibility == "unknown"
			if d.Compatibility != "compatible" || d.Qualification != "accepted" {
				if a := d.Decision; a != nil && a.ExpiresAt.After(now) && refusalCause(a.Predicate) == "target_portability" {
					portability = SlotRefusal{Predicate: a.Predicate, HoldKind: a.HoldKind, Source: "checkin"}
					portabilityUntil = a.ExpiresAt
				}
				continue
			}
			j := jobs[d.Job]
			if j == nil { // A selection is now occupancy, no longer demand.
				continue
			}
			if d.ConsumerPaused {
				paused = true
				continue
			}
			waiting = true
			refusal, decisionUntil := q.observeSlotRefusal(j, route.target, d.Decision)
			cause := refusalCause(refusal.Predicate)
			if cause == "memory" && refusal.Predicate != predicateWorkerMemoryContract && refusal.Predicate != predicateSlotPoolCustody || refusal.Predicate == predicateHostBackfill {
				kind := ""
				if refusal.Predicate == predicateHostBackfill {
					kind = "host_backfill"
				}
				refusal.WouldFit = q.measuredFitBlocker(j, route.target, kind)
				if blocker := refusal.WouldFit; blocker != "" {
					key := idleSeries{fitSeries, j.ID}
					old := fits[key]
					if old.State == "" || strings.Count(blocker, "+") < strings.Count(old.State, "+") {
						fits[key] = idleObservation{HostIdleEvidence: HostIdleEvidence{State: blocker}, validUntil: minNonzeroTime(e.inventoryUntil, decisionUntil)}
					}
				}
			}
			// Prefer the first typed refusal in stable job order. A missing reason
			// on one job cannot hide a known refusal on another job on this slot.
			if e.slot.Predicate == "" && refusal.Predicate != "" {
				e.slot, e.Reason = refusal, AdmissionPredicate(cause)
				if !decisionUntil.IsZero() {
					e.expire(decisionUntil)
				}
			}
		}
	}

	switch {
	case waiting:
		e.State = cardIdleWorkWaiting
		if busy {
			e.State = cardBusyWorkWaiting
		}
		if e.Reason == "" {
			e.Reason = idleAwaitingAdmission
		}
	case busy:
		e.State = cardBusy
	case unknown:
		e.State, e.Reason = cardUnknown, idleUnknownTarget
	case paused:
		e.State, e.Reason = cardHeld, "consumer_paused"
	default:
		e.State = cardIdleNoDemand
		if portability.Predicate != "" {
			e.slot, e.Reason = portability, "target_portability"
			e.expire(portabilityUntil)
		}
	}
	return e
}

func minNonzeroTime(a, b time.Time) time.Time {
	if b.IsZero() || !a.IsZero() && a.Before(b) {
		return a
	}
	return b
}

const (
	predicateSlotHostMemory   AdmissionPredicate = "host_memory"
	predicateSlotDeviceMemory AdmissionPredicate = "device_memory"
	predicateSlotCPU          AdmissionPredicate = "cpu_allowance"
	predicateSlotPreparation  AdmissionPredicate = "environment_preparation"
	predicateSlotInputCache   AdmissionPredicate = "shared_input_cache"
	predicateSlotPoolCustody  AdmissionPredicate = "memory_pool_custody"
)

func refusalCause(p AdmissionPredicate) string {
	switch p {
	case "":
		return ""
	case predicateSlotHostMemory, predicateSlotDeviceMemory, predicateSlotPoolCustody, predicateWorkerMemoryContract, predicateLaunchCapacity,
		"device_budget", "aggregate_host_allowance", "configured_host_allowance", "live_host_ram", "live_host_growth",
		"live_gpu_memory", memoryWaitReason, "exploratory_capacity_unavailable", "custodian_ledger_read_failed",
		"exploratory_host_memory_unavailable", "exploratory_memory_room":
		return "memory"
	case predicateCPUCeiling, predicateSlotCPU, "aggregate_cpu_allowance", "shared_cpu_controller":
		return "cpu"
	case predicateDiskHeadroom:
		return "scratch_disk"
	case predicateSlotInputCache:
		return "staging"
	case predicateStorageRoot, predicateCheckpoint:
		return "nas_storage"
	case predicatePreparationActive, predicatePreparationStopping, predicateSlotPreparation, predicateEnvironmentFailure,
		predicateCleanup, predicateReleasePending, predicateStartupRelease, predicateAttemptReports, predicateRecovering:
		return "preparation"
	case predicateLeaving, predicateMaintenance, predicateDeviceAdmission, predicateAvailability, predicateSharedHostPressure:
		return "drain_maintenance"
	case predicateAllowedMachine, predicateCheckpointTarget, predicateCPUFallback, predicateCardGroup,
		predicateExtensionCandidates, predicateEnvironment, predicateTargetMismatch,
		predicateModelFence, predicateModelProject, predicateNativeNetwork, predicateTools,
		predicateVariantParity, predicateSharedHostProfile:
		return "target_portability"
	case predicateBatchSlot, predicateExistingAssignment, predicateHostBackfill, predicateMachineCapacity,
		predicatePlacementElsewhere, predicatePreemptionPlacement, predicateProductionAdmission, predicateProjectCapacity,
		predicateReservation, predicateHostCooldown, predicateSelectionOrder, predicateYieldPlacement,
		"local_device_reservation", "local_max_jobs":
		return "fairness"
	default:
		// Preserve a new predicate verbatim until it can be assigned a family.
		return string(p)
	}
}

func (q *Queue) observeSlotRefusal(j *Job, m *Machine, decision *IdleDecision) (SlotRefusal, time.Time) {
	wait, ok := j.LaunchCapacityWait[targetKey(m)]
	if ok && wait.Session == m.Session && wait.Attempt == j.Attempt && wait.Admission != nil &&
		q.launchCapacityBlocked(j, m) {
		return SlotRefusal{Predicate: AdmissionPredicate(wait.Admission.Subcheck), Source: "worker_report"}, time.Time{}
	}
	if decision != nil && decision.ExpiresAt.After(q.clock.Now()) {
		switch decision.Predicate {
		case predicateHostCooldown:
			if h := q.hostCooldown(j, m); h != nil {
				return SlotRefusal{Predicate: predicateHostCooldown, HoldKind: h.Kind, Source: "target_resources"}, *h.Expires
			}
		case predicateResources, predicateReleasePlan:
			if p := q.slotResourceRefusal(j, m); p != "" {
				return SlotRefusal{Predicate: p, Source: "target_resources"}, time.Time{}
			}
			return SlotRefusal{Predicate: decision.Predicate, Source: "checkin"}, decision.ExpiresAt
		default:
			if decision.refused() || decision.Predicate == predicateSelectionOrder {
				p := decision.Predicate
				if p == predicateCheckpoint && j.Spec.localFirst() {
					p = predicateCheckpointTarget
				}
				return SlotRefusal{Predicate: p, HoldKind: decision.HoldKind, Source: "checkin"}, decision.ExpiresAt
			}
		}
	}
	if p := q.slotResourceRefusal(j, m); p != "" {
		return SlotRefusal{Predicate: p, Source: "target_resources"}, time.Time{}
	}
	return SlotRefusal{}, time.Time{}
}

// A check-in can stop at the release-plan or generic resource gate. Use this
// target's current operands to explain the wait. A projection says what
// prevents an immediate placement and does not claim a failed scheduler turn.
func (q *Queue) slotResourceRefusal(j *Job, m *Machine) AdmissionPredicate {
	if j.Spec.childFanOut() {
		j = q.fanOutTemplate(j)
	}
	if j == nil {
		return ""
	}
	if q.deviceAdmissionBlocked(m) {
		return predicateDeviceAdmission
	}
	if q.machineCapacityReason(m) != "" {
		if q.fleetTakeoverFence(hostID(m)) || q.hostHygieneReason(m) != "" {
			return predicateMaintenance
		}
		return predicateMachineCapacity
	}
	if q.preemptionReleasesPending(j) {
		return predicateReleasePending
	}
	if q.preparationStopping(m) {
		return predicatePreparationStopping
	}
	if q.preparationActive(m) {
		return predicatePreparationActive
	}
	if q.hostCooldown(j, m) != nil {
		return predicateHostCooldown
	}
	if q.storageRootReason(j, m) != "" {
		return predicateStorageRoot
	}
	if !q.checkpointReady(j, m) {
		if j.Spec.localFirst() {
			return predicateCheckpointTarget
		}
		return predicateCheckpoint
	}
	if sharedInputCacheReason(j.Spec, m, false) != "" {
		return predicateSlotInputCache
	}
	if q.diskHeadroomReason(j, m) != "" {
		return predicateDiskHeadroom
	}
	if q.capReasonFor(j, m) != "" {
		return predicateProjectCapacity
	}

	candidates := q.memoryCandidates(j, m)
	if len(candidates) == 0 {
		return ""
	}
	c := candidates[0]
	switch {
	case !cpuFits(c, m):
		return predicateSlotCPU
	case !hostFits(m, c.Spec.Needs.MemoryGB, c.Spec.Needs.HostMemoryGB) || q.workerRAMShortfall(c, m) > 0 ||
		c.MemoryEnvelope != nil && c.MemoryEnvelope.Refusal != "" || pooledMemory(c) && memoryPools(c).capacityWait():
		return predicateSlotHostMemory
	case !c.Spec.Needs.cpuOnly() && (c.Spec.Needs.MemoryGB > m.FreeMemoryGB || !q.batchSlotFree(m, c)):
		return predicateSlotDeviceMemory
	case !q.poolCustodyAllows(c, m):
		return predicateSlotPoolCustody
	case !environmentReady(c, m):
		return predicateSlotPreparation
	}
	return ""
}
