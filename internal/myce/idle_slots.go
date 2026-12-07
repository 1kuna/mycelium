package myce

import (
	"encoding/json"
	"time"

	"mycelium/internal/placement"
)

const (
	idleMissingReport     = "missing_report"
	idleStaleInventory    = "stale_inventory"
	idleDisplacedCapture  = "displaced_capture"
	idleAwaitingAdmission = "awaiting_admission"
)

type idleSeries struct {
	kind string
	key  string
}

const (
	slotSeries = "s"
	fitSeries  = "f" // Read retained counterfactual intervals from older queues.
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

// slotDemand is a job that uses the slot, and the plan's reason it isn't
// starting on the slot's machine (empty when it fits there).
type slotDemand struct {
	job *Job
	why placement.Reason
}

func (q *Queue) observeSlot(m, target *Machine, demand []slotDemand, fresh bool, until time.Time) (e idleObservation) {
	now := q.clock.Now()
	e = idleObservation{slotEvidence: slotEvidence{Class: target.GPU}, validUntil: until, inventoryUntil: until}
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

	var waiting, paused bool
	for _, d := range demand {
		if d.job.State == "paused" {
			paused = true
			continue
		}
		waiting = true
		// The first typed refusal in stable job order names the slot's.
		if predicate := AdmissionPredicate(d.why.Code); e.slot.Predicate == "" && predicate != "" {
			e.slot, e.Reason = SlotRefusal{Predicate: predicate, Source: "placement"}, AdmissionPredicate(refusalCause(predicate))
			if !d.why.Until.IsZero() {
				e.expire(d.why.Until)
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
	case paused:
		e.State, e.Reason = cardHeld, "consumer_paused"
	default:
		e.State = cardIdleNoDemand
	}
	return e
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
	case predicateSlotHostMemory, predicateSlotDeviceMemory, predicateSlotPoolCustody, predicateWorkerMemoryContract, predicateLaunchCapacity, "memory_capacity",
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
	case predicateStorageRoot, predicateCheckpoint, "checkpoint_root":
		return "nas_storage"
	case predicatePreparationActive, predicatePreparationStopping, predicateSlotPreparation, predicateEnvironmentFailure,
		predicateCleanup, predicateReleasePending, predicateStartupRelease, predicateAttemptReports, predicateRecovering, "attempt_release":
		return "preparation"
	case predicateLeaving, predicateMaintenance, predicateDeviceAdmission, predicateAvailability, predicateSharedHostPressure, hostMaintenanceJobHold:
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
