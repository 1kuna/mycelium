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

// idleSeries is a slot's JSON identity. Stored rows prefix it with
// slotSeries, which keeps them apart from other rows in the shared table.
type idleSeries string

const slotSeries = "s"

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
	return idleSeries(data)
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

// AdmissionPredicate is a slot refusal's code: a policy hold below, or the
// plan's reason code for the first waiting job.
type AdmissionPredicate string

const (
	predicateDeviceAdmission    AdmissionPredicate = "device_admission"
	predicateLeaving            AdmissionPredicate = "leaving"
	predicateMaintenance        AdmissionPredicate = "maintenance"
	predicateSharedHostProfile  AdmissionPredicate = "shared_host_profile"
	predicateSharedHostPressure AdmissionPredicate = "shared_host_pressure"
	predicateStorageRoot        AdmissionPredicate = "storage_root"
)

// refusalCause is the family of a code the planner or its adapter emits.
func refusalCause(p AdmissionPredicate) string {
	switch p {
	case "":
		return ""
	case "memory_capacity", "memory_pool_custody", "device_budget", "aggregate_host_allowance", "configured_host_allowance", "live_host_ram",
		"live_host_growth", "live_gpu_memory", memoryWaitReason, "exploratory_capacity_unavailable", "custodian_ledger_read_failed",
		"exploratory_host_memory_unavailable", "exploratory_memory_room":
		return "memory"
	case "aggregate_cpu_allowance", "shared_cpu_controller":
		return "cpu"
	case "disk_headroom":
		return "scratch_disk"
	case "shared_input_cache":
		return "staging"
	case predicateStorageRoot, "checkpoint", "checkpoint_root":
		return "nas_storage"
	case "environment_preparation", "cleanup", "release_pending", "startup_release", "attempt_release":
		return "preparation"
	case predicateMaintenance, predicateDeviceAdmission, "availability", predicateSharedHostPressure, hostMaintenanceJobHold:
		return "drain_maintenance"
	case checkpointTargetHold, "environment", "native_network", "tools", predicateSharedHostProfile:
		return "target_portability"
	case "production_admission", "reservation", hostAvoidanceHold, "local_device_reservation", "local_max_jobs":
		return "fairness"
	default:
		// Preserve a new code verbatim until it can be assigned a family.
		return string(p)
	}
}
