package myce

import (
	"encoding/json"
	"time"

	"mycelium/internal/placement"
)

const (
	idleMissingReport    = "missing_report"
	idleStaleInventory   = "stale_inventory"
	idleDisplacedCapture = "displaced_capture"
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

// SlotRefusal is why a slot with demand isn't running it: the blocking
// reason's code, and the rule that reason breaks when the idle time is a
// defect (#2847).
type SlotRefusal struct {
	Activity  string             `json:"activity,omitempty"`
	Predicate AdmissionPredicate `json:"predicate,omitempty"`
	Defect    string             `json:"defect,omitempty"`
	Source    string             `json:"source,omitempty"`
}

// slotDemand is a job that uses the slot, and the reason it isn't running
// there: its plan reason on the slot's machine, its own wait when it fits
// there, or its pending offer there.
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
		// In stable job order, the first defect names the slot's refusal,
		// else the first reason: the slot is idle legitimately only while
		// every job that could use it waits legitimately.
		if rule := d.why.Broken(now); e.slot.Predicate == "" || rule != "" && e.slot.Defect == "" {
			e.slot, e.Reason = SlotRefusal{Predicate: AdmissionPredicate(d.why.Code), Defect: rule, Source: "placement"}, AdmissionPredicate(d.why.Code)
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
// blocking reason's code.
type AdmissionPredicate string

const (
	predicateDeviceAdmission    AdmissionPredicate = "device_admission"
	predicateLeaving            AdmissionPredicate = "leaving"
	predicateMaintenance        AdmissionPredicate = "maintenance"
	predicateSharedHostProfile  AdmissionPredicate = "shared_host_profile"
	predicateSharedHostPressure AdmissionPredicate = "shared_host_pressure"
	predicateStorageRoot        AdmissionPredicate = "storage_root"
)
