package myce

import (
	"time"
)

const (
	cardBusy            = "busy"
	cardBusyWorkWaiting = "busy_with_work_waiting"
	cardIdleWorkWaiting = "idle_with_work_waiting"
	cardIdleNoDemand    = "idle_no_demand"
	cardHeld            = "held"
	cardUnknown         = "unknown"
)

// targetOccupied: an attempt holds this card or CPU pool.
func (q *Queue) targetActivity(t *Machine) (occupied bool, activity string) {
	activity = slotIdle
	for _, j := range q.liveJobs() {
		if !batchReservesCapacity(j) || !(batchOnTarget(j, t) || t.Devices != nil && t.GPU == "cpu" && j.Machine == t.ID && j.Spec.Needs.cpuOnly()) {
			continue
		}
		occupied = true
		if j.StartedAt != nil && j.Session == t.Session {
			if jobClass(j.Spec) == "production" {
				return true, slotProduction
			}
			activity = slotRunning
		}
	}
	if t.GPU == "cpu" || t.Devices == nil {
		for _, prep := range q.s.PreparationPlans {
			if prep.Machine == t.ID && prep.Session == t.Session && prep.Kind == "environment" {
				occupied = true
			}
		}
		if m := q.s.Machines[t.ID]; m != nil && q.untrackedPreparations(m) > 0 {
			occupied = true
		}
	}
	unknown := false
	if unknown {
		activity = ""
	}
	return occupied, activity
}

type UtilizationReport struct {
	nonProductionHours     float64
	nonProductionBusyHours float64
	Since                  time.Time          `json:"since"`
	Through                time.Time          `json:"through"`
	IdleCardHoursWhileWait float64            `json:"idle_card_hours_while_work_waited"`
	BusyCardHoursWhileWait float64            `json:"busy_card_hours_while_work_waited"`
	UnknownCardHours       float64            `json:"unknown_card_hours"`
	Cards                  []CardUtilization  `json:"cards"`
	WouldFit               []WouldFitRow      `json:"would_have_fit_at_measured_size"`
	Intervals              []SlotIdleInterval `json:"intervals,omitempty"`
	Coverage               string             `json:"coverage"`
}

type CardUtilization struct {
	Host          string `json:"host"`
	Machine       string `json:"machine"`
	Device        string `json:"device"`
	Platform      string `json:"platform"`
	Current       string `json:"current_state"`
	CurrentReason string `json:"current_reason,omitempty"`
	// Hours by state, with one primary cause per waiting, held or unknown span.
	Hours           map[string]float64 `json:"state_hours"`
	IdleByReason    map[string]float64 `json:"idle_while_waiting_hours_by_reason,omitempty"`
	BusyByReason    map[string]float64 `json:"busy_while_waiting_hours_by_reason,omitempty"`
	HeldByReason    map[string]float64 `json:"held_hours_by_reason,omitempty"`
	UnknownByReason map[string]float64 `json:"unknown_hours_by_reason,omitempty"`
	IdleWouldFit    map[string]float64 `json:"idle_while_waiting_hours_by_measured_fit_blocker,omitempty"`
	BusyWouldFit    map[string]float64 `json:"busy_while_waiting_hours_by_measured_fit_blocker,omitempty"`
}

type WouldFitRow struct {
	Blocker  string  `json:"blocker"`
	Episodes int     `json:"job_episodes"`
	JobHours float64 `json:"job_hours"`
}
