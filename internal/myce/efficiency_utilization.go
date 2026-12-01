package myce

import (
	"fmt"
	"maps"
	"slices"
	"strings"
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

// Would-fit blockers: the job fit physically once one inflated term is
// charged at its measurement.
const (
	fitHolderGrowth  = "holder_pending_growth" // running holders charged only up to their measured peak
	fitOwnCharge     = "own_charge"            // the job charged at its own measured peak
	fitCardExclusive = "card_exclusive_unmeasured_device"
	fitFence         = "accumulation_fence"
)

// targetOccupied: an attempt or a loaded model holds this card or CPU pool.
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
	for _, slot := range q.s.ModelSlots {
		if !slotOnTarget(slot, t) || !slotReservesMemory(slot) || slot.State == "unloaded" {
			continue
		}
		occupied = true
		if slot.Session != t.Session || slot.InFlight == 0 {
			continue
		}
		started := 0
		for _, call := range q.calls {
			if call.Machine == slot.Machine && call.Session == slot.Session && call.Attempt == slot.Attempt && call.Model == slot.Model && call.StartedAt != nil {
				if jobClass(callJob(call).Spec) == "production" {
					return true, slotProduction
				}
				activity = slotRunning
				started++
			}
		}
		unknown = unknown || started < slot.InFlight
	}
	if unknown {
		activity = ""
	}
	return occupied, activity
}

// measuredFitBlocker names what kept a refused job off target t when it fits
// physically there with one inflated term charged at its measurement, or ""
// when it does not fit even then (a real limit) or is not refused on room.
// It reads the ledger the scheduler already built; it never admits anything.
func (q *Queue) measuredFitBlocker(j *Job, t *Machine, kind string) string {
	if j.Spec.childFanOut() {
		j = q.fanOutTemplate(j)
		if j == nil {
			return ""
		}
	}
	candidates := q.memoryCandidates(j, t)
	if len(candidates) == 0 {
		return ""
	}
	c := candidates[0]
	if t.EffectiveCPUCores > 0 && jobCPUCharge(c, t) > t.FreeCPUCores {
		return "" // The memory counterfactual does not free any cores.
	}
	var room, releasable float64
	if usesMeasuredRAM(t) {
		if t.HostMemory == nil {
			return ""
		}
		room = t.HostMemory.RoomGB
	} else {
		l := q.hostMemoryLedgers[t.ID]
		if l == nil || !l.AvailableKnown {
			return ""
		}
		room, releasable = l.SignedRoomGB, q.releasableGrowth(t, l)
	}
	// The live host and any measured worker refusal must both support the
	// counterfactual. A device-only discount cannot cure a host RAM shortage.
	projected := q.launchCapacityProjection(c, t)
	room = min(room, projected.FreeHostMemoryGB-projected.hostReservationDebtGB)
	card := ""
	if !c.Spec.Needs.cpuOnly() && t.GPU != "cpu" && !q.batchSlotFree(t, c) {
		if !q.cardHolderUnmeasured(t) {
			return "" // The card's measured use leaves no room.
		}
		card = fitCardExclusive
	}
	charge := hostNeed(t, c.Spec.Needs.MemoryGB, c.Spec.Needs.HostMemoryGB)
	own := charge
	if peak, ok := ownMeasuredPeak(j); ok {
		own = max(c.Spec.Needs.MinHostMemoryGB, min(own, peak))
	}
	ram := ""
	switch {
	case charge <= room:
	case charge <= room+releasable:
		ram = fitHolderGrowth
	case own <= room+releasable:
		ram = fitOwnCharge
	default:
		return ""
	}
	switch {
	case ram != "" && card != "":
		return ram + "+" + card
	case ram != "":
		return ram
	case card != "":
		return card
	case kind == "host_backfill":
		// Room exists at current charges; a fence withholds it for other work.
		return fitFence
	}
	return ""
}

// releasableGrowth is the outstanding growth reserve the ledger holds for
// running attempts beyond what each has measurably used at its peak so far.
// Attempts with no fresh sample keep their whole reserve.
func (q *Queue) releasableGrowth(t *Machine, l *HostMemoryLedger) float64 {
	now, total := q.clock.Now(), 0.0
	for _, o := range l.Owners {
		if o.Kind != "attempt" || o.Execution == nil {
			continue
		}
		sample, ok := q.hostMemorySamples[o.Machine][attemptKey{o.Execution.ID, o.Execution.Attempt, o.Session}]
		if !ok || !sample.freshAt(now) {
			continue
		}
		current := pooledFootprint(sample, unifiedCUDA(t))
		total += max(0, o.GrowthGB-max(0, sample.peakGB-current))
	}
	return total
}

// A card holder with no fresh device sample: sharing is refused because the
// device peak is unknown, not because the card is measurably full.
func (q *Queue) cardHolderUnmeasured(t *Machine) bool {
	now := q.clock.Now()
	for _, j := range q.liveJobs() {
		if !batchReservesCapacity(j) || !batchOnTarget(j, t) {
			continue
		}
		s := q.hostMemorySamples[j.Machine][jobKey(*j)]
		if s.deviceAt.IsZero() || !now.Before(s.deviceAt.Add(deviceMemorySampleFreshFor)) {
			return true
		}
	}
	return false
}

// The job's own measured host peak: its retained accepted attempts, else its
// learned pool peak. Nothing measured means its charge stands.
func ownMeasuredPeak(j *Job) (float64, bool) {
	peak, ok := 0.0, false
	for _, f := range j.MemoryAttempts {
		if f.MemoryPeak != nil && f.LearningReason == "eligible" && f.MemoryPeak.HostGB != nil && validMemoryValue(*f.MemoryPeak.HostGB) {
			peak, ok = max(peak, *f.MemoryPeak.HostGB), true
		}
	}
	if !ok && j.Memory != nil && j.Memory.RAM.PeakGB > 0 {
		peak, ok = j.Memory.RAM.PeakGB, true
	}
	return peak, ok
}

// UtilizationReport integrates the same slot intervals for status and efficiency.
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

func (r *UtilizationReport) lines() []string {
	if r == nil {
		return nil
	}
	lines := []string{fmt.Sprintf("  utilization %s to %s: %.1f idle card-hours while compatible work waited; %.1f busy card-hours while more compatible work waited; %.1f unknown card-hours",
		r.Since.UTC().Format(time.RFC3339), r.Through.UTC().Format(time.RFC3339), r.IdleCardHoursWhileWait, r.BusyCardHoursWhileWait, r.UnknownCardHours)}
	for _, c := range r.Cards {
		lines = append(lines, fmt.Sprintf("    card %s/%s (%s, now %s): busy %.1f h; idle while work waited %.1f h%s; busy while more work waited %.1f h%s; idle with no demand %.1f h; held %.1f h%s; unknown %.1f h%s",
			c.Host, c.Device, c.Platform, c.Current, c.Hours[cardBusy], c.Hours[cardIdleWorkWaiting], reasonWords(c.IdleByReason)+reasonWords(c.IdleWouldFit), c.Hours[cardBusyWorkWaiting], reasonWords(c.BusyByReason)+reasonWords(c.BusyWouldFit), c.Hours[cardIdleNoDemand], c.Hours[cardHeld], reasonWords(c.HeldByReason), c.Hours[cardUnknown], reasonWords(c.UnknownByReason)))
	}
	if len(r.WouldFit) == 0 {
		lines = append(lines, "    would have fit at measured size: none observed")
	}
	for _, f := range r.WouldFit {
		lines = append(lines, fmt.Sprintf("    would have fit at measured size, blocked by %s: %d job episodes, %.1f job-hours", f.Blocker, f.Episodes, f.JobHours))
	}
	return lines
}

func reasonWords(byReason map[string]float64) string {
	if len(byReason) == 0 {
		return ""
	}
	parts := []string{}
	for _, reason := range slices.Sorted(maps.Keys(byReason)) {
		name := reason
		if name == "" {
			name = "unknown"
		}
		parts = append(parts, fmt.Sprintf("%s %.1f", name, byReason[reason]))
	}
	return " (" + strings.Join(parts, ", ") + ")"
}
