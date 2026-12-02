package myce

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// A fully dispatched parent is an aggregate. Its pieces own any remaining
// placement waits, including when one of them holds an accelerator card.
func fanOutDispatchedHold(j *Job) *Hold {
	if !j.Spec.childFanOut() || j.FanOut == nil || len(j.FanOut.Children) == 0 || j.FanOut.Next < len(j.Spec.FanOut.Pieces) {
		return nil
	}
	detail := fmt.Sprintf("%d/%d pieces accepted", len(j.FanOut.Results), len(j.Spec.FanOut.Pieces))
	if len(j.FanOut.Children) == 1 {
		detail += "; dispatched job " + j.FanOut.Children[0]
	}
	return newHold("fan_out_dispatched", detail)
}

// A dead end is a wait the queue itself judges waiting cannot clear. It fails
// the job at once with one sentence and one action instead of leaving it
// queued for days. Capacity, preparation, qualification the queue runs itself,
// dependencies and holds all stay waits. Runs once per queue tick.
func (q *Queue) maintainDeadEndWaits() {
	now := q.clock.Now()
	for _, j := range q.liveJobs() {
		// A fan-out parent is the placement unit until its first piece exists.
		started := j.Spec.childFanOut() && j.FanOut != nil && len(j.FanOut.Children) > 0
		if j.State != "queued" || cancelled(j) || started || j.Batch != nil || !dependencyReady(j) || j.Attempt > 0 && !j.ReleaseConfirmed {
			continue
		}
		reason := q.deadEndReason(j)
		if reason == "" {
			continue
		}
		q.touchJob(j.ID)
		j.State, j.Reason, j.DiagnosticCode, j.FinishedAt = "failed", reason, deadEndWait, &now
		for i := range j.Copies {
			j.Copies[i].Recoverable = false
		}
	}
}

const deadEndWait = "dead_end_wait"

func (q *Queue) deadEndReason(j *Job) string {
	if why := q.variantDeadEnd(j); why != "" {
		return why
	}
	return q.environmentDeadEnd(j)
}

// variantDeadEnd fails a job when every known machine reports its OS and
// architecture and none offers any of its variants' exact targets. A machine
// whose device is briefly unreported still counts by its known accelerators.
func (q *Queue) variantDeadEnd(j *Job) string {
	if !j.Spec.hasVariants() {
		return ""
	}
	for _, name := range j.Spec.AllowedMachines {
		if q.s.Machines[name] == nil {
			return "" // a named worker may still join
		}
	}
	fleet := map[string]bool{}
	for _, owner := range q.s.Machines {
		if owner.Replacement != nil || !q.jobAllowsMachine(j, owner.ID) {
			continue
		}
		if owner.CapabilityProfile == nil {
			return "" // unknown OS/arch cannot rule out a variant
		}
		for _, t := range possibleTargets(owner) {
			if j.Spec.variant(t) != nil && variantBackendAllowed(j, t.Platform) {
				return ""
			}
			fleet[targetLabel(t)] = true
		}
	}
	if len(fleet) == 0 {
		return ""
	}
	if darwinDeveloperToolsRequired(j) {
		return "dead end: " + darwinToolsReason + "; action: " + darwinToolsAction
	}
	declared := []string{}
	for _, v := range j.Spec.Variants {
		declared = append(declared, targetLabel(v.Target))
	}
	known := slices.Sorted(maps.Keys(fleet))
	return fmt.Sprintf("dead end: no variant matches a known host (declared %s; hosts offer %s); action: add a variant for one of the offered targets and resubmit", strings.Join(placementStrings(declared), ", "), strings.Join(known, ", "))
}

// Targets a host can offer even while a device is briefly unreported.
func possibleTargets(owner *Machine) []ExecutionTarget {
	base := machineTarget(owner)
	platforms := []string{"cpu", owner.GPU}
	for _, d := range owner.Devices {
		platforms = append(platforms, d.Platform)
	}
	for _, a := range owner.CapabilityProfile.Accelerators {
		platforms = append(platforms, a.Type)
	}
	var out []ExecutionTarget
	for _, p := range platforms {
		if p != "" {
			out = append(out, ExecutionTarget{OS: base.OS, Arch: base.Arch, Platform: p})
		}
	}
	return out
}
