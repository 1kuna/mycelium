package cli

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"mycelium/v7/contract"
)

func clauses(sep string, parts ...string) string {
	return strings.Join(slices.DeleteFunc(parts, func(s string) bool { return s == "" }), sep)
}

func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

var idleWords = map[contract.JobState]string{
	contract.StateQueued:   "waiting for a hypha to take this job",
	contract.StateRunning:  "running now",
	contract.StateStopping: "waiting for this attempt to stop",
}

// jobReason is the job's one current reason and its owner's next action.
func jobReason(j contract.Job) (reason, next string) {
	if h := j.Hold; h != nil && (j.State == contract.StateQueued || j.State == contract.StatePaused) {
		return cmpOr(h.Reason, strings.ReplaceAll(h.Kind, "_", " ")), h.Next
	}
	if j.Reason != "" {
		return j.Reason, ""
	}
	if c := j.ExecutionCause; c != nil && j.State == contract.StateFailed {
		return clauses(" ", c.Operation, c.Class, c.Code), ""
	}
	return idleWords[j.State], ""
}

func displayState(s contract.JobState) string {
	return cmpOr(strings.ReplaceAll(string(s), "_", " "), "unknown")
}

// statusLine is the state, attempt and machine, then the reason and next
// action, as one sentence each.
func statusLine(j contract.Job) string {
	reason, next := jobReason(j)
	attempt := ""
	if j.Attempt > 0 {
		attempt = fmt.Sprintf("attempt %d", j.Attempt)
	}
	head := clauses(" on ", clauses(" · ", displayState(j.State), attempt), j.Machine)
	environment := ""
	if p := j.EnvironmentPreparation; p != nil {
		environment = fmt.Sprintf("Environment %s on %s", p.State, p.Machine)
		if p.Detail != "" {
			environment += " (" + p.Detail + ")"
		}
	}
	return clauses(". ", head, clauses("; next: ", oneLine(reason), oneLine(next)), environment, strings.Join(j.VariantAdvice, " "))
}

func waitLine(s contract.WaitState) string {
	return s.ID + " " + statusLine(contract.Job{ID: s.ID, State: s.State, Reason: s.Reason, VariantAdvice: s.VariantAdvice})
}

// fleetSummary is the fleet's state, its counts and the first thing that
// needs someone, with that thing's next action.
func fleetSummary(s contract.CompactStatus) (state, sentence, next string) {
	state, next = "ok", "none"
	sentence = fmt.Sprintf("%d running, %d waiting, %d paused; %d of %d hyphae available",
		s.Counts["running"], s.Counts["waiting"], s.Counts["paused"], s.Counts["available"], len(s.Machines))
	attention := func(reason, action string) {
		if state == "ok" {
			state, sentence, next = "attention", sentence+"; "+oneLine(reason), action
		}
	}
	for _, h := range slices.Sorted(maps.Keys(s.Hosts)) {
		attention("host "+h+" is "+s.Hosts[h], "myce host status "+h)
	}
	if d := s.Numbers.IdleWhileWaitingDefectSlotHours; d > 0 {
		attention(fmt.Sprintf("idle while waiting: %.1f slot-hours with no legitimate reason", d), "myce status --sections idle")
	}
	for _, j := range s.Jobs {
		if len(j.VariantAdvice) > 0 {
			attention("unused capacity for job "+j.ID+" waiting in "+j.Project, j.VariantAdvice[0])
		}
	}
	for _, j := range append(slices.Clone(s.Jobs), s.Paused...) {
		if j.Next != "" {
			attention("job "+j.ID+" "+string(j.State)+": "+j.Reason, j.Next)
		}
	}
	for _, a := range s.Alerts {
		if a.Code == "webhook_retrying" {
			attention(a.Text, "check the webhook receivers")
		}
	}
	if len(s.Alerts) > 0 {
		attention(fmt.Sprintf("alerts active in %d kinds", len(s.Alerts)), "myce status --sections alerts")
	}
	return state, sentence, next
}
