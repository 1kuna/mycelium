package cli

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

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
	if c := j.ExecutionCause; j.State == contract.StateFailed && c != nil && c.Operation == "sidecar" && c.DetailCode != "" {
		return clauses(". ", j.Reason, strings.ReplaceAll(c.DetailCode, "_", " ")), ""
	}
	if reason, next := j.RefusedResult(); reason != "" && j.State == contract.StateSucceeded {
		return reason, next
	}
	if j.Stall != nil {
		return j.Stall.String(), j.Stall.Action(j.ID)
	}
	if h := j.Hold; h != nil {
		reason = cmpOr(h.Summary(), strings.ReplaceAll(h.Kind, "_", " "))
		if j.State.Terminal() {
			return clauses(". ", j.Reason, "Last wait: "+reason), ""
		}
		return reason, h.Next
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
	if v := j.EnvironmentView; v != nil && v.Method == "" && v.Reason != "" && !j.State.Terminal() {
		environment = clauses(". ", environment, "Environment: "+oneLine(v.Reason))
	}
	if c := j.ExecutionCause; (j.State == contract.StateQueued || j.State == contract.StateFailed) &&
		c != nil && c.Operation == "environment" && c.DetailCode != "" && !strings.Contains(reason, c.DetailCode) {
		if j.State == contract.StateQueued && c.BuildDiskReservationGrew() {
			environment = clauses(". ", environment, fmt.Sprintf("Build reservation adjusted%s (%s). %s", c.BuildTiming(), c.DetailCode, contract.BuildReservationReason))
		} else {
			environment = clauses(". ", environment, fmt.Sprintf("Environment failure%s (%s): %s", c.BuildTiming(), c.DetailCode, oneLine(c.Reason)))
		}
	}
	if j.Spec.JobPriority != "" {
		head = clauses(" · ", head, "priority "+j.Spec.JobPriority)
	}
	parts := []string{head, clauses("; next: ", oneLine(reason), oneLine(next))}
	if j.Stall == nil && j.StartedAt != nil && j.QuietSeconds > time.Since(*j.StartedAt).Seconds()/2 {
		parts = append(parts, fmt.Sprintf("No CPU, disk, GPU or output for %s, which earlier runs do not show to be a stall", time.Duration(j.QuietSeconds)*time.Second))
	}
	if j.Stall == nil && j.StartedAt != nil && j.WaitedSeconds > time.Since(*j.StartedAt).Seconds()/2 {
		parts = append(parts, fmt.Sprintf("Other work had the processors for %s of its run", time.Duration(j.WaitedSeconds)*time.Second))
	}
	for _, group := range j.PieceHolds {
		detail := oneLine(group.Hold.Summary())
		if j.State.Terminal() {
			detail = "last wait: " + detail
		} else {
			detail = clauses("; next: ", detail, oneLine(group.Hold.Next))
		}
		parts = append(parts, fmt.Sprintf("%d %s: %s", group.Count, plural(group.Count, "piece"), detail))
	}
	return clauses(". ", append(parts, environment, strings.Join(j.VariantAdvice, " "))...)
}

func waitLine(s contract.WaitState) string {
	line := statusLine(contract.Job{Spec: contract.Spec{JobPriority: s.Priority}, ID: s.ID, State: s.State, Reason: s.Reason, Hold: s.Hold, PieceHolds: s.PieceHolds, VariantAdvice: s.VariantAdvice, Stall: s.Stall})
	return s.ID + " " + clauses("; next: ", line, s.Next)
}

// Delay reports need the time of this read and the number of actual starts.
// An attempt can be granted and refused before the command starts.
func jobGuidance(j contract.Job, observed time.Time) string {
	switch j.State {
	case contract.StateFailed:
		return "next: " + j.FailureAction()
	case contract.StatePaused, contract.StateQueued:
		line := fmt.Sprintf("client time %s · starts %d", observed.Format(time.RFC3339), j.Starts)
		if h := j.Hold; h != nil && h.Owner != "" {
			line += " · owner " + string(h.Owner)
		}
		return line
	}
	return ""
}

func printPortability(out io.Writer, p *contract.JobPortability) error {
	if p == nil {
		return nil
	}
	var missing, idle int
	var reasoned, unreasoned []string
	targets, fields := map[string]bool{}, map[string]bool{}
	for _, block := range p.Blocked {
		if block.Cause == contract.CapacityVariant {
			missing++
			if block.Idle {
				idle++
			}
			for _, t := range block.Targets {
				targets[t.OS+"/"+t.Arch+"/"+t.Platform] = true
			}
		}
		noReason := false
		for _, placement := range block.Placement {
			if placement.Unreasoned {
				fields[placement.Field] = true
				noReason = true
			}
		}
		if noReason {
			unreasoned = append(unreasoned, block.Machine)
		} else if len(block.Placement) > 0 {
			reasoned = append(reasoned, block.Machine)
		}
	}
	line := []string{fmt.Sprintf("Portability: %d of %d fleet %s eligible", p.EligibleMachines, p.FleetMachines, plural(p.FleetMachines, "machine"))}
	if missing > 0 {
		capacity := fmt.Sprintf("%d %s", missing, plural(missing, "machine"))
		if idle == missing {
			capacity = fmt.Sprintf("%d idle %s", idle, plural(idle, "machine"))
		} else if idle > 0 {
			capacity += fmt.Sprintf(", %d with idle capacity", idle)
		}
		line = append(line, fmt.Sprintf("Add and test variants for %s (%s)", capacity, strings.Join(slices.Sorted(maps.Keys(targets)), ", ")))
	}
	if len(unreasoned) > 0 {
		line = append(line, fmt.Sprintf("Placement without a reason (%s) blocks %s", strings.Join(slices.Sorted(maps.Keys(fields)), ", "), strings.Join(unreasoned, ", ")))
	}
	if len(reasoned) > 0 {
		line = append(line, fmt.Sprintf("Placement blocks %s, review if flexible", strings.Join(reasoned, ", ")))
	}
	for _, comparison := range p.Comparisons {
		line = append(line, strings.TrimSuffix(comparison, "."))
	}
	if p.HostPeak != 0 {
		line = append(line, fmt.Sprintf("Observed host peak %.2f GiB", float64(p.HostPeak)/(1<<30)))
	}
	if p.DevicePeak != 0 {
		line = append(line, fmt.Sprintf("Observed device peak %.2f GiB", float64(p.DevicePeak)/(1<<30)))
	}
	_, err := fmt.Fprintln(out, strings.Join(line, ". ")+".")
	return err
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
		host, _, _ := strings.Cut(h, "/")
		attention("host "+h+" is "+s.Hosts[h], "myce host status "+host)
	}
	if d := s.Numbers.IdleWhileWaitingDefectSlotHours; d > 0 {
		attention(fmt.Sprintf("idle while waiting: %.1f device or CPU pool hours with no legitimate reason", d), "myce status --sections idle")
	}
	for _, j := range s.Jobs {
		if len(j.VariantAdvice) > 0 {
			attention("unused capacity for job "+j.ID+" waiting in "+j.Project, j.VariantAdvice[0])
		}
	}
	for _, j := range append(slices.Clone(s.Jobs), s.Paused...) {
		if j.Next != "" && (j.Hold == nil || j.Hold.Owner != contract.OwnerMycelium) {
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
