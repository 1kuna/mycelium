package cli

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func clauses(sep string, parts ...string) string {
	return strings.Join(slices.DeleteFunc(parts, func(s string) bool { return s == "" }), sep)
}

type recoveryFlagsKey struct{}

// connectionCommand carries the caller's queue selection to another subcommand.
func connectionCommand(f *flag.FlagSet, c *client.Client, args ...string) string {
	args = appendConnectionFlags(f, args, nil)
	if args == nil {
		return ""
	}
	return safeRetryWords(c, args)
}

// Append only effective connection options. Authentication tokens stay local.
func appendConnectionFlags(f *flag.FlagSet, args []string, rebase func(string) string) []string {
	if isSet(f, "queue") {
		address := f.Lookup("queue").Value.String()
		u, err := url.Parse(address)
		if err != nil || u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
			return nil
		}
	}
	for _, option := range []string{"queue", "config", "joining-file"} {
		if isSet(f, option) {
			value := f.Lookup(option).Value.String()
			if rebase != nil && option != "queue" {
				value = rebase(value)
			}
			if strings.ContainsFunc(value, func(r rune) bool {
				return unicode.IsControl(r) || r == '\u2028' || r == '\u2029'
			}) {
				return nil
			}
			args = append(args, "--"+option, value)
		}
	}
	return args
}

// Finish the next-step text here, so rendering never rewrites quoted arguments.
func resumeHold(ctx context.Context, c *client.Client, h *contract.Hold) *contract.Hold {
	if h == nil {
		return nil
	}
	code := cmp.Or(h.Code, h.Kind)
	hold := *h
	if code != contract.ReasonPaused && code != contract.ReasonNeedsYou {
		hold.Next = oneLine(h.Next)
		return &hold
	}
	hold.Next = "resume the pause using the same queue and authentication"
	if code == contract.ReasonNeedsYou {
		hold.Next = "fix the inputs or checkpoint, then " + hold.Next
	}
	f, ok := ctx.Value(recoveryFlagsKey{}).(*flag.FlagSet)
	if !ok || isSet(f, "token") || !simpleWord.MatchString(h.ResumeJob) || strings.HasPrefix(h.ResumeJob, "-") {
		return &hold
	}
	if command := connectionCommand(f, c, "myce", "resume", h.ResumeJob); command != "" {
		hold.Next = command
		if code == contract.ReasonNeedsYou {
			hold.Next = "fix the inputs or checkpoint, then run " + command
		}
	}
	return &hold
}

func endedHold(h contract.Hold) string {
	h.Deadline = nil
	return h.Summary()
}

func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

var idleWords = map[contract.JobState]string{
	contract.StateQueued:   "waiting for a hypha to take this job",
	contract.StateRunning:  "the worker has not reported the command's start yet",
	contract.StateStopping: "waiting for this attempt to stop",
}

// jobReason is the job's one current reason and its owner's next action.
func jobReason(j contract.Job) (reason, next string) {
	if c := j.ExecutionCause; j.State == contract.StateFailed && c != nil && c.Operation == "sidecar" && c.DetailCode != "" {
		return clauses(". ", j.Reason, strings.ReplaceAll(c.DetailCode, "_", " ")), ""
	}
	if reason, next := j.RefusedResult(); reason != "" && j.State == contract.StateSucceeded {
		return reason, oneLine(next)
	}
	if j.Stall != nil {
		return j.Stall.String(), j.Stall.Action(j.ID)
	}
	if h := j.Hold; h != nil {
		fallback := strings.ReplaceAll(h.Kind, "_", " ")
		if j.State.Terminal() {
			return clauses(". ", j.Reason, "Last wait: "+cmpOr(endedHold(*h), fallback)), ""
		}
		return cmpOr(h.Summary(), fallback), h.Next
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
	lastWait := ""
	if j.LastWaitReason != "" {
		lastWait = "Last wait: " + strings.ReplaceAll(j.LastWaitReason, "_", " ")
	}
	return clauses(". ", statusLineWithStart(j, j.NoStartRecorded(), elapsed(j)), lastWait, oneLine(j.CheckpointWarning), setupPhaseText(j.WorkerSetup))
}

func setupPhaseText(setup *contract.WorkerSetup) string {
	if setup == nil {
		return ""
	}
	const slow = 2 * time.Second
	var lines []string
	if in := setup.Phases.SlowestInput; seconds(setup.StagingSeconds) >= slow && in.Total > 0 {
		size := ""
		if in.Bytes > 0 {
			size = fmt.Sprintf(", %.2f MB", float64(in.Bytes)/1e6)
		}
		fetch := "fetch/verify"
		if in.Tree {
			fetch = "fetch/verify/build"
		}
		lines = append(lines, fmt.Sprintf("Staging %s (slowest input %s%s, cache wait %s, %s %s)",
			span(seconds(setup.StagingSeconds)), in.Total.Round(time.Millisecond), size,
			in.Wait.Round(time.Millisecond), fetch, in.Fetch.Round(time.Millisecond)))
	}
	env := setup.Phases.Environment
	if env.Wait+env.Install+env.Activate+env.Publish >= slow {
		lines = append(lines, fmt.Sprintf("Environment (build wait %s, download/install %s, activation %s, publish %s)",
			env.Wait.Round(time.Millisecond), env.Install.Round(time.Millisecond),
			env.Activate.Round(time.Millisecond), env.Publish.Round(time.Millisecond)))
	}
	return strings.Join(lines, ". ")
}

func statusLineWithStart(j contract.Job, noStartRecorded bool, duration string) string {
	reason, next := jobReason(j)
	if noStartRecorded {
		reason = clauses(". ", reason, "No command start recorded")
	}
	attempt := ""
	if j.Attempt > 0 {
		attempt = fmt.Sprintf("attempt %d", j.Attempt)
	}
	head := clauses(" on ", clauses(" · ", clauses(" ", displayState(j.State), duration), attempt), j.Machine)
	if timing := timingText(j.State, j.Machine, j.Timing); timing != "" {
		head = jobVerdict(j.State, j.ExitCode) + " " + timing
	}
	if j.State == contract.StateRunning && j.StartedAt != nil && reason == idleWords[j.State] {
		reason = ""
	}
	environment := ""
	if p := j.EnvironmentPreparation; p != nil {
		environment = fmt.Sprintf("Environment %s on %s", p.State, p.Machine)
		if p.Detail != "" {
			environment += " (" + p.Detail + ")"
		}
	}
	if v := j.EnvironmentView; v != nil && !j.State.Terminal() {
		if v.Method == "" && v.Reason != "" {
			environment = clauses(". ", environment, "Environment: "+oneLine(v.Reason))
		}
		if v.TemporaryReason != "" {
			environment = clauses(". ", environment, "Temporary storage: "+oneLine(v.TemporaryReason))
		}
	}
	if c := j.ExecutionCause; (j.State == contract.StateQueued || j.State == contract.StateFailed) &&
		c != nil && c.Operation == "environment" && c.DetailCode != "" &&
		!strings.Contains(reason, c.DetailCode) && (c.Reason == "" || !strings.Contains(reason, c.Reason)) {
		if j.State == contract.StateQueued && c.BuildDiskReservationGrew() {
			environment = clauses(". ", environment, fmt.Sprintf("Build reservation adjusted%s (%s). %s", c.BuildTiming(), c.DetailCode, contract.BuildReservationReason))
		} else {
			environment = clauses(". ", environment, fmt.Sprintf("Environment failure%s (%s): %s", c.BuildTiming(), c.DetailCode, oneLine(c.Reason)))
		}
	}
	if j.Spec.JobPriority != "" && j.Spec.JobPriority != "normal" {
		head = clauses(" · ", head, "priority "+j.Spec.JobPriority)
	}
	parts := []string{head, clauses("; next: ", oneLine(reason), next)}
	if p := j.ApplicationProgress; p != nil && p.Attempt == j.Attempt && p.TotalWorkKnown && !j.State.Terminal() {
		parts = append(parts, fmt.Sprintf("Progress %g of %g %s, reported %s ago", p.Completed, p.Total, p.Unit, span(seconds(p.AgeSeconds))))
	}
	if j.Stall == nil && j.StartedAt != nil && j.QuietSeconds >= 60 && j.QuietSeconds > time.Since(*j.StartedAt).Seconds()/2 {
		parts = append(parts, fmt.Sprintf("No CPU, disk, GPU or output for %s, which earlier runs do not show to be a stall", time.Duration(j.QuietSeconds)*time.Second))
	}
	if j.Stall == nil && j.StartedAt != nil && j.WaitedSeconds > time.Since(*j.StartedAt).Seconds()/2 {
		parts = append(parts, fmt.Sprintf("Other work had the processors for %s of its run", time.Duration(j.WaitedSeconds)*time.Second))
	}
	if j.State == contract.StateRunning && j.StaysWhy != "" && !strings.Contains(reason, j.StaysWhy) {
		parts = append(parts, "It can't move to another machine: "+j.StaysWhy)
	}
	if j.State == contract.StateFailed && j.CPU != nil {
		got := "It got " + span(seconds(j.CPU.Seconds)) + " of processor time"
		if j.CPU.WaitedSeconds >= 1 {
			got += " and stood ready for " + span(seconds(j.CPU.WaitedSeconds)) + " while other work had the processors"
		}
		parts = append(parts, got)
	}
	for _, group := range j.PieceHolds {
		detail := oneLine(group.Hold.Summary())
		if j.State.Terminal() {
			detail = "last wait: " + oneLine(endedHold(group.Hold))
		} else {
			detail = clauses("; next: ", detail, group.Hold.Next)
		}
		parts = append(parts, fmt.Sprintf("%d %s: %s", group.Count, plural(group.Count, "piece"), detail))
	}
	return clauses(". ", append(parts, environment)...)
}

func detailedWait(s contract.WaitState) string {
	return clauses(". ", waitLine(s), strings.Join(s.VariantAdvice, " "))
}

func waitLine(s contract.WaitState) string {
	line := statusLineWithStart(contract.Job{Spec: contract.Spec{JobPriority: s.Priority}, ID: s.ID, State: s.State, StartedAt: s.StartedAt, Reason: s.Reason, Hold: s.Hold, PieceHolds: s.PieceHolds, Stall: s.Stall, ExitCode: s.ExitCode, Timing: s.Timing}, s.NoStartRecorded, "")
	return s.ID + " " + clauses("; next: ", line, s.Next)
}

func jobVerdict(state contract.JobState, code *int) string {
	head := displayState(state)
	if code != nil && *code != 0 {
		head += fmt.Sprintf(" with exit code %d", *code)
	}
	return head
}

func timingText(state contract.JobState, machine string, t *contract.JobTiming) string {
	if t == nil || t.CommandStarts == 0 {
		return ""
	}
	if t.CommandStarts == 1 && (t.LastRunSeconds == nil ||
		t.ElapsedSeconds-*t.LastRunSeconds < max(1, *t.LastRunSeconds)) {
		return "" // keep the short line when the command was most of the wait
	}
	since := " since it was sent"
	if state.Terminal() {
		since = " after it was sent"
	}
	run := ""
	if t.LastRunSeconds != nil {
		label := "last run"
		if t.CommandStarts == 1 {
			label = "ran"
		}
		if state == contract.StateRunning {
			label = "current run"
		}
		run = clauses(" on ", label+" "+seconds(*t.LastRunSeconds).Round(time.Second).String(), machine)
	}
	elapsed := seconds(t.ElapsedSeconds).Round(time.Second).String() + since
	if t.CommandStarts == 1 {
		return clauses(" · ", elapsed, run)
	}
	starts := fmt.Sprintf("started %d times", t.CommandStarts)
	if t.InterruptedSeconds != nil {
		starts += ", " + seconds(*t.InterruptedSeconds).Round(time.Second).String() + " lost to interruptions"
	}
	return clauses(" · ", elapsed, run, starts)
}

func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// span is a duration to the precision a reader uses.
func span(d time.Duration) string {
	if d < 10*time.Minute {
		return d.Round(time.Second).String()
	}
	return strings.TrimSuffix(d.Round(time.Minute).String(), "0s")
}

// elapsed is how long the job has been in this state, or how it ended. An
// attempt can be granted and refused before the command starts, so a job
// that waits also says how often its command really started.
func elapsed(j contract.Job) string {
	switch {
	case j.State == contract.StateQueued || j.State == contract.StatePaused:
		since := j.WaitingSince
		if since.IsZero() {
			since = j.Queued
		}
		if since.IsZero() {
			return "" // a wait reply carries neither times nor starts
		}
		starts := "never started"
		if j.Starts > 0 {
			starts = fmt.Sprintf("started %d %s", j.Starts, plural(j.Starts, "time"))
		}
		return "for " + span(time.Since(since)) + ", " + starts
	case j.State == contract.StateRunning && j.StartedAt != nil:
		return "for " + span(time.Since(*j.StartedAt))
	case j.State == contract.StateRunning && j.AssignedAt != nil:
		return "(taken " + span(time.Since(*j.AssignedAt)) + " ago)"
	case j.State.Terminal() && j.FinishedAt != nil:
		took, code := "", ""
		if j.StartedAt != nil {
			took = "after " + span(j.FinishedAt.Sub(*j.StartedAt))
		}
		if j.ExitCode != nil && *j.ExitCode != 0 {
			code = fmt.Sprintf("with exit code %d", *j.ExitCode)
		}
		return clauses(", ", clauses(" ", code, took), span(time.Since(*j.FinishedAt))+" ago")
	}
	return ""
}

func jobGuidance(j contract.Job) string {
	if j.State == contract.StateFailed {
		return "next: " + j.FailureAction()
	}
	return ""
}

// projectLines counts the caller's jobs, names the ones that run, and counts
// everyone else's.
func projectLines(project string, jobs []contract.CompactJob) string {
	const named = 8
	counts, others := map[contract.JobState]int{}, 0
	var running []string
	for _, j := range jobs {
		if j.Project != project {
			others++
			continue
		}
		if j.Parent != "" {
			continue // its fan-out stands for it
		}
		counts[j.State]++
		if j.State == contract.StateRunning {
			line := clauses(" ", j.ID, j.Name) + clauses(" on ", " running", j.Machine)
			if j.Stall != nil {
				line = clauses(" ", j.ID, j.Name) + " " + j.Stall.String() + "; next: " + j.Stall.Action(j.ID)
			}
			running = append(running, line)
		}
	}
	var parts []string
	for _, state := range []contract.JobState{contract.StateRunning, contract.StateStopping, contract.StateQueued, contract.StatePaused} {
		if counts[state] > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", counts[state], state))
		}
	}
	if len(running) > named {
		running = append(running[:named], fmt.Sprintf("%d more running", len(running)-named))
	}
	head := project + ": " + cmpOr(strings.Join(parts, ", "), "no active jobs")
	if others > 0 {
		head += fmt.Sprintf(". Other projects have %d jobs here (all of them: myce status --sections jobs)", others)
	}
	return clauses("\n", head, strings.Join(running, "\n"))
}

// machineLines names the workers' release once when they all agree.
func machineLines(machines []contract.CompactMachine) string {
	var out strings.Builder
	groups, order := map[string][]string{}, []string{}
	for _, m := range machines {
		if m.Version != "" || m.WorkerService != "" {
			text := fmt.Sprintf("reported binary %s · worker service %s", cmpOr(oneLine(m.Version), "unknown"), cmpOr(oneLine(m.WorkerService), "unknown"))
			if groups[text] == nil {
				order = append(order, text)
			}
			groups[text] = append(groups[text], m.ID)
		}
		if reason := oneLine(m.DarwinPlainJobFailure); reason != "" {
			fmt.Fprintf(&out, "%s plain macOS jobs unavailable: %s\n", m.ID, reason)
		}
		if reason := oneLine(m.WheelImageViewFailure); reason != "" {
			fmt.Fprintf(&out, "%s wheel images unavailable: %s\n", m.ID, reason)
		}
		if warning := oneLine(m.CgroupWarning); warning != "" {
			fmt.Fprintf(&out, "%s %s\n", m.ID, warning)
		}
	}
	for _, text := range order {
		fmt.Fprintf(&out, "%s %s\n", strings.Join(groups[text], ", "), text)
	}
	return out.String()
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
		kinds := make(map[string]struct{})
		for _, a := range s.Alerts {
			kinds[a.Code] = struct{}{}
		}
		attention(fmt.Sprintf("alerts active in %d %s", len(kinds), plural(len(kinds), "kind")), "myce status --sections alerts")
	}
	return state, sentence, next
}
