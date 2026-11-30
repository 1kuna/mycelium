package myce

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// withAction gives a hold a site-specific owner and next action, keeping the
// kind's reason and clear condition.
func withAction(h *Hold, owner, next string) *Hold {
	h.Owner, h.Next = owner, next
	return h
}

// retag moves a job hold to another kind, keeping its evidence.
func (h *Hold) retag(kind, owner, next string) {
	*h = *withAction(newHold(kind, h.Detail), owner, next)
}

// Resolve findings already carry the field, reading side and remedy. Keep that
// evidence intact instead of replacing validation errors with a generic hold.
func ResolveFindingHold(findings []ResolveFinding) *Hold {
	var primary *ResolveFinding
	for i := range findings {
		f := &findings[i]
		if f.Field == "source" || strings.HasPrefix(f.Field, "run.command[") || strings.HasPrefix(f.Field, "args[") || f.Field == "allowed_machines" && strings.Contains(f.Problem, "host pin limits") {
			continue
		}
		primary = f
		break
	}
	if primary == nil {
		return nil
	}
	f := *primary
	owner := "consumer"
	if f.PathDiagnostic != nil && f.Side != "submitter" {
		owner = f.Side + " owner"
	}
	return withAction(newHold("unprepared", f.Problem), owner, f.Fix)
}

func (q *Queue) inventoryFresh(m *Machine) bool {
	return q.workerFresh(m, q.clock.Now())
}

func (q *Queue) deviceCapacityHold(j *Job, m *Machine) *Hold {
	if m.Disabled != "" || m.Leaving || m.Recovering || availabilityBlocked(m) ||
		q.maintenanceBlocked(hostID(m)) || q.deviceAdmissionBlocked(m) ||
		m.MemoryError != "" || inventoryWaitingReason(m) != "" || !environmentReady(j, m) {
		return nil
	}
	n := j.Spec.Needs
	if detail := q.cardWaitingReason(j, m); detail != "" {
		return newHold("capacity", detail)
	}
	if n.MemoryGB <= m.FreeMemoryGB {
		return nil
	}
	return newHold("capacity", fmt.Sprintf("%s: %.1f GiB accelerator memory needed, %.1f GiB free of %.1f GiB capacity", m.ID, n.MemoryGB, m.FreeMemoryGB, m.TotalMemoryGB))
}

func (q *Queue) maintenanceJobHold(hosts map[string]bool) *Hold {
	var reasons, owners, actions []string
	for _, host := range slices.Sorted(maps.Keys(hosts)) {
		h := q.maintenanceHold(host)
		reasons = append(reasons, h.Reason)
		owners = append(owners, h.Owner)
		actions = append(actions, h.Next)
	}
	slices.Sort(owners)
	h := newHold(hostMaintenanceJobHold, "")
	h.Reason = strings.Join(reasons, "; ")
	h.Owner = strings.Join(slices.Compact(owners), " or ")
	h.Next = strings.Join(actions, "; ")
	return h
}

// Classify the check on this exact native target. Active work and dispatchable
// offers outrank pending work and retained terminal reports on other targets.
func (q *Queue) nativeCheckProgress(candidate *Job, m *Machine, resolving bool) (hold *Hold, terminalReport, active bool) {
	e, work := candidate.Extensions[0], candidate.Spec.workType()
	host := hostID(m)
	view, _ := e.forMachine(m)
	_, baseline := view.baseline(work, m.GPU)
	if len(view.Check) == 0 || !baseline {
		h := withAction(newHold("execution_coverage", ""), ownerConsumer, "complete the adapter's native qualification command and baseline")
		h.Reason = "the registered variant has incomplete native qualification metadata"
		return holdSource(h, "registered variant check and baseline"), true, false
	}
	progress := func(reason, source, next string) *Hold {
		h := withAction(newHold("native_qualification", ""), ownerQueue, next)
		h.Reason = reason
		return holdSource(h, source)
	}
	for _, j := range q.liveJobs() {
		r := automaticExtensionCheck(j)
		if r == nil || r.Digest != e.Digest || r.Work != work || !matchingExtensionReport(e, m, *r) || terminal(j.State) || len(j.Spec.AllowedMachines) != 1 || j.Spec.AllowedMachines[0] != m.ID {
			continue
		}
		var reason string
		switch j.State {
		case "running", "stopping", "assigned":
			reason = "its native check " + ShortID(j.ID) + " is running on " + host
		default:
			reason = "its native check " + ShortID(j.ID) + " on " + host + " is " + j.State
			copy := *j
			if h := q.waitHold(&copy); h != nil {
				detail := compactLine(h.Detail)
				if h.Kind == memoryWaitReason || h.Kind == "host_memory_headroom" || h.Kind == "memory" {
					// A check is bound to one target. Keep the measured
					// operands, which usually come last in the explanation.
					detail = strings.Join(strings.Fields(h.Detail), " ")
				}
				reason += ": " + detail
			}
		}
		return progress(reason, "queued native check job", "wait; nothing to do"), false, true
	}

	tools, toolObservation := darwinQualificationTools(candidate, m)
	releasedWithoutVerdict := false
	for _, r := range m.ExtensionReports {
		if r.Work != work || !matchingExtensionReport(e, m, r) || r.Qualified || r.CheckID == "" || !terminal(r.CheckState) {
			continue
		}
		if q.automaticCheckRetryable(m.ID, r) {
			releasedWithoutVerdict = releasedWithoutVerdict || r.CheckState == "failed"
			continue
		}
		if r.CheckState == "cancelled" && terminalAutomaticCheckReport(r) {
			h := withAction(newHold("no_eligible_host", "the native check was cancelled"), ownerConsumer, "run an explicit native check on "+host)
			return holdSource(h, "native check cancellation"), true, false
		}
		reason, action := nativeFailureReason, nativeFailureAction
		if failure := q.qualificationCheckFailure(m.ID, r); failure != nil {
			var evidence string
			evidence, action = nativeCheckFailureText([]NativeCheckFailure{*failure})
			reason += ": " + evidence
		}
		h := withAction(newHold("no_eligible_host", ""), ownerConsumer, action)
		h.Reason = "no eligible host can currently receive a native check; " + reason
		source := nativeFailureSource
		if tools != "" {
			h.Reason += "; " + tools
		}
		if toolObservation != "" {
			h.Reason += "; " + toolObservation
			h.Owner, h.Next = darwinToolInstallationOwner, darwinToolInstallationAction
			source += " and worker tool inventory"
		}
		return holdSource(h, source), true, false
	}
	if toolObservation != "" {
		h := withAction(newHold("no_eligible_host", ""), darwinToolInstallationOwner, darwinToolInstallationAction)
		h.Reason = tools + "; " + toolObservation
		return holdSource(h, "worker tool inventory"), true, false
	}
	if resolving {
		if reason := q.nativeQualificationRefusal(candidate, m); reason != "" {
			h := newHold("no_eligible_host", reason)
			h.Reason = reason
			return holdSource(h, "registered variant and worker admission"), true, false
		}
	}
	reason, source := "native qualification on "+host+" is waiting for preparation or dispatch eligibility; no check has been submitted", "worker preparation and check admission"
	if releasedWithoutVerdict {
		reason, source = "the native check released its resources before its main command started; qualification remains pending", "accepted release and exact-attempt execution evidence"
	}
	for _, plan := range q.extensionQualificationPlan(m) {
		if plan.Report.Digest == e.Digest && plan.Report.Work == work {
			offer := "the queue submits its native check on " + host + " at that host's next check-in"
			if releasedWithoutVerdict {
				return progress(reason+"; "+offer, source, "wait for the automatic retry"), false, true
			}
			return progress(offer, "dispatchable native check offer", "wait; nothing to do"), false, true
		}
	}
	if resolving && !q.extensionQualificationDemand(e, m) {
		if !releasedWithoutVerdict {
			reason, source = "automatic native qualification requires submitted demand; resolve creates no check", "registered variant and queue qualification demand"
		}
		h := progress(reason, source, submitToQualify)
		h.Owner = ownerConsumer
		return h, false, false
	}
	next := "wait; nothing to do"
	if releasedWithoutVerdict {
		next = "wait for the automatic retry"
	} else if job, attempt := q.acceleratorPreparationHolder(m); job != "" && attempt > 0 {
		probe := &Job{Spec: Spec{ExtensionCheck: &ExtensionCheckRequest{Work: work}}, Extensions: []Extension{e}}
		if !environmentReady(probe, m) {
			reason = fmt.Sprintf("native qualification on %s needs extension preparation; accelerator attempt %s/%d still holds the worker; no check has been submitted", host, ShortID(job), attempt)
			source = "worker preparation exclusion and accelerator custody"
			next = "wait for the accelerator attempt to release"
		}
	}
	return progress(reason, source, next), false, false
}

// Kinds whose mechanism already says exactly why and who acts. Generic
// capacity kinds may still be refined by target coverage.
func specificWaitKind(kind string) bool {
	switch kind {
	case "capacity", "memory", "host_backfill", "no_eligible_host", "waiting_for_worker", "host_unavailable", "capability", "extension", "unknown_observation":
		return false
	}
	return true
}

func blockerRank(code string) int {
	switch code {
	case "building":
		return 0
	case "unprepared":
		return 1
	case "waiting_for_builder":
		return 2
	case "deterministically_failed":
		return 3
	default:
		return 4
	}
}

func (q *Queue) environmentHold(j *Job, m *Machine) *Hold {
	live := q.s.Machines[m.ID]
	if !q.inventoryFresh(live) {
		return withAction(newHold("unknown_observation", "inventory is missing or stale"), "queue owner", "restore fresh worker observations")
	}
	if environmentReady(j, m) {
		return nil
	}
	key := environmentKey(j, m)
	if j.CommandDiscovery != nil {
		keys := environmentFailureKeys(j, m)
		for _, r := range m.EnvironmentReports {
			if environmentReportMatches(r, m) && slices.Contains(keys, r.Key) && q.environmentReportBlocked(r) {
				key = r.Key
				break
			}
		}
	}
	if e := qualifiedExtension(j, m); e != nil {
		key = extensionPreparationKey(*e, m)
	}
	if key == "" {
		return nil
	}
	label := "environment"
	if extensionName.MatchString(key) {
		label += " " + key
	}
	b := withAction(newHold("unprepared", "no builder has started"), "queue", "wait; the queue prepares the immutable environment before launch")
	builder := m
	for _, view := range q.placementTargets(live) {
		if sameTarget(view, m) {
			builder = view
			break
		}
	}
	if !q.environmentPreparationAvailable(builder) {
		b.retag("waiting_for_builder", "queue owner", "wait for an eligible builder with a free preparation core, or restore builder availability")
	}
	startedAttempt := ""
	for _, p := range q.s.PreparationPlans {
		if p.Kind != "environment" || p.Machine != live.ID || p.Session != live.Session || p.Key != key {
			continue
		}
		b.retag("waiting_for_builder", "queue", "wait for the offered builder to start; ask the queue owner if the offer makes no progress")
		if p.Started {
			startedAttempt = p.Attempt
			b.retag("unknown_observation", "queue owner", "inspect the exact preparation attempt and restore its report")
			b.Detail = "preparation attempt " + startedAttempt + " authorized; no matching builder report observed"
			break
		}
	}
	for _, r := range live.EnvironmentReports {
		if r.Key != key || startedAttempt != "" && r.Attempt != startedAttempt || !environmentReportMatches(r, m) {
			continue
		}
		switch r.State {
		case "building":
			b.retag("building", "builder", "wait for preparation to finish; inspect environment logs if progress stalls")
			b.Detail = "builder reports " + r.State
			if r.Attempt != "" {
				b.Detail += " for preparation attempt " + r.Attempt
			}
		case "failed", "uploading":
			b.retag("deterministically_failed", ownerConsumer, "inspect the recorded failure for the frozen environment build")
			b.Detail = environmentFailureReason(r, j.Spec.Logs != "none")
			if environmentFailureKind(r) == "transient" {
				b.retag("waiting_for_builder", ownerQueue, "wait for the recorded retry")
			}
			holdSource(b, "matching environment preparation report")
		}
	}
	return b
}
