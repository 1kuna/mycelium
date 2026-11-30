package myce

import (
	"cmp"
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

// Called only on detached observation copies. Sort by the shared closest-fit
// ordering so targeted GET, aggregate status and resolve choose the same cause.
func (q *Queue) jobHold(j *Job, resolving bool, scans ...*placementScan) (blocker *Hold) {
	if j.State != "queued" {
		return nil
	}
	hostHint, deviceHint := admissionMemoryHints(j)
	if hostHint > 0 || deviceHint > 0 || hasDiskHints(j.Spec.Disk) {
		defer func() {
			if blocker == nil {
				return
			}
			copy := *blocker
			if copy.Detail != "" {
				copy.Detail += ". "
			}
			copy.Detail += "Declared RAM, device memory and disk figures are placement hints. Admission checks measured room, known writes and explicit minimums."
			blocker = &copy
		}()
	}
	if q.startCapacityPaused(j) {
		// Every blocker owns its diagnosis, including environment and stale
		// inventory returns below. Keep the suspended budget visible with it.
		defer func() {
			if blocker != nil {
				blocker.Detail += "; " + pausedStartBudget(j)
			}
		}()
	}
	// The scheduler's wait, as its projection computed it when one did.
	wait := j.wait
	if wait == nil {
		wait = q.waitHold(j, scans...)
	}
	if wait.Kind == checkpointInputExpiryDue || wait.Kind == "fan_out_dispatched" {
		return wait
	}
	if !dependencyReady(j) {
		copy := *j
		copy.Reason = wait.Detail
		return newHold("upstream", q.statusWaitingReasonDetail(&copy))
	}
	type observation struct {
		fit targetFit
		job *Job
		m   *Machine
	}
	var targets []observation
	var sharedRefusals []string
	compatibleHosts := map[string]bool{}
	freshTargets := false
	var maintainedHosts map[string]bool
	openRoute, availableTarget := false, false
	explainMaintenance := !specificWaitKind(wait.Kind) || wait.Kind == "no_matching_device" ||
		wait.Kind == "unprepared" || wait.Kind == "waiting_for_builder"
	q.evaluateTargets(j, func(f targetFit, candidate *Job, m *Machine) bool {
		if j.Spec.Needs.cpuOnly() && m.Device != "" {
			return true
		}
		targets = append(targets, observation{f, candidate, m})
		sharedRefusal := ""
		if !f.excluded && m.SharedHost != nil && memorySizingTargetFits(candidate, m) {
			sharedRefusal = q.sharedHostWaitReason(candidate, m)
			if sharedRefusal != "" {
				sharedRefusals = append(sharedRefusals, m.ID+": "+sharedRefusal)
			}
		}
		fresh := !f.excluded && q.inventoryFresh(q.s.Machines[m.ID]) && m.Replacement == nil
		freshTargets = freshTargets || fresh
		if fresh && f.failures == 0 {
			host := hostID(m)
			compatibleHosts[host] = true
			live := q.s.Machines[m.ID]
			availableTarget = availableTarget || !q.maintenanceBlocked(host) && !availabilityBlocked(live) &&
				live.Disabled == "" && !live.Recovering && q.sharedHostAdmissionRefusal(candidate, live) == ""
		}
		if explainMaintenance && !f.excluded && f.failures == 0 && m.Replacement == nil {
			host := hostID(m)
			live := q.s.Machines[m.ID]
			// A drained worker can leave or restart during maintenance. Keep its
			// last known fit. An otherwise eligible undrained route, even a stale
			// one, has its own diagnosis and prevents maintenance attribution.
			if !q.maintenanceBlocked(host) {
				openRoute = openRoute || sharedRefusal == ""
			} else if live.Disabled != "" || live.LastSeen.IsZero() || live.HostMemoryError != "" ||
				!candidate.Spec.Needs.cpuOnly() && (q.deviceAdmissionBlocked(m) || inventoryWaitingReason(live) != "" || live.MemoryError != "") {
				openRoute = true
			} else {
				if maintainedHosts == nil {
					maintainedHosts = map[string]bool{}
				}
				maintainedHosts[host] = true
			}
		}
		return true
	})
	defer func() {
		if blocker == nil {
			return
		}
		if len(sharedRefusals) > 0 {
			slices.Sort(sharedRefusals)
			copy := *blocker
			for _, reason := range slices.Compact(sharedRefusals) {
				if !strings.Contains(copy.Reason, reason) {
					copy.Reason += "; " + reason
				}
				// If targetWait supplied just this reason, the main line now
				// carries all of that detail.
				if copy.Detail == reason {
					copy.Detail = ""
				}
			}
			blocker = &copy
		}
		production := j.Spec.Priority == "production" || jobClass(j.Spec) == "production"
		if !resolving && portabilityWait(blocker.Kind) {
			hint := q.holdPortability(j, q.placementScan(scans...))
			limited := len(j.Spec.Targets) != 0 &&
				(!availableTarget || hint != nil && hint.Change == "target")
			if hint != nil || limited {
				copy := *blocker
				copy.Portability = hint
				blocker = &copy
			}
			if limited {
				labels := make([]string, 0, len(j.Spec.Targets))
				for _, target := range j.Spec.Targets {
					labels = append(labels, targetLabel(target))
				}
				reason := "declared targets admit only " + strings.Join(labels, ", ")
				if hint != nil && hint.Change == "target" {
					reason += " and exclude idle " + hint.idlePlatform() + " with " + hint.room()
				}
				next := "widen targets where the software works, or split platform-specific steps from portable work"
				switch {
				case production:
					next = "use an approved machine kind; any new kind needs a passing output comparison and project approval"
				case !q.portabilityGapAllowed(j) || darwinDeveloperToolsRequired(j):
					next = "keep declared requirements and split portable steps into a separate job where possible"
				}
				blocker.TargetLimit = &HoldTargetLimit{Reason: reason, Owner: ownerConsumer, Next: next}
			}
		}
		if production && j.Spec.ExtensionCheck == nil {
			if approvals, configured := q.parityApprovals(j.Spec.Project, j.Spec.workType()); configured {
				labels := []string{}
				for _, a := range approvals {
					labels = append(labels, a.label())
				}
				blocker.Detail += fmt.Sprintf("; the project approves these machine kinds for this work's production: %s; Mycelium places it on any host of those kinds without a job host pin; the project approves another kind with myce parity add after a passing output comparison", cmp.Or(strings.Join(labels, ", "), "none"))
			}
		}
		if blocker.TargetLimit == nil && len(compatibleHosts) == 1 && len(j.Spec.AllowedMachines) == 0 && len(j.Spec.ExcludedMachines) == 0 && len(q.s.Policies[j.Spec.Project].AllowedMachines) == 0 {
			blocker.Detail += "; only one freshly observed physical host meets the declared software, resource, qualification and parity requirements; this is observed coverage, not a required host pin; keep the job unpinned unless an explicit restriction is intended"
		}
	}()
	if !openRoute && len(maintainedHosts) != 0 {
		return q.maintenanceJobHold(maintainedHosts)
	}
	slices.SortFunc(targets, func(a, b observation) int {
		if a.fit.better(b.fit) {
			return -1
		}
		if b.fit.better(a.fit) {
			return 1
		}
		return 0
	})
	if wait.Kind == "no_buildable_worker" {
		hold := *wait
		return holdSource(&hold, "matching environment preparation reports")
	}
	var environment *Hold
	for _, t := range targets {
		if t.fit.excluded || t.fit.ineligible > 0 && t.fit.first != "environment" {
			continue
		}
		live := q.s.Machines[t.m.ID]
		if !q.inventoryFresh(live) {
			if environment == nil {
				environment = withAction(newHold("unknown_observation", "inventory is missing or stale"), "queue owner", "restore fresh worker observations")
			}
			continue
		}
		if t.fit.failures != 0 && t.fit.first != "environment" {
			continue
		}
		if environmentReady(t.job, t.m) {
			// A ready alternative means environment preparation is not the
			// blocking dependency. The ordinary reason owns resource/queue holds.
			environment = nil
			break
		}
		b := q.environmentHold(t.job, t.m)
		if b == nil {
			continue
		}
		if environment == nil || blockerRank(b.Kind) < blockerRank(environment.Kind) {
			environment = b
		}
	}
	if environment != nil {
		return environment
	}
	// The scheduler's reason names its mechanism; target coverage below refines
	// only the generic capacity kinds, never a specific hold.
	copy := *j
	copy.Reason = wait.Detail
	reason := q.statusWaitingReasonDetail(&copy)
	if key := j.Spec.Environment.Key(); key != "" {
		reason = strings.ReplaceAll(reason, key, "required software")
	}
	b := newHold(wait.Kind, reason)
	b.Expires = wait.Expires
	if wait.Kind == "waiting_for_builder" {
		b.Clears = wait.Clears
		if wait.Reason == wait.Detail {
			b.Reason = reason
		}
	}
	if wait.Kind == "no_eligible_host" {
		b.Reason = reason
	}
	if wait.Kind == ephemeralIsolationHold {
		b.Reason = wait.Reason
	}
	if wait.Kind == "memory_capacity" && j.Attempt == 0 && len(compatibleHosts) != 0 {
		// A first attempt with an eligible pool is waiting on live room.
		// Retries still report the reach needed to improve on a measured stop.
		return newHold(memoryWaitReason, reason)
	}
	if specificWaitKind(wait.Kind) {
		return b
	}
	if wait.Kind == "no_eligible_host" && q.calls[j.ID] == nil && j.Spec.Needs.Model == "" {
		scan := q.placementScan(scans...)
		for _, t := range targets {
			if t.fit.failures != 0 || t.m.GPU == "cpu" || t.job.Spec.Needs.cpuOnly() || !q.inventoryFresh(q.s.Machines[t.m.ID]) {
				continue
			}
			i, found := slices.BinarySearchFunc(scan.machines, t.fit.key, func(m *Machine, key string) int {
				return strings.Compare(targetKey(m), key)
			})
			if !found {
				continue
			}
			if hold := q.deviceCapacityHold(t.job, scan.machines[i]); hold != nil {
				return hold
			}
		}
	}
	if wait.Kind == "waiting_for_worker" && len(compatibleHosts) != 0 {
		return b
	}
	if j.Spec.extensionJob() && len(j.Extensions) == 0 {
		b.retag("missing_extension", ownerConsumer, "register an implementation for this work with its targets, environment and native check")
		holdSource(b, "extension registry")
	} else if len(targets) > 0 && !targets[0].fit.excluded && targets[0].fit.first == "extension" {
		if !freshTargets {
			b.retag("unknown_observation", "queue owner", "restore fresh worker observations before deciding implementation coverage or qualification")
			return holdSource(b, "worker inventory")
		}
		b.retag("execution_coverage", ownerConsumer, "specify a candidate variant for an observed target in the adapter")
		holdSource(b, "registered variant targets and fresh worker inventory")
		var declared []string
		for _, e := range j.Extensions {
			for _, v := range e.Variants {
				declared = append(declared, targetLabel(portabilityTarget(v.Target)))
			}
		}
		if len(declared) > 0 {
			defer func() {
				if blocker != nil {
					blocker.Detail = strings.TrimPrefix(blocker.Detail+"; declared implementation targets: "+strings.Join(placementStrings(declared), ", "), "; ")
				}
			}()
		}
		staleCompatible := false
		compatible := false
		var nativeMaintenance map[string]bool
		var pending, verdict *Hold
		for _, t := range targets {
			if t.fit.excluded || t.m.Replacement != nil || len(t.m.groupMembers) != 0 {
				continue
			}
			for _, candidate := range extensionJobs(j, t.m, false) {
				compatible = true
				if !memorySizingTargetFits(candidate, t.m) || !q.structuralDemandPolicyIgnoringMaintenance(candidate, t.m) || q.diskHeadroomReason(candidate, t.m) != "" {
					continue
				}
				if j.Spec.Resumable && !candidate.Extensions[0].Resumable {
					continue
				}
				if host := hostID(t.m); q.maintenanceBlocked(host) {
					view, _ := candidate.Extensions[0].forMachine(t.m)
					_, baseline := view.baseline(candidate.Spec.workType(), t.m.GPU)
					if len(view.Check) == 0 || !baseline || q.deviceAdmissionBlocked(t.m) {
						continue
					}
					if nativeMaintenance == nil {
						nativeMaintenance = map[string]bool{}
					}
					nativeMaintenance[host] = true
					continue
				}
				if !q.inventoryFresh(q.s.Machines[t.m.ID]) {
					staleCompatible = true
					continue
				}
				progress, terminal, active := q.nativeCheckProgress(candidate, t.m, resolving)
				switch {
				case active:
					return progress
				case terminal && (verdict == nil || verdict.Owner != darwinToolInstallationOwner && progress.Owner == darwinToolInstallationOwner):
					verdict = progress
				case !terminal && pending == nil:
					pending = progress
				}
			}
		}
		switch {
		case pending != nil:
			return pending
		case staleCompatible:
			b.retag("unknown_observation", ownerPolicy, "restore fresh observations from compatible hardware before deciding native qualification")
			holdSource(b, "worker inventory")
		case len(nativeMaintenance) != 0:
			return q.maintenanceJobHold(nativeMaintenance)
		case verdict != nil:
			return verdict
		case compatible:
			b.retag("no_eligible_host", ownerPolicy, "restore eligible native check admission")
			b.Reason = "no eligible host can currently receive a native check for this work"
			holdSource(b, "native check admission policy and worker inventory")
		case darwinDeveloperToolsRequired(j):
			return darwinDeveloperToolsHold()
		}
	} else if len(targets) > 0 && !targets[0].fit.excluded && targets[0].fit.first == "production parity" {
		b.retag("production_parity", "consumer and queue owner", variantParityAction)
	} else if len(targets) == 0 {
		b.retag("unknown_observation", ownerPolicy, "restore the missing observation named in the detail")
		holdSource(b, "worker inventory")
	} else if !j.Spec.extensionJob() && len(j.Spec.Targets) != 0 {
		var alternatives []ExecutionTarget
		for _, t := range targets {
			if t.fit.excluded || !q.inventoryFresh(q.s.Machines[t.m.ID]) || t.m.Replacement != nil {
				continue
			}
			target := portabilityTarget(machineTarget(t.m))
			if target.OS == "" || target.Arch == "" || portabilityRuntime(target) != "supported" {
				continue
			}
			if slices.Contains(t.fit.failed, "target") {
				if darwinDeveloperToolsRequired(j) && len(compatibleHosts) == 0 {
					return darwinDeveloperToolsHold()
				}
				if target.Platform == "cpu" && j.Spec.Needs.cpuOnly() &&
					(len(t.fit.failed) == 1 || len(t.fit.failed) == 2 && slices.Contains(t.fit.failed, "environment")) {
					alternatives = append(alternatives, target)
				}
			}
		}
		if len(alternatives) > 0 {
			return commandCompatibilityHold(j, b, alternatives, len(compatibleHosts) != 0)
		}
		if !targets[0].fit.excluded && (targets[0].fit.first == "target" || targets[0].fit.first == "platform") {
			if !freshTargets {
				b.retag("unknown_observation", ownerPolicy, "restore fresh worker observations before deciding target coverage")
				holdSource(b, "worker inventory")
			} else {
				b.retag("execution_coverage", ownerConsumer, "verify a target-native implementation for the workload")
				holdSource(b, "authored targets and fresh worker inventory")
			}
		}
	}
	return b
}

// The candidate fits the target at advertised capacity. Compare it with the
// live card or group without changing its sizing or the dispatch decision.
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
