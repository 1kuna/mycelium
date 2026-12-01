package myce

import (
	"slices"
	"strings"
	"time"

	"mycelium/internal/planner"
)

type placementReceipt struct {
	notice    *PlacementNotice
	recipes   []recipeAlert
	queued    time.Time
	session   string
	attempt   int
	cannotRun bool
}

type recipeAlert struct {
	machine, key string
}

func (q *Queue) placementDiagnostics(snapshot planner.Snapshot, plan planner.Plan, scan *placementScan) map[string]placementReceipt {
	defer q.memoizeExtensionQualifications(nil)()
	readable := false
	for _, m := range scan.machines {
		if m.Replacement != nil || q.maintenanceBlocked(hostID(m)) {
			continue
		}
		if m.CapabilityProfile == nil || !m.HostMemoryMeasured {
			readable = false
			break
		}
		readable = true
	}
	var receipts map[string]placementReceipt
	for _, projected := range snapshot.Jobs {
		id := projected.ID
		j := q.s.Jobs[id]
		if j == nil || j.State != "queued" || cancelled(j) {
			continue
		}
		r, waiting := plan.Waiting[id]
		var recipes []recipeAlert
		for _, variant := range projected.Variants {
			if v := variant.Wait; v.Code == "deterministically_failed" && v.Recipe != "" {
				recipes = append(recipes, recipeAlert{variant.Machine, v.Recipe})
			}
		}
		cannotRun := readable && r.Kind == planner.CannotRun &&
			(len(j.Spec.Needs.Tools) == 0 ||
				!slices.ContainsFunc(scan.machines, func(m *Machine) bool { return toolInventoryUnknown(j, m) }))
		var notice *PlacementNotice
		if waiting && !(r.Kind == planner.StartingSoon && r.Code == "") && canHavePlacementNotice(j) {
			notice = q.placementNotice(j, scan)
		}
		if notice == nil && !cannotRun && len(recipes) == 0 {
			continue
		}
		if receipts == nil {
			receipts = make(map[string]placementReceipt)
		}
		receipts[id] = placementReceipt{notice: notice, recipes: recipes, queued: j.Queued, session: j.Session, attempt: j.Attempt, cannotRun: cannotRun}
	}
	return receipts
}

func (q *Queue) applyPlacementDiagnostics(d *efficiencyDiagnostics) {
	if d == nil || q.efficiencyView != nil && d.report.At.Before(q.efficiencyView.At) {
		return
	}
	active := map[string]bool{}
	for id, receipt := range d.placement {
		j := q.s.Jobs[id]
		if j == nil || j.State != "queued" || cancelled(j) || j.Attempt != receipt.attempt ||
			j.Session != receipt.session || !j.Queued.Equal(receipt.queued) {
			continue
		}
		if receipt.notice != nil && j.PlacementNotice == nil {
			q.touchJob(id).PlacementNotice = receipt.notice
		}
		for _, r := range receipt.recipes {
			m := q.s.Machines[r.machine]
			if m == nil || m.Leaving || q.maintenanceBlocked(hostID(m)) {
				continue
			}
			if !slices.ContainsFunc(m.EnvironmentReports, func(report EnvironmentReport) bool {
				return report.Key == r.key && environmentReportMatches(report, m) &&
					q.environmentReportBlocked(report) && environmentFailureKind(report) == "deterministic"
			}) {
				continue
			}
			key := "recipe/" + r.machine + "/" + r.key
			active[key] = true
			q.observeCurrentHealth(key, true, HealthAlert{Kind: "environment_recipe_failed", Host: hostID(m), Reason: "deterministic_recipe_failure"})
		}
		if receipt.cannotRun {
			key := "target/" + id
			active[key] = true
			q.observeCurrentHealth(key, true, HealthAlert{Kind: "job_target_unsatisfied", Project: j.Spec.Project, JobID: id, Reason: "no_enabled_target"})
		}
	}
	for key := range q.s.Health.Conditions {
		if (strings.HasPrefix(key, "target/") || strings.HasPrefix(key, "recipe/")) && !active[key] {
			q.observeCurrentHealth(key, false, HealthAlert{})
		}
	}
}

// PlacementNotice is frozen on the first actionable wait. It contains
// inventory and code-owned guidance, never commands, paths or reason prose
// from the submitted job.
type PlacementNotice struct {
	Settings  []string `json:"settings"`
	IdleHosts []string `json:"idle_hosts"`
	Fix       string   `json:"fix"`
	Requeue   string   `json:"requeue"`
}

func (n *PlacementNotice) String() string {
	return strings.Join(n.Settings, ", ") + " block placement on " + strings.Join(n.IdleHosts, ", ") + ". " + n.Fix + " Requeue with " + n.Requeue
}

func placementRequeue(j *Job) string {
	id := "'" + strings.ReplaceAll(j.ID, "'", "'\"'\"'") + "'"
	command := `myce submit "$MYCE_JOB_FILE"`
	switch j.Spec.Origin() {
	case OriginProfile:
		command = `myce run --profile "$MYCE_PROFILE" --key ` + id + "-placement"
	case OriginAdapter:
		command = `myce run --adapter "$MYCE_ADAPTER" --entry "$MYCE_ENTRY" --key ` + id + "-placement"
	}
	return "myce cancel --wait " + id + " && " + command
}

func canHavePlacementNotice(j *Job) bool {
	if j.PlacementNotice != nil || j.Spec.ExtensionCheck != nil || j.Spec.Origin() == OriginFanOutChild ||
		!dependencyReady(j) || j.Attempt > 0 && !j.ReleaseConfirmed || fanOutDispatchedHold(j) != nil {
		return false
	}
	n := j.Spec.Needs
	return j.Spec.hardHostPin() && len(j.Spec.AllowedMachines)+len(j.Spec.ExcludedMachines) > 0 ||
		len(j.Spec.Targets)+len(n.Tools) > 0 || !n.cpuOnly() && len(authoredBackends(j)) > 0 ||
		n.GPU != nil && hardDevicePin(j.Spec) && len(n.GPU.Devices) > 0 ||
		n.Network || n.MinCPUCores > 0 || n.MinHostMemoryGB > 0 || n.MinDeviceMemoryGB > 0 ||
		j.Spec.Disk != nil && j.Spec.Disk.MinScratchBytes > 0
}

func (q *Queue) placementNotice(j *Job, scan *placementScan) *PlacementNotice {
	q.placementLiveness(scan)
	var notice *PlacementNotice
	for _, m := range scan.machines {
		if !scan.live[m.ID] || m.Gone || m.Leaving || m.Disabled != "" ||
			q.maintenanceBlocked(hostID(m)) || j.Spec.Needs.cpuOnly() && m.GPU != "cpu" ||
			!j.Spec.Needs.cpuOnly() && !j.Spec.extensionJob() && m.GPU == "cpu" && !j.Spec.cpuFallback() {
			continue
		}
		probe, settings, fixes := q.placementNoticeProbe(j, m)
		if q.plannerTargetWait(j, m, scan).Kind == "" {
			return nil // A current route can take this job without an edit.
		}
		if len(settings) == 0 || q.plannerTargetWait(&probe, m, scan).Kind != "" {
			continue
		}
		if notice == nil || len(settings) < len(notice.Settings) {
			notice = &PlacementNotice{Settings: settings, Fix: strings.Join(fixes, " "), Requeue: placementRequeue(j)}
		}
		if slices.Equal(notice.Settings, settings) && notice.Fix == strings.Join(fixes, " ") {
			notice.IdleHosts = append(notice.IdleHosts, hostID(m))
		}
	}
	if notice != nil {
		notice.IdleHosts = placementStrings(notice.IdleHosts)
		if j.Spec.Origin() == OriginProfile || j.Spec.Origin() == OriginAdapter {
			notice.Fix += " Use the original entry, input flags and payload arguments with the new key."
		} else if j.Spec.SubmissionKey != "" {
			notice.Fix += " Give the corrected job file a new submission_key, or omit it."
		}
	}
	return notice
}

// Test a counterfactual only for diagnosis. In particular a prerequisite may
// be real: removing it here does not authorize starting the workload.
func (q *Queue) placementNoticeProbe(j *Job, m *Machine) (Job, []string, []string) {
	probe := *j
	s := &probe.Spec
	var settings, fixes []string
	add := func(setting, fix string) {
		settings = append(settings, setting)
		fixes = append(fixes, fix)
	}
	if !s.allowsMachine(m.ID) && s.ExtensionCheck == nil {
		if !machineAllowed(s.AllowedMachines, m.ID) {
			fix := "Add a qualified allowed worker if architecture or residency still requires this pin. Otherwise remove allowed_machines and requirement_reasons.host."
			if field := workerLocalPlacementPath(*s); field != "" {
				fix = field + " uses a worker-local absolute path. " + StagingFix + " Write outputs relative to the job's working directory. Remove allowed_machines after staging, or record the data residency reason if the files must stay there."
			}
			add("allowed_machines", fix)
		}
		if contains(s.ExcludedMachines, m.ID) {
			add("excluded_machines", "Remove the exclusion only if architecture and residency allow this worker.")
		}
		s.AllowedMachines, s.ExcludedMachines = nil, nil
	}
	if len(s.Targets) > 0 && !jobTargetMatches(j, m) && sharedInputsFit(*s, m) {
		label := targetLabel(machineTarget(m))
		add("targets", "Verify the full workload on "+label+" before adding that target. For a real restriction, provide an idle worker on a permitted target.")
		s.Targets = nil
	}
	if !extensionBackendAllowed(j, m.GPU) || !s.extensionJob() && !s.platformFits(m.GPU) {
		add("needs.platform", "Qualify a "+m.GPU+" implementation and add that backend, or provide an idle worker with the required backend.")
		s.Needs.Platform = Platform{Required: []string{m.GPU}}
		// Only this diagnostic probe may set aside the backend reason.
		s.RequirementReasons = nil
	}
	if g := s.Needs.GPU; g != nil && hardDevicePin(j.Spec) && !matchesDevices(g.Devices, m) {
		add("needs.gpu.devices", "Include a compatible available device if the workload can use it, or provide an idle worker with the required device.")
		selection := *g
		selection.Devices = nil
		s.Needs.GPU = &selection
	}
	if len(s.Needs.Tools) > 0 && !toolsFit(j, m) {
		add("needs.tools", "Provide "+strings.Join(missingTools(j, m), ", ")+" in the locked environment, or remove those entries if the command does not use them.")
		s.Needs.Tools = nil
	}
	if s.Needs.Network && !nativeNetworkFits(j, m) {
		add("needs.network", "Use a worker with qualified native networking, or stage the inputs and remove needs.network if the command can run offline.")
		s.Needs.Network = false
	}
	if s.Needs.MinCPUCores > m.FreeCPUCores {
		add("needs.min_cpu_cores", "Lower the explicit minimum to fit the worker's available cores if the workload permits it, or provide a larger worker.")
		s.Needs.MinCPUCores = 0
	}
	if s.Needs.MinHostMemoryGB > 0 && !hostFits(m, 0, s.Needs.MinHostMemoryGB) {
		add("needs.min_host_memory_gb", "Replace an estimate with a host_memory_gb hint, or provide enough RAM for the explicit minimum.")
		s.Needs.MinHostMemoryGB = 0
	}
	if s.Needs.MinDeviceMemoryGB > m.FreeMemoryGB {
		add("needs.min_device_memory_gb", "Replace an estimate with a memory_gb hint, or provide enough device memory for the explicit minimum.")
		s.Needs.MinDeviceMemoryGB = 0
	}
	if s.Disk != nil && s.Disk.MinScratchBytes > 0 && q.diskHeadroomReason(j, m) != "" {
		// Preserve output estimates and all other storage reservations.
		disk := *s.Disk
		disk.MinScratchBytes = 0
		s.Disk = &disk
		if q.diskHeadroomReason(&probe, m) == "" {
			add("disk.min_scratch_bytes", "Replace an estimate with a scratch_bytes hint, or provide a worker with enough scratch space.")
		}
	}
	return probe, settings, fixes
}
