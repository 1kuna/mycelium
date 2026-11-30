package myce

import (
	"fmt"
	"slices"
	"strings"
)

// Prefer eligible targets, then the fewest failed checks, then the smallest
// proportional resource shortfall. Machine/device names break equal-fit ties.
type targetFit struct {
	excluded   bool
	first      string
	failures   int
	ineligible int
	shortfall  float64
	key        string
	failed     []string
}

func (f *targetFit) check(ok bool, dimension string) bool {
	if f == nil {
		return ok
	}
	if !ok {
		f.failed = append(f.failed, dimension)
		if f.first == "" {
			f.first = dimension
		}
		f.failures++
		switch dimension {
		case "tools", "target", "platform", "device", "environment", "extension", "allow-list", "native network isolation":
			f.ineligible++
		}
	}
	return true // Collect all failures in this evaluation.
}

func (f targetFit) better(other targetFit) bool {
	if f.excluded != other.excluded {
		return !f.excluded
	}
	if f.ineligible != other.ineligible {
		return f.ineligible < other.ineligible
	}
	if f.failures != other.failures {
		return f.failures < other.failures
	}
	if f.shortfall != other.shortfall {
		return f.shortfall < other.shortfall
	}
	return f.key < other.key
}

func resourceShortfall(need, capacity float64) float64 {
	if need <= 0 {
		return 0
	}
	return max(0, need-capacity) / need
}

func (q *Queue) targetFitReason(dimension string, j *Job, m *Machine) string {
	n := j.Spec.Needs
	target := machineTarget(m)
	if n.cpuOnly() {
		target.Platform = "cpu"
	}
	formatTarget := func(t ExecutionTarget) string {
		// Only identifier fields are published; never arbitrary worker errors,
		// environment lock paths, command arguments or recipe contents.
		parts := []string{t.OS, t.Arch, t.Platform}
		for i, p := range parts {
			if !extensionName.MatchString(p) {
				parts[i] = "unknown"
			}
		}
		return strings.Join(parts, "/")
	}
	switch dimension {
	case "device inventory":
		return inventoryWaitingReason(m)
	case "tools":
		return missingToolsReason(m.ID, missingTools(j, m))
	case "production parity":
		if j.CommandDiscovery != nil {
			return commandDiscoveryParityAction
		}
		return variantParityAction
	case "native network isolation":
		if j.Spec.ephemeral() && !contains(m.Capabilities, ephemeralCapability) {
			return ephemeralCapability + " worker capability required: " + ephemeralHostReason(m)
		}
		if nativeCIRequired(j) && nativeBoundaryReported(m) && !contains(m.Capabilities, nativeCICapability) {
			return "isolation: ci requires native_isolation_ci; upgrade this worker to a release supporting the ci mode"
		}
		if !j.Spec.Needs.Network {
			return "native_isolation_unavailable: this host has not reported a supported native kernel boundary; upgrade or repair the worker"
		}
		return "needs.network: true requires native_network for protected native outbound execution; this host only supports offline native jobs or has not reported isolation capability"
	case "entry coverage":
		if c := j.EntryCoverage; c != nil && len(c.LockTargets) > 0 && !slices.Contains(c.LockTargets, ExecutionTarget{OS: target.OS, Arch: target.Arch}) {
			return fmt.Sprintf("entry lock file does not cover %s", formatTarget(target))
		}
		return fmt.Sprintf("entry coverage: %s is skipped for this entry after it failed there and never succeeded; change the entry to retry it", formatTarget(target))
	case "shared input cache":
		return sharedInputCacheReason(j.Spec, m, false)
	case "disk headroom":
		return q.diskHeadroomReason(j, m)
	case "shared host profile":
		return sharedHostRefusal(j, m)
	case "target":
		if !sharedInputsFit(j.Spec, m) {
			if len(j.Spec.ModelSnapshots) > 0 {
				if j.Spec.ephemeral() {
					if refusal := ephemeralWorkerRefusal(j.Spec, m); refusal != "" {
						return j.Spec.ephemeralRequiredCapability() + " worker capability required: " + refusal
					}
				}
				if j.Spec.Resumable && !contains(m.Capabilities, modelSnapshotResumeCapability) {
					return modelSnapshotResumeCapability + " worker capability required for checkpoint model continuity"
				}
				return modelSnapshotsCapability + " worker capability required"
			}
			return "shared_inputs_v1 worker capability required"
		}
		required := make([]string, 0, len(j.Spec.Targets))
		for _, t := range j.Spec.Targets {
			if t.Arch == "" {
				t.Arch = "any"
			}
			if t.Platform == "" {
				t.Platform = "any"
			}
			required = append(required, formatTarget(t))
		}
		slices.Sort(required)
		return fmt.Sprintf("target %s does not match required %s", formatTarget(target), strings.Join(required, " or "))
	case "platform":
		required := slices.Clone(n.Platform.Required)
		slices.Sort(required)
		if len(required) == 0 {
			required = []string{"a GPU platform"}
		}
		return fmt.Sprintf("platform %s does not match required %s", formatTarget(target), strings.Join(required, " or "))
	case "host memory":
		return fmt.Sprintf("host memory need %g GiB exceeds allowance %g GiB", hostNeed(m, n.MemoryGB, n.HostMemoryGB), m.FreeHostMemoryGB)
	case "GPU memory":
		if len(m.groupMembers) > 0 {
			return fmt.Sprintf("GPU memory need %g GiB exceeds %g GiB across all %d cards of this host; one job runs on one host", n.MemoryGB, m.TotalMemoryGB, len(m.groupMembers))
		}
		return fmt.Sprintf("GPU memory need %g GiB exceeds allowance %g GiB", n.MemoryGB, m.TotalMemoryGB)
	case "card group":
		if n.MemoryGB <= m.groupFloorGB {
			return fmt.Sprintf("one card holds %g GiB; work spreads across cards only when no single card can hold it", n.MemoryGB)
		}
		return fmt.Sprintf("this host holds %g GiB only across %d cards; model-server and extension-check jobs run on one card", n.MemoryGB, len(m.groupMembers))
	case "cores":
		reason := ""
		if n.cpuOnly() {
			reason = cpuTargetReason(m)
		}
		if reason != "" {
			return "CPU target unqualified: " + reason
		}
		return fmt.Sprintf("CPU need %d cores exceeds allowance %d cores (logical %d, reserve %d, configured budget %d)", n.cores(), m.EffectiveCPUCores, logicalCPUs(m), m.CPUReserveCores, m.CPUBudgetCores)
	case "device":
		devices := []string{}
		if n.GPU != nil {
			devices = slices.Clone(n.GPU.Devices)
		}
		slices.Sort(devices)
		device := m.Device
		if device != "" && !canonicalDeviceID(device) {
			device = "unknown"
		}
		return fmt.Sprintf("device %q does not match required devices %v or CPU select-none target", device, devices)
	case "excluded_machines":
		return "excluded by job excluded_machines"
	case "allow-list":
		return "machine excluded by job or project allow-list"
	case "environment":
		if !npmNodeLayersAllow(j, m) {
			return "npm Node layer: the default Pixi lock excludes " + targetLabel(machineTarget(m))
		}
		if !commandDiscoveryAllows(j, m) {
			return fmt.Sprintf("target %s is outside the supported targets covered by every member's selected immutable lock", formatTarget(target))
		}
		key := environmentKey(j, m)
		if key == "" {
			platform := m.GPU
			if !validGPU(platform) {
				platform = "unknown"
			}
			return "environment has no recipe for platform " + platform
		} else if !extensionName.MatchString(key) {
			key = "private recipe"
		}
		return fmt.Sprintf("environment recipe %q unavailable for %s (installed=false, builder=%t)", key, formatTarget(target), m.EnvironmentBuilder)
	case "hardware capacity":
		accelerator, system, _ := jobCapabilityCapacity(j, m)
		systemNeed := n.HostMemoryGB
		if m.CapabilityProfile != nil && m.CapabilityProfile.MemoryLayout == "unified" {
			systemNeed += n.MemoryGB
		}
		return fmt.Sprintf("hardware capacity insufficient or unqualified: need %g GiB GPU and %g GiB host, capacity %g GiB GPU and %g GiB host", n.MemoryGB, systemNeed, accelerator, system)
	case "memory envelope":
		return "memory envelope unavailable within target allowance: " + j.MemoryEnvelope.Refusal
	case "memory_capacity":
		return "memory_capacity: estimated memory exceeds the target's pool capacity"
	case "extension":
		return "no qualified extension variant for " + formatTarget(target)
	default:
		return dimension + " prevents execution"
	}
}

// Use the normal demand policy and the check's resource fit on the detached
// capacity view. Preparation may still be needed before an offer is possible.
func (q *Queue) nativeQualificationRefusal(candidate *Job, m *Machine) string {
	live := q.s.Machines[m.ID]
	if m.Replacement != nil || !q.hostLaunchAllowed(live, m.Session) || q.deviceAdmissionBlocked(m) ||
		!q.reservationAllows(nil, m) {
		return "worker or device admission is closed for native qualification"
	}
	if !memorySizingTargetFits(candidate, m) || !q.structuralDemandPolicy(candidate, m) || q.diskHeadroomReason(candidate, m) != "" {
		return "job requirements or admission policy prevent native qualification on this target"
	}
	if candidate.Spec.Resumable && !candidate.Extensions[0].Resumable {
		return "the variant does not support the job's resumability requirement"
	}
	probe := nativeQualificationProbe(candidate)
	check := q.memoryCandidate(&probe, m)
	var fit targetFit
	q.fitsResourcesChecked(check, m, m.TotalMemoryGB, &fit)
	failure := hostFitFailure(m, check.Spec.Needs.MemoryGB, check.Spec.Needs.HostMemoryGB)
	fit.check(failure == "", failure)
	if fit.first != "" {
		return "native qualification blocked: " + q.targetFitReason(fit.first, check, m)
	}
	if !environmentReady(check, m) && (!m.EnvironmentBuilder || q.environmentFailureBlocked(check, m)) {
		return "extension preparation is unavailable on this target"
	}
	return ""
}

const submitToQualify = "submit the job without require_target to request native qualification"

func (q *Queue) resolveQualification(j *Job, m *Machine) (state, reason string) {
	state, reason = "unavailable", "no compatible variant for "+targetLabel(portabilityTarget(jobTargetOn(j, m)))
	if len(m.groupMembers) != 0 {
		return "unavailable", "card groups require a qualified variant on every card; see the individual device targets"
	}
	for _, candidate := range extensionJobs(j, m, false) {
		if len(candidate.Extensions) != 1 {
			continue
		}
		if !memorySizingTargetFits(candidate, m) || !q.structuralDemandPolicyIgnoringMaintenance(candidate, m) {
			if state == "unavailable" {
				reason = "job requirements or admission policy prevent native qualification on this target"
			}
			continue
		}
		h, blocked, active := q.nativeCheckProgress(candidate, m, true)
		switch {
		case active:
			return "qualifying", h.Reason
		case !blocked && h.Next == submitToQualify:
			state, reason = "submit_to_qualify", h.Reason+"; "+h.Next
		case !blocked:
			return "qualifying", h.Reason
		case state == "unavailable":
			reason = h.Reason
		}
	}
	return state, reason
}

func logicalCPUs(m *Machine) int {
	if m.CapabilityProfile != nil {
		return m.CapabilityProfile.LogicalCPUs
	}
	return 0
}

func executionTargetMatches(s Spec, m *Machine) bool {
	return sharedInputsFit(s, m) && executionTargetShapeMatches(s, m)
}

func executionTargetShapeMatches(s Spec, m *Machine) bool {
	if len(s.Targets) == 0 {
		return true
	}
	target := machineTarget(m)
	if s.Needs.cpuOnly() {
		target.Platform = "cpu"
	}
	return slices.ContainsFunc(s.Targets, func(requirement ExecutionTarget) bool {
		return requirement.matches(target)
	})
}

func (q *Queue) qualifiedTarget(j *Job) (bool, string) {
	return q.qualifiedTargetSized(j)
}

func (q *Queue) qualifiedTargetSized(j *Job) (bool, string) {
	return q.qualifiedTargetMemory(j, true)
}

func (q *Queue) qualifiedTargetMemory(j *Job, sizeMemory bool) (bool, string) {
	var best *targetFit
	reason := "no known machine targets"
	q.evaluateTargetsMemory(j, sizeMemory, func(fit targetFit, candidate *Job, m *Machine) bool {
		// A missing cache report is a temporary admission hold, not evidence
		// against require_target. Keep every other qualification check intact.
		unknownCacheOnly := m.SharedInputCache == nil && fit.failures == 1 && fit.first == "shared input cache"
		if fit.failures == 0 || unknownCacheOnly {
			best, reason = nil, ""
			return false
		}
		if best == nil || fit.better(*best) {
			best = &fit
			reason = q.targetFitReason(fit.first, candidate, m)
			if fit.first == "allow-list" {
				jobAllowed := slices.Clone(j.Spec.AllowedMachines)
				projectAllowed := slices.Clone(q.s.Policies[j.Spec.Project].AllowedMachines)
				slices.Sort(jobAllowed)
				slices.Sort(projectAllowed)
				reason += fmt.Sprintf(" (job=%v, project=%v; empty means unrestricted)", jobAllowed, projectAllowed)
			}
			reason += " on " + m.ID
		}
		return true
	})
	if reason == "" {
		return true, ""
	}
	if best != nil && (best.first == "host memory" || best.first == "GPU memory" || best.first == "memory envelope" || best.first == "memory_capacity") {
		reason += "; " + "Choose another machine or check the requested memory."
	}
	return false, reason
}

// evaluateTargets runs qualification's permanent-capacity fit on every known
// target, ignoring temporary occupancy and release holds. Submission and
// resolve share it so their explanations cannot drift. visit returns false to stop.
func (q *Queue) evaluateTargets(j *Job, visit func(fit targetFit, candidate *Job, m *Machine) bool) {
	q.evaluateTargetsMemory(j, true, visit)
}

func (q *Queue) evaluateTargetsMemory(j *Job, sizeMemory bool, visit func(fit targetFit, candidate *Job, m *Machine) bool) {
	// Resolve envelopes with the planner's code, but without temporary
	// occupancy or release holds. Retain learned job needs without the
	// outside-owner forecast, which constrains current admission room.
	evidence := *q.currentMemoryEvidence()
	evidence.owners = nil
	capacity := Queue{clock: q.clock, s: q.s, memoryEvidence: &evidence, memoryPlanning: newMemoryPlanningCache()}
	capacity.s.Jobs, capacity.s.ModelSlots, capacity.s.HostReleases = nil, nil, nil
	for _, m := range q.s.Machines {
		if !q.jobAllowsMachine(j, m.ID) {
			fit := targetFit{excluded: true, key: targetKey(m)}
			if contains(j.Spec.ExcludedMachines, m.ID) {
				fit.check(false, "excluded_machines")
			} else if !q.entryCoverageAllows(j, m.ID) {
				fit.check(false, "entry coverage")
			} else {
				fit.check(false, "allow-list")
			}
			if !visit(fit, j, m) {
				return
			}
			continue
		}
		for _, target := range q.placementTargets(m) {
			copy := q.qualificationCapacity(target)
			if copy.MemoryShadow != nil {
				// Keep the sizing protocol, without today's sampled pool reach.
				copy.MemoryShadow = &MemoryShadowReport{stopForecast: copy.MemoryShadow.stopForecast}
				// Group reach reads each member's pool report independently.
				copy.groupMembers = slices.Clone(copy.groupMembers)
				for i, member := range copy.groupMembers {
					card := *member
					card.MemoryShadow = copy.MemoryShadow
					copy.groupMembers[i] = &card
				}
			}
			// Observation identity must see the same available target copy,
			// including when the live owner is temporarily unavailable.
			capacity.s.Machines = map[string]*Machine{copy.ID: &copy}
			candidates, refusal := extensionJobsWithRefusal(j, &copy, true)
			if len(candidates) == 0 {
				fit := targetFit{key: targetKey(&copy)}
				fit.check(false, refusal)
				if !visit(fit, j, &copy) {
					return
				}
			}
			for _, candidate := range candidates {
				if sizeMemory {
					candidate = capacity.memoryCandidate(candidate, &copy)
				} else {
					candidate = memoryIntent(candidate)
					if e := qualifiedExtension(candidate, &copy); e != nil {
						if v := e.variant(machineTarget(&copy)); v != nil {
							candidate.Spec.Needs.HostMemoryGB = max(candidate.Spec.Needs.HostMemoryGB, v.Execution.Main.MemoryGB)
							for _, side := range v.Execution.Sidecars {
								candidate.Spec.Needs.HostMemoryGB = max(candidate.Spec.Needs.HostMemoryGB, side.MemoryGB)
							}
						}
					}
				}
				fit := targetFit{key: targetKey(&copy)}
				fit.check(q.variantParityReason(candidate, &copy) == "", "production parity")
				q.fitsResourcesChecked(candidate, &copy, copy.TotalMemoryGB, &fit)
				hostFailure := hostFitFailure(&copy, candidate.Spec.Needs.MemoryGB, candidate.Spec.Needs.HostMemoryGB)
				fit.check(hostFailure == "", hostFailure)
				fit.shortfall = resourceShortfall(hostNeed(&copy, candidate.Spec.Needs.MemoryGB, candidate.Spec.Needs.HostMemoryGB), copy.FreeHostMemoryGB) + resourceShortfall(candidate.Spec.Needs.MemoryGB, copy.TotalMemoryGB) + resourceShortfall(float64(jobCPUCharge(candidate, &copy)), float64(copy.EffectiveCPUCores))
				if !visit(fit, candidate, &copy) {
					return
				}
			}
		}
	}
}

// Shared permanent-capacity projection for qualification and bounded exploration.
func (q *Queue) qualificationCapacity(target *Machine) Machine {
	// Only scalar capacity fields, disk volumes and availability are changed.
	// All other referenced inventory remains read-only for this planning pass.
	copy := *target
	copy.sharedInputClaims = nil
	copy.modelReservationDebtGB, copy.hostReservationDebtGB = 0, 0
	copy.batchTenants = 0
	if target.CapabilityProfile != nil {
		profile := *target.CapabilityProfile
		copy.CapabilityProfile = &profile
		if profile.Availability != nil {
			availability := *profile.Availability
			profile.Availability = &availability
		}
	}
	copy.group, copy.groupMembers, copy.groupFloorGB = target.group, target.groupMembers, target.groupFloorGB
	copy.DiskVolumes = diskCapacityVolumes(copy.DiskVolumes)
	if copy.SharedInputCache != nil {
		capacity := *copy.SharedInputCache
		capacity.FreeBytes, capacity.EvictableBytes = capacity.CapacityBytes, 0
		capacity.Protected = nil
		copy.SharedInputCache = &capacity
	}
	copy.Gone, copy.Leaving, copy.Recovering, copy.CheckpointUnavailable = false, false, false, false
	copy.MemoryError, copy.HostMemoryError, copy.CPUCapacityReason = "", "", ""
	copy.InventoryProbe = nil // Permanent capacity ignores transient discovery.
	copy.HostMemoryPolicyMismatch = false
	// Owner pressure is temporary; busy qualified targets queue (#605).
	// Structural shared-host reasons are checked first and still refuse.
	if copy.SharedHostReason != "" && copy.SharedHostReason == q.hostPressureReason(target) {
		copy.SharedHostReason = ""
	}
	policy := q.s.HostMaintenance[hostID(target)]
	if policy.CPUBudgetCores != nil {
		copy.CPUBudgetCores = *policy.CPUBudgetCores
	}
	copy.EffectiveCPUCores, _ = cpuCapacity(&copy)
	if availability := machineAvailability(&copy); availability != nil {
		availability.Available = true
	}
	copy.cpuLedger = true
	copy.CPUInUseCores = 0
	copy.FreeCPUCores = copy.EffectiveCPUCores
	if copy.CapabilityProfile != nil {
		copy.FreeHostMemoryGB = float64(copy.CapabilityProfile.SystemMemoryBytes) / (1 << 30)
		allowance := copy.HostMemoryBudgetGB
		if policy.MemoryBudget != nil {
			allowance = policy.MemoryBudget.GiB
			if allowance == 0 && !policy.MemoryBudget.Measured {
				// Admission still honors an old worker ceiling until it
				// acknowledges live RAM mode. Qualification uses the
				// configured policy and the host's physical capacity.
				copy.HostMemoryBudgetGB, copy.HostMemoryBudgetMeasured = 0, false
				copy.hostMemoryAllowanceActive, copy.HostMemoryDerivation = false, nil
			}
		}
		copy.EffectiveHostMemoryBudgetGB = allowance
		if allowance > 0 {
			copy.FreeHostMemoryGB = min(copy.FreeHostMemoryGB, allowance)
		}
		copy.HostMemoryMeasured = true
	}
	copy.FreeMemoryGB = copy.TotalMemoryGB
	return copy
}
