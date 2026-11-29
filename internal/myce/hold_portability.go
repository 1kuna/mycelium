package myce

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

// PortabilityHint is free admission room on one idle host. A port must still
// supply working software and fit that room with its actual resource needs.
type PortabilityHint struct {
	Target       ExecutionTarget `json:"target"`
	Change       string          `json:"change"`
	FreeCores    int             `json:"free_cores"`
	FreeHostGB   float64         `json:"free_host_gb"`
	FreeDeviceGB float64         `json:"free_device_gb,omitempty"`
	Accelerators string          `json:"host_accelerators,omitempty"`
}

func (h PortabilityHint) idlePlatform() string {
	platform := targetLabel(h.Target)
	if h.Target.Platform == "cpu" && h.Accelerators != "" {
		return platform + " (host accelerators: " + h.Accelerators + ")"
	}
	return platform
}

func (h PortabilityHint) room() string {
	room := fmt.Sprintf("%d free cores, %.1f GiB free host RAM", h.FreeCores, h.FreeHostGB)
	if h.Target.Platform != "cpu" {
		room += fmt.Sprintf(", %.1f GiB free accelerator memory", h.FreeDeviceGB)
	}
	return room
}

func (h PortabilityHint) text() string {
	return fmt.Sprintf("portability: idle %s has %s. Add and qualify a %s for %s to use that room", h.idlePlatform(), h.room(), h.Change, targetLabel(h.Target))
}

func portabilityWait(kind string) bool {
	switch kind {
	case "capacity", "memory", memoryWaitReason, "memory_capacity", "host_memory_headroom",
		"host_backfill", "shared_host_backoff", hostMaintenanceJobHold, "disk_headroom",
		"no_eligible_host", "waiting_for_worker", "unprepared", "capability", "execution_coverage", "unknown_observation":
		return true
	default:
		return false
	}
}

func (q *Queue) portabilityProbe(j *Job) (*Job, bool) {
	s := j.Spec
	if !q.portabilityGapAllowed(j) || s.Needs.Model != "" ||
		s.ExtensionCheck != nil || s.childFanOut() || j.PreemptionPlacement != nil ||
		darwinDeveloperToolsRequired(j) {
		return nil, false
	}
	if !s.extensionJob() {
		if len(s.Targets) == 0 && (s.Needs.cpuOnly() || len(s.Needs.Platform.Required) != 1) {
			return nil, false
		}
		return j, false
	}
	// A missing variant has no measured profile of its own. Compare room with
	// the one declared implementation, retaining caller resource floors.
	if len(j.Extensions) != 1 {
		return nil, false
	}
	e := j.Extensions[0]
	if len(e.Variants) > 1 || len(e.RequirementReasons) > 0 || e.ProductionParityRequired {
		return nil, false
	}
	v := ExtensionVariant{Needs: s.Needs}
	if len(e.Variants) == 1 {
		v = e.Variants[0]
	} else if len(s.Needs.Platform.Required) != 1 {
		return nil, false
	}
	if v.Needs.GPU != nil && len(v.Needs.GPU.Devices) > 0 {
		return nil, false
	}
	probe := memoryIntent(j)
	probe.Extensions = nil
	probe.Spec.Extension, probe.Spec.ExtensionDigest, probe.Spec.Kind, probe.Spec.Program = "", "", "", nil
	probe.Spec.Isolation = e.Isolation
	if e.unsandboxedReason() != "" {
		probe.Spec.Isolation = "unsandboxed"
	}
	n := &probe.Spec.Needs
	if v.Target.Platform != "" {
		n.Platform = Platform{Required: []string{v.Target.Platform}}
	}
	n.CPUCores = max(n.CPUCores, v.Needs.CPUCores)
	n.HostMemoryGB = max(n.HostMemoryGB, v.Needs.HostMemoryGB, v.Execution.Main.MemoryGB, s.SizeHint.HostMemoryGB)
	for _, side := range v.Execution.Sidecars {
		n.HostMemoryGB = max(n.HostMemoryGB, side.MemoryGB)
	}
	n.MemoryGB = max(n.MemoryGB, v.Needs.MemoryGB, s.SizeHint.MemoryGB)
	if n.cpuOnly() {
		n.HostMemoryGB, n.MemoryGB = max(n.HostMemoryGB, n.MemoryGB), 0
	}
	n.Tools = append(slices.Clone(n.Tools), v.Needs.Tools...)
	n.Network = n.Network || v.Needs.Network
	return probe, true
}

func (q *Queue) portabilityGapAllowed(j *Job) bool {
	s := j.Spec
	return len(s.RequirementReasons) == 0 && len(s.AllowedMachines) == 0 &&
		len(s.ExcludedMachines) == 0 && len(q.s.Policies[s.Project].AllowedMachines) == 0 &&
		(s.Needs.GPU == nil || len(s.Needs.GPU.Devices) == 0) &&
		jobClass(s) != "production" && s.Priority != "production"
}

type idlePortabilityTarget struct {
	machine *Machine
	fence   *Job
}

// Use the detached placement scan's live room, never qualificationCapacity
// (which clears temporary blockers and charges). Cache idle inventory once per
// observation so a backlog does not repeat the same custody scans for each job.
func (q *Queue) idlePortabilityTargets(scan *placementScan) []idlePortabilityTarget {
	if scan.portabilityTargets == nil {
		scan.portabilityTargets = []idlePortabilityTarget{}
		for _, m := range scan.machines {
			if m.CPUInUseCores == 0 && m.FreeCPUCores > 0 && m.HostMemoryMeasured &&
				m.HostMemoryError == "" && m.FreeHostMemoryGB > 0 &&
				q.inventoryFresh(q.s.Machines[m.ID]) && m.Disabled == "" &&
				!m.Recovering && !availabilityBlocked(m) && !q.maintenanceBlocked(hostID(m)) &&
				q.workerBatchIdle(m) && !q.preparationActive(m) && !q.preparationStopping(m) &&
				q.untrackedPreparations(m) == 0 {
				var fence *Job
				if m.GPU != "cpu" {
					fence = q.groupDemandFence(m)
				}
				scan.portabilityTargets = append(scan.portabilityTargets, idlePortabilityTarget{m, fence})
			}
		}
	}
	return scan.portabilityTargets
}

func (q *Queue) holdPortability(j *Job, scan *placementScan) *PortabilityHint {
	probe, extension := q.portabilityProbe(j)
	if probe == nil {
		return nil
	}
	cpu := probe.Spec.Needs.cpuOnly()
	var best *PortabilityHint
	for _, idle := range q.idlePortabilityTargets(scan) {
		m := idle.machine
		// Plain CPU work can also use a select-none legacy worker whose
		// inventory predates separate CPU and accelerator target views.
		legacyCPU := cpu && !extension && m.Devices == nil && m.Device == ""
		if cpu != (m.GPU == "cpu") && !legacyCPU {
			continue
		}
		if fence := idle.fence; fence != nil && j.ID != fence.ID && q.comparePriority(j.Spec, fence.Spec) >= 0 {
			continue
		}
		target := jobTargetOn(probe, m)
		if portabilityRuntime(target) != "supported" || !validGPU(target.Platform) {
			continue
		}
		change := "target"
		if extension {
			e := j.Extensions[0]
			if e.variant(target) != nil || len(e.Variants) == 0 && j.Spec.platformFits(m.GPU) {
				continue
			}
			change = "variant"
		} else if j.Spec.platformFits(m.GPU) {
			if len(j.Spec.Targets) == 0 || slices.ContainsFunc(j.Spec.Targets, func(t ExecutionTarget) bool { return t.matches(target) }) {
				continue
			}
		} else {
			change = "variant"
		}
		candidate := *probe
		candidate.Spec.Targets = nil
		candidate.Spec.Needs.Platform = Platform{Required: []string{target.Platform}}
		if !q.checkpointReady(j, m) || !q.placementAllowed(&candidate, m) || q.launchCapacityBlocked(j, m) ||
			q.environmentFailureBlocked(&candidate, m) {
			continue
		}
		// Keep sizing for a plain command, including auto memory and retry
		// floors. A hypothetical extension variant only has the source
		// implementation's declared estimate.
		sized := &candidate
		if !extension {
			sized = q.memoryCandidate(sized, m)
		}
		if !q.fits(sized, m, m.FreeMemoryGB) || q.capReasonFor(sized, m) != "" || q.workerRAMGate(sized, m) != nil ||
			!q.poolCustodyAllows(sized, m) ||
			!q.hostBackfillAllows(sized, m, q.hostBackfillFences(scan)[hostID(m)]) {
			continue
		}
		hint := PortabilityHint{Target: target, Change: change, FreeCores: m.FreeCPUCores, FreeHostGB: m.FreeHostMemoryGB}
		if !cpu {
			hint.FreeDeviceGB = m.FreeMemoryGB
		} else if m.CapabilityProfile != nil {
			var accelerators []string
			for _, accelerator := range m.CapabilityProfile.Accelerators {
				if accelerator.Type != "cpu" && validGPU(accelerator.Type) {
					accelerators = append(accelerators, accelerator.Type)
				}
			}
			slices.Sort(accelerators)
			hint.Accelerators = strings.Join(slices.Compact(accelerators), ", ")
		}
		if best == nil || comparePortabilityRoom(hint, *best) > 0 {
			best = &hint
		}
	}
	return best
}

func comparePortabilityRoom(a, b PortabilityHint) int {
	return cmp.Or(cmp.Compare(a.FreeCores, b.FreeCores), cmp.Compare(a.FreeHostGB, b.FreeHostGB),
		cmp.Compare(a.FreeDeviceGB, b.FreeDeviceGB), cmp.Compare(targetLabel(b.Target), targetLabel(a.Target)))
}
