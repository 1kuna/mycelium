package myce

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"runtime"
	"slices"
	"strings"
	"syscall"
)

// SharedHostProfile protects additional interactive use. Size the reserve from
// representative owner bursts, not total RAM or a machine/deployment name.
// Zero in a check-in reply explicitly removes the profile.
type SharedHostProfile struct {
	InteractiveReserveGB float64 `json:"interactive_reserve_gb"`
}

func cloneSharedHost(p *SharedHostProfile) *SharedHostProfile {
	if p == nil {
		return nil
	}
	copy := *p
	return &copy
}

// Placement can include a cold locked environment. Launch still requires a
// prepared cache entry.
func sharedHostJobFits(j *Job, m *Machine) bool { return sharedHostRefusal(j, m) == "" }

func interactiveExcludedClass(class string) bool {
	switch strings.ToLower(class) {
	case "batch", "rollout", "eval":
		return true
	}
	return false
}

// Policy tiers can classify work independently of its submitted class. The
// queue checks both; the worker independently fences the immutable class.
func (q *Queue) sharedHostAdmissionRefusal(j *Job, m *Machine) string {
	if why := sharedHostRefusal(j, m); why != "" {
		return why
	}
	if m.SharedHost != nil && interactiveExcludedClass(q.priorityMatch(j.Spec).Tier) {
		return "shared interactive host excludes batch, rollout and eval tiers regardless of fleet pressure"
	}
	return ""
}

func (q *Queue) sharedHostAdmissionHold(j *Job, m *Machine) (*Hold, AdmissionPredicate) {
	why := q.sharedHostAdmissionRefusal(j, m)
	if m.SharedHostReason != "" && m.SharedHostReason == q.hostPressureReason(m) {
		return newHold("shared_host_pressure", why), predicateSharedHostPressure
	}
	return reasonHold("capability", why), predicateSharedHostProfile
}

// sharedHostRefusal names the failed shared-host condition and its fix, so a
// refusal and resolve explain the same rule (#548). Empty means admitted.
func sharedHostRefusal(j *Job, m *Machine) string {
	if m.SharedHostReason != "" {
		return "shared host temporarily unavailable: " + m.SharedHostReason
	}
	if m.SharedHost == nil {
		return ""
	}
	if interactiveExcludedClass(jobClass(j.Spec)) {
		return "shared interactive host excludes batch, rollout and eval classes regardless of fleet pressure"
	}
	// Admission and launch also receive the physical worker's accelerator
	// view. CPU payloads use their prepared CPU recipes on either kind of host.
	m = cpuMachineView(m)
	switch {
	case !j.Spec.Needs.cpuOnly():
		return "shared host admits CPU-only work; this job requests an accelerator"
	case j.Spec.extensionJob():
		return "shared host admits plain commands only, not extension work"
	case !environmentReady(j, m):
		if r := sharedHostEnvironmentRecipe(j, m); r.Key == "" {
			return "shared host can only prepare a plain CPU command's locked pixi or uv environment"
		}
		if !m.EnvironmentBuilder {
			return "locked environment is unprepared and this shared host has no environment builder"
		}
	}
	for _, side := range j.Spec.Run.Sidecars {
		if side.Environment != "" {
			r, ok := commandEnvironmentRecipe(j, j.SidecarEnvironmentRecipes[side.Name], m)
			if !ok || !slices.Contains(m.Environments, r.Key) {
				return "sidecar " + side.Name + " environment must already be prepared on this shared host"
			}
		}
	}
	return ""
}

func sharedHostEnvironmentRecipe(j *Job, m *Machine) EnvironmentRecipe {
	r := j.EnvironmentRecipes["cpu"]
	if j.CommandDiscovery != nil {
		r = commandPreparationRecipe(j, m)
	}
	if !sharedEnvironmentRecipeFits(r) {
		return EnvironmentRecipe{}
	}
	return r
}

func sharedEnvironmentRecipeFits(r EnvironmentRecipe) bool {
	return r.Key != "" && r.Platform == "cpu" && r.Preparation == nil && r.Binary == "" && r.BinaryRelative == "" &&
		r.LockFile != "" && (r.Backend == "pixi" || r.Backend == "uv" || r.Backend == "")
}

// Use live pressure and retry evidence rather than the permanent-capacity
// projection, which intentionally clears temporary pressure.
func (q *Queue) sharedHostWaitReason(j *Job, target *Machine) string {
	m := q.s.Machines[target.ID]
	if why := q.sharedHostAdmissionRefusal(j, m); why != "" {
		return why
	}
	if why := q.sharedHostBackoffReason(j, m); why != "" {
		return why
	}
	if !environmentReady(j, target) {
		if why := q.diskHeadroomReason(j, m); why != "" {
			return why
		}
		if q.environmentFailureBlocked(j, target) {
			if report := q.environmentHold(j, target); report != nil {
				return report.Detail
			}
		}
	}
	return ""
}

// Hold the existing host CPU allowance exclusively while building. The build
// and payload use separate turns, so their RAM charges cannot overlap.
func (q *Queue) sharedHostEnvironmentPlan(m *Machine) []EnvironmentRecipe {
	if m.GPU != "cpu" || m.SharedHost == nil || m.SharedHostReason != "" ||
		!q.hostLaunchAllowed(m, m.Session) || !m.EnvironmentBuilder || q.preparationStopping(m) ||
		q.hostPressureReason(m) != "" || q.sharedOwnerPressure(m) != "" {
		return nil
	}
	for _, p := range q.s.PreparationPlans {
		if owner := q.s.Machines[p.Machine]; !p.Started || owner == nil || hostID(owner) != hostID(m) {
			continue
		}
		if p.Machine == m.ID && p.Session == m.Session && p.Kind == "environment" && p.PreparationMemoryGB > 0 {
			if r := q.sharedHostPreparationRecipe(m, p); r.Key != "" {
				r.Launch = &p
				return []EnvironmentRecipe{r}
			}
		}
		return nil
	}
	if m.EffectiveCPUCores <= 0 || !cpuAllocationFits(m, m.EffectiveCPUCores) || m.FreeHostMemoryGB <= 0 {
		return nil
	}
	scan := q.placementScan()
	j := q.candidate(m, nil, scan)
	if j == nil || environmentReady(j, m) {
		return nil
	}
	r := sharedHostEnvironmentRecipe(j, m)
	if r.Key == "" {
		return nil
	}
	for _, other := range scan.machines {
		if other.SharedHost != nil || q.s.HostMaintenance[hostID(other)].LastResort ||
			!q.workerIdle(other, j) || !q.placementAllowed(j, other) || !q.fits(j, other, other.FreeMemoryGB) ||
			(!environmentReady(j, other) && !q.preparationAvailable(other, false)) {
			continue
		}
		if winner := q.candidate(other, nil, scan); winner != nil && winner.ID == j.ID {
			return nil
		}
	}
	launch := q.issuePreparationFor(m, "environment", r.Key, j)
	launch.CPUCores = m.EffectiveCPUCores
	launch.PreparationMemoryGB = m.FreeHostMemoryGB
	q.s.PreparationPlans[launch.Attempt] = launch
	r.Launch = &launch
	return []EnvironmentRecipe{r}
}

func (q *Queue) sharedHostPreparationRecipe(m *Machine, p HostLaunch) EnvironmentRecipe {
	j := q.s.Jobs[p.Demand]
	if j == nil || j.State != "queued" || j.Pause != nil || p.PriorityStop != nil ||
		!q.placementDemandAllowed(j, m) || !memorySizingTargetFits(j, m) || environmentReady(j, m) ||
		q.sharedHostAdmissionRefusal(j, m) != "" || q.hostPressureReason(m) != "" || q.sharedOwnerPressure(m) != "" {
		return EnvironmentRecipe{}
	}
	r := sharedHostEnvironmentRecipe(j, m)
	if r.Key != p.Key {
		return EnvironmentRecipe{}
	}
	return r
}

// Only bounded in-memory history is read here. Existing live reserves and static
// budgets remain upper bounds; an empty history never means zero external use.
func (q *Queue) sharedHostRoom(m *Machine, room, reserved float64) float64 {
	m.SharedHostReason = ""
	p := q.s.HostMaintenance[hostID(m)].SharedHost
	if p == nil {
		if m.SharedHost != nil {
			m.SharedHostReason = "shared host profile awaiting worker acknowledgement"
			return 0
		}
		return room
	}
	if m.SharedHost == nil || *p != *m.SharedHost {
		m.SharedHostReason = "shared host profile awaiting worker acknowledgement"
		return 0
	}
	if m.CapabilityProfile != nil && m.CapabilityProfile.OS == "linux" {
		if _, dev := q.clock.(*devClock); !dev && m.SharedCPUEnforcement != fmt.Sprintf("cgroup v2 cpu.weight=10 cpu.max=%d/100000", m.CPUBudgetCores*100000) {
			m.SharedHostReason = "shared host CPU time enforcement unavailable"
			return 0
		}
	}
	workers := 0
	for _, other := range q.s.Machines {
		if hostID(other) == hostID(m) && !other.Gone && !q.unreported[other.ID] && other.Replacement == nil {
			workers++
		}
	}
	if m.CapabilityProfile != nil && m.CapabilityProfile.OS == "linux" && workers > 1 {
		if _, dev := q.clock.(*devClock); !dev {
			m.SharedHostReason = "shared host aggregate CPU control requires one machine worker"
			return 0
		}
	}
	h := q.externalMemoryStatus(hostID(m))
	o := m.MemoryObservation
	if !validHostMemoryObservation(o) || h == nil || h.Week.Samples == 0 {
		m.SharedHostReason = "shared host requires live and historical external RAM observations"
		return 0
	}
	// Pressure is checked after every structural reason, so qualification can
	// tell a busy owner (queue and wait) from an unqualified host (#605).
	if reason := q.hostPressureReason(m); reason != "" {
		m.SharedHostReason = reason
		return 0
	}
	// This profile requires a measured additional burst reserve. The external
	// peak already contains observed owner growth; a percentage of that whole
	// baseline is not another independent burst measurement (#389).
	// The live reading already keeps the owner reserve as its margin.
	historical := math.Floor(max(0, o.TotalGB-h.Week.MaxGB-p.InteractiveReserveGB)*4) / 4
	return min(room, historical-reserved)
}

func validHostMemoryObservation(o *HostMemoryObservation) bool {
	return o != nil && validMemoryValue(o.ReserveGB) && validMemoryValue(o.TotalGB) && o.TotalGB > 0 && validMemoryValue(o.UsedGB) && o.UsedGB <= o.TotalGB && validMemoryValue(o.MyceliumGB) && o.MyceliumGB <= o.UsedGB
}

// Establish Darwin payload priority after its execution gate opens. Successful
// external requests on the launching shell do not always survive to the payload.
// Standard tools apply nice and inheritable background policy from the payload
// itself without changing the worker's control process.
func sharedHostCommand(argv []string, p *SharedHostProfile) []string {
	if p == nil || runtime.GOOS != "darwin" {
		return argv
	}
	return append([]string{"/usr/bin/nice", "-n", "10", "/usr/sbin/taskpolicy", "-b"}, argv...)
}

var sharedHostSetBackgroundPriority = func(pid int) error {
	// Darwin sys/resource.h: PRIO_DARWIN_PROCESS, PRIO_DARWIN_BG.
	return syscall.Setpriority(4, pid, 0x1000)
}

// The supervisor is still behind its execution gate. Its payload/descendants
// inherit nice=10, leaving the worker's control goroutines at normal priority.
func applySharedHostPriority(pid int, p *SharedHostProfile) error {
	if p == nil {
		return nil
	}
	priority, err := syscall.Getpriority(syscall.PRIO_PROCESS, pid)
	if err != nil {
		return fmt.Errorf("shared host command priority: %w", err)
	}
	// Linux exposes the kernel encoding (20-nice); Darwin returns nice directly.
	if runtime.GOOS == "linux" {
		priority = 20 - priority
	}
	if priority < 10 {
		if err := syscall.Setpriority(syscall.PRIO_PROCESS, pid, 10); err != nil {
			return fmt.Errorf("shared host command priority: %w", err)
		}
	}
	if runtime.GOOS == "darwin" {
		// Apply to the gated process too. sharedHostCommand establishes
		// policy again from inside the payload before executing its command.
		if err := sharedHostSetBackgroundPriority(pid); err != nil {
			log.Printf("warning: shared host background task policy for payload pid %d: %v", pid, err)
		}
	}
	return nil
}

// Launch rechecks current raw RAM. The queue retains the historical bound;
// this check protects owner growth between assignment and execution.
func (w Worker) sharedHostLiveMemory(ctx context.Context) (float64, error) {
	cuda := hostHasUnifiedCUDA(&w.Machine)
	if w.Machine.SharedHost == nil && !cuda {
		return w.HostMemorySource(ctx)
	}
	admission, raw, err := w.sampleHostMemory(ctx)
	if err != nil {
		return 0, err
	}
	if !validMemoryValue(raw) {
		return 0, errors.New("raw host memory unavailable")
	}
	reserve := 0.0
	if w.Machine.SharedHost != nil {
		reserve = w.Machine.SharedHost.InteractiveReserveGB
	}
	if cuda {
		floor, ok := unifiedCUDAFloor(&w.Machine)
		if !ok {
			return 0, errors.New("unified CUDA physical capacity unavailable")
		}
		reserve = max(reserve, floor)
	}
	return max(0, min(admission, raw-reserve)), nil
}
