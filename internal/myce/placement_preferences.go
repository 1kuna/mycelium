package myce

import (
	"path/filepath"
	"slices"
	"strings"
	"unicode"
)

// A reason has a machine-readable category and an explanation kept in the
// authored spec. Free-form legacy notes do not turn preferences into fences.
func hardPlacementReason(reason string) bool {
	category, detail, ok := strings.Cut(strings.TrimSpace(reason), ":")
	return ok && strings.TrimSpace(detail) != "" && (category == "architecture" || category == "data_residency")
}

func (s Spec) hardHostPin() bool {
	// Exact-machine system probes and hardware qualification must run on the
	// machine being tested, including jobs accepted by older queues.
	return s.leaseStage || hardPlacementReason(s.RequirementReasons["host"]) || s.ExtensionCheck != nil ||
		s.Name == fleetStartProbeName && s.Project == "mycelium" && s.Class == "maintenance" ||
		len(s.AllowedMachines)+len(s.ExcludedMachines) > 0 && workerLocalPlacementPath(s) != ""
}

// Return the literal only to resolve, which can show the submitter's input.
func workerLocalLiteral(arg string) string {
	for _, word := range strings.FieldsFunc(arg, func(c rune) bool {
		return unicode.IsSpace(c) || strings.ContainsRune("\"'`=<>;|&()[]{},", c)
	}) {
		if filepath.IsAbs(word) && !systemPath(word) {
			return word
		}
	}
	return ""
}

// A literal path on a declared worker is evidence for the existing host
// restriction. Notices name only the field, never the operand or env value.
func workerLocalPlacementPath(s Spec) string {
	local := func(value string) bool { return workerLocalLiteral(value) != "" }
	envUsesLocal := func(env map[string]string) bool {
		for _, value := range env {
			if local(value) {
				return true
			}
		}
		return false
	}
	if filepath.IsAbs(s.Run.Workdir) {
		return "run.workdir"
	}
	if slices.ContainsFunc(s.Run.Command, local) {
		return "run.command"
	}
	if envUsesLocal(s.Run.Env) {
		return "run.env"
	}
	for _, side := range s.Run.Sidecars {
		if slices.ContainsFunc(side.Command, local) || envUsesLocal(side.Env) {
			return "run.sidecars"
		}
	}
	if s.Execution != nil {
		main := s.Execution.Main
		if filepath.IsAbs(main.Workdir) || slices.ContainsFunc(main.Command, local) || envUsesLocal(main.Env) {
			return "execution.main"
		}
		for _, side := range s.Execution.Sidecars {
			if slices.ContainsFunc(side.Command, local) || envUsesLocal(side.Env) {
				return "execution.sidecars"
			}
		}
	}
	if slices.ContainsFunc(s.Args, local) || s.Program != nil && slices.ContainsFunc(s.Program.Args, local) {
		return "job arguments"
	}
	return ""
}

func (s Spec) matchesHostPin(machine string) bool {
	return machineAllowed(s.AllowedMachines, machine) && !contains(s.ExcludedMachines, machine)
}

func (s Spec) hardBackendPin(backends []string) bool {
	return hardPlacementReason(s.RequirementReasons["platform"]) ||
		slices.ContainsFunc(backends, func(backend string) bool {
			return hardPlacementReason(s.RequirementReasons["backend:"+backend])
		})
}

func authoredBackends(j *Job) []string {
	if j.PlacementIntent != nil {
		return j.PlacementIntent.RequiredBackends
	}
	if j.CPUFallbackFrom != nil {
		return j.CPUFallbackFrom.Platform.Required
	}
	return j.Spec.Needs.Platform.Required
}

// A qualified variant can supply its own backend and target. A plain command
// has no alternate backend implementation for the queue to select. Its
// existing CPU fallback opt-in remains the only exception.
func extensionBackendAllowed(j *Job, gpu string) bool {
	backends := authoredBackends(j)
	return !j.Spec.hardBackendPin(backends) || len(backends) == 0 || slices.Contains(backends, gpu)
}

func jobBackendAllows(j *Job, gpu string) bool {
	if j.Spec.extensionJob() {
		return extensionBackendAllowed(j, gpu)
	}
	return j.Spec.backendAllows(gpu)
}

func jobTargetMatches(j *Job, m *Machine) bool {
	return sharedInputsFit(j.Spec, m) && jobTargetShapeMatches(j, m)
}

func jobTargetShapeMatches(j *Job, m *Machine) bool {
	s := j.Spec
	if executionTargetShapeMatches(s, m) {
		return true
	}
	if s.ExtensionCheck != nil || hardPlacementReason(s.RequirementReasons["target"]) {
		return false
	}
	target := machineTarget(m)
	if s.extensionJob() {
		return slices.ContainsFunc(j.Extensions, func(e Extension) bool { return e.variant(target) != nil })
	}
	if !s.Portable || !s.Needs.cpuOnly() || workerLocalPlacementPath(s) != "" {
		return false
	}
	target.Platform = "cpu"
	if j.PlacementIntent != nil && j.PlacementIntent.Environment.State == commandLockTargets {
		return slices.Contains(j.PlacementIntent.Environment.Targets, target)
	}
	return slices.ContainsFunc(s.Targets, func(t ExecutionTarget) bool {
		return t.OS == target.OS && (t.Platform == "" || t.Platform == target.Platform)
	})
}

func matchesDevices(devices []string, m *Machine) bool {
	return devices == nil || !slices.ContainsFunc(targetDevices(m), func(id string) bool {
		return !slices.Contains(devices, id)
	})
}

// Extension recipe device selectors are part of the qualified implementation.
// The caller's selector is a separate preference unless justified.
func hardDevicePin(s Spec) bool {
	return s.ExtensionCheck != nil || hardPlacementReason(s.RequirementReasons["device"])
}

func callerDeviceAllowed(j *Job, m *Machine) bool {
	return !hardDevicePin(j.Spec) || deviceAllowed(j, m)
}

// Use the frozen queue job when a candidate already carries variant-specific
// needs. CPU/GPU, release custody and last-resort policy are decided separately.
func (q *Queue) comparePlacementPreferences(j *Job, a, b *Machine) int {
	if original := q.s.Jobs[j.ID]; original != nil {
		j = original
	}
	x, _ := placementPreferences(j, a)
	y, _ := placementPreferences(j, b)
	return x - y
}

func placementPreferences(j *Job, m *Machine) (misses int, relaxed []string) {
	s := j.Spec
	if !s.matchesHostPin(m.ID) && !s.hardHostPin() {
		misses++
		if !machineAllowed(s.AllowedMachines, m.ID) {
			relaxed = append(relaxed, "allowed_machines")
		}
		if contains(s.ExcludedMachines, m.ID) {
			relaxed = append(relaxed, "excluded_machines")
		}
	}
	if len(s.Targets) > 0 && !hardPlacementReason(s.RequirementReasons["target"]) {
		target := machineTarget(m)
		if s.Needs.cpuOnly() || m.GPU == "cpu" {
			target.Platform = "cpu"
		}
		if !slices.ContainsFunc(s.Targets, func(t ExecutionTarget) bool { return t.matches(target) }) {
			misses++
			relaxed = append(relaxed, "targets")
		}
	}
	backends := authoredBackends(j)
	if s.extensionJob() {
		if len(backends) > 0 && !s.hardBackendPin(backends) && !slices.Contains(backends, m.GPU) {
			misses++
			relaxed = append(relaxed, "needs.platform")
		}
		if intent := j.PlacementIntent; intent != nil && len(intent.PreferredBackends) > 0 &&
			!slices.Contains(intent.PreferredBackends, m.GPU) {
			misses++
		}
	}
	if g := s.Needs.GPU; g != nil && !hardDevicePin(s) && !matchesDevices(g.Devices, m) {
		misses++
		relaxed = append(relaxed, "needs.gpu.devices")
	}
	return misses, relaxed
}
