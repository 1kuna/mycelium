package myce

import "slices"

func logicalCPUs(m *Machine) int {
	if m.CapabilityProfile != nil {
		return m.CapabilityProfile.LogicalCPUs
	}
	return 0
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
