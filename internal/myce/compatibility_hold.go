package myce

import (
	"slices"
	"strings"
)

const (
	darwinToolsReason = "the job requires Darwin developer tools"
	darwinToolsSource = "authored Darwin targets and xcodebuild requirement"
	darwinToolsAction = "join a Darwin machine with full Xcode and the required SDK"
)

type darwinDeveloperToolIssue string

const (
	darwinCommandLineTools          darwinDeveloperToolIssue = "command_line_tools_only"
	darwinInvalidDeveloperDirectory darwinDeveloperToolIssue = "invalid_developer_directory"
	darwinToolInstallationOwner                              = "installation owner"
	darwinToolInstallationAction                             = "install or select full Xcode with the required SDK, rerun the exact local native check, then refresh the worker's inventory and qualification report"
)

func (e darwinDeveloperToolIssue) reason() string {
	switch e {
	case darwinCommandLineTools:
		return "the worker selected Command Line Tools; xcodebuild requires full Xcode"
	case darwinInvalidDeveloperDirectory:
		return "the worker's selected Xcode developer directory is missing or invalid"
	default:
		return ""
	}
}

// The existing hold reason reaches resolve, job receipts and compact status,
// including their JSON views. Keep the source with the one next action there.
func holdSource(h *Hold, source string) *Hold {
	h.Reason = "source: " + source + "; " + h.Reason
	return h
}

func darwinDeveloperToolsRequired(j *Job) bool {
	if len(j.Spec.Targets) > 0 && slices.Contains(j.Spec.Needs.Tools, "xcodebuild") &&
		!slices.ContainsFunc(j.Spec.Targets, func(t ExecutionTarget) bool { return t.OS != "darwin" }) {
		return true
	}
	if len(j.Spec.Variants) == 0 {
		return false
	}
	for _, v := range j.Spec.Variants {
		if v.Target.OS != "darwin" || !slices.Contains(v.Needs.Tools, "xcodebuild") && !slices.Contains(j.Spec.Needs.Tools, "xcodebuild") {
			return false
		}
	}
	return true
}

func darwinDeveloperToolsHold() *Hold {
	h := withAction(newHold("execution_coverage", ""), ownerConsumer, darwinToolsAction)
	h.Reason = darwinToolsReason
	return holdSource(h, darwinToolsSource)
}

const commandLockTargets = "selected_member_lock_targets"

// Like myce portability, dependency coverage is the intersection of the
// selected immutable member locks. Derive it before submission moves lock
// bytes to the file store. Status consumes only the compact placement intent.
func frozenCommandLockCoverage(s Spec, main map[string]EnvironmentRecipe, sides map[string]map[string]EnvironmentRecipe) ([]ExecutionTarget, bool) {
	if s.hasVariants() || !s.Needs.cpuOnly() || len(s.Targets) == 0 || s.Environment.Key() == "" {
		return nil, false
	}
	member := func(recipes map[string]EnvironmentRecipe) ([]ExecutionTarget, bool) {
		r, ok := recipes["cpu"]
		if !ok {
			return nil, len(recipes) != 0
		}
		c := commandDiscoveryLockCoverage(r)
		if !strings.HasPrefix(c.State, "declared:") {
			return nil, false
		}
		if r.Target != nil {
			c.Targets = slices.DeleteFunc(c.Targets, func(t ExecutionTarget) bool { return t != *r.Target })
		}
		return c.Targets, true
	}
	targets, known := member(main)
	if !known {
		return nil, false
	}
	for _, recipes := range sides {
		memberTargets, known := member(recipes)
		if !known {
			return nil, false
		}
		targets = slices.DeleteFunc(targets, func(t ExecutionTarget) bool { return !slices.Contains(memberTargets, t) })
	}
	return targets, true
}
