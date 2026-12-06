package myce

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"
)

// PlacementIntent is the safe placement facts frozen at submission. It never
// copies recipes or authored reason prose.
type PlacementIntent struct {
	Origin              string            `json:"origin"`
	Scope               string            `json:"scope"`
	HostConstraint      string            `json:"host_constraint"`
	DeviceConstraint    string            `json:"device_constraint"`
	Targets             []ExecutionTarget `json:"targets,omitempty"`
	RecipeDeviceTargets []ExecutionTarget `json:"recipe_device_targets,omitempty"`
	RequiredBackends    []string          `json:"required_backends,omitempty"`
	PreferredBackends   []string          `json:"preferred_backends,omitempty"`
	Environment         PlacementCoverage `json:"environment"`
	Qualification       string            `json:"qualification"`
	// Parity is "unknown" unless a path records it; always emitted (MY-42).
	Parity string `json:"parity"`
}

type PlacementCoverage struct {
	Origin    string            `json:"origin"`
	State     string            `json:"state"`
	Platforms []string          `json:"platforms,omitempty"`
	Targets   []ExecutionTarget `json:"targets,omitempty"`
}

// PlacementDecision is the assignment an attempt received and which authority
// limited the choice; it is history, not current eligibility.
type PlacementDecision struct {
	Origin       string    `json:"origin"`
	Attempt      int       `json:"attempt"`
	AssignedAt   time.Time `json:"assigned_at"`
	Host         string    `json:"host"`
	Devices      []string  `json:"devices,omitempty"`
	HostChoice   string    `json:"host_choice"`
	DeviceChoice string    `json:"device_choice"`
	Reason       string    `json:"reason"`
	LimitedBy    []string  `json:"limited_by"`
}

func placementStrings(values []string) []string {
	values = slices.Clone(values)
	slices.Sort(values)
	return slices.Compact(values)
}

func placementTargets(values []ExecutionTarget) []ExecutionTarget {
	values = slices.Clone(values)
	slices.SortFunc(values, func(a, b ExecutionTarget) int {
		return cmp.Or(cmp.Compare(a.OS, b.OS), cmp.Compare(a.Arch, b.Arch), cmp.Compare(a.Platform, b.Platform))
	})
	return slices.Compact(values)
}

func submissionPlacementIntent(s Spec, j *Job) *PlacementIntent {
	p := &PlacementIntent{Origin: "authored", Scope: "work_resources", HostConstraint: "none", DeviceConstraint: "none", Targets: placementTargets(s.Targets),
		RequiredBackends: placementStrings(s.Needs.Platform.Required), PreferredBackends: placementStrings(s.Needs.Platform.Preferred), Qualification: "not_requested", Parity: "unknown",
		Environment: PlacementCoverage{Origin: "submission", State: "not_required"}}
	if len(p.Targets) > 0 || len(p.RequiredBackends) > 0 {
		p.Scope = "platform_constraints"
	}
	switch {
	case len(s.AllowedMachines) > 0 && len(placementStrings(s.AllowedMachines)) == 1:
		p.HostConstraint, p.Scope = "pin", "host_device_restriction"
	case len(s.AllowedMachines) > 0:
		p.HostConstraint, p.Scope = "allowlist", "host_device_restriction"
	case len(s.ExcludedMachines) > 0:
		p.HostConstraint, p.Scope = "exclusion", "host_device_restriction"
	}
	if s.Needs.GPU != nil && len(s.Needs.GPU.Devices) > 0 {
		p.DeviceConstraint, p.Scope = "selector", "host_device_restriction"
	}
	var sets []map[string]EnvironmentRecipe
	if s.Environment.Key() != "" {
		sets = append(sets, j.EnvironmentRecipes)
	}
	for _, recipes := range j.SidecarEnvironmentRecipes {
		sets = append(sets, recipes)
	}
	if len(sets) > 0 {
		// Platforms every member's recipe set covers.
		p.Environment = PlacementCoverage{Origin: "catalog_snapshot", State: "platforms_only"}
		if s.Environment.Name == "" {
			p.Environment.Origin = "submission_snapshot"
		}
		for name := range sets[0] {
			if !slices.ContainsFunc(sets, func(r map[string]EnvironmentRecipe) bool { _, ok := r[name]; return !ok }) {
				p.Environment.Platforms = append(p.Environment.Platforms, name)
			}
		}
		p.Environment.Platforms = placementStrings(p.Environment.Platforms)
		if slices.ContainsFunc(sets, func(r map[string]EnvironmentRecipe) bool { return len(r) == 0 }) {
			p.Environment.State = "unknown"
		}
	}
	if j.CommandDiscovery != nil {
		p.Environment = PlacementCoverage{Origin: "selected_immutable_member_locks", State: "targets", Targets: placementTargets(j.CommandDiscovery.Targets), Platforms: []string{"cpu"}}
		p.Parity = "not_accepted_for_automatic_production"
	}
	if s.extensionJob() {
		p.Qualification = "required"
		p.Environment = PlacementCoverage{Origin: "extension_snapshot", State: "unknown"}
		for _, e := range j.Extensions {
			for _, v := range e.Variants {
				p.Environment.Targets = append(p.Environment.Targets, v.Target)
				if v.Needs.GPU != nil && len(v.Needs.GPU.Devices) > 0 {
					p.RecipeDeviceTargets = append(p.RecipeDeviceTargets, v.Target)
				}
			}
		}
		p.Environment.Targets, p.RecipeDeviceTargets = placementTargets(p.Environment.Targets), placementTargets(p.RecipeDeviceTargets)
		if len(p.Environment.Targets) > 0 {
			p.Environment.State = "targets"
		}
	}
	return p
}

func (q *Queue) recordPlacementDecision(j *Job, m *Machine, relaxed []string) {
	if q.s.Jobs[j.ID] == j {
		q.touchJob(j.ID)
	}
	intent := j.PlacementIntent
	hostChoice, deviceChoice, limited := "unknown", "unknown", []string{}
	if intent != nil {
		hostChoice, deviceChoice = "scheduler", "scheduler"
		if intent.HostConstraint != "none" {
			switch {
			case !j.Spec.hardHostPin():
				hostChoice = "scheduler_with_authored_preference"
			case intent.HostConstraint == "pin":
				hostChoice = "authored_pin"
			default:
				hostChoice = "scheduler_with_authored_constraint"
			}
			if j.Spec.hardHostPin() {
				limited = append(limited, "authored_host")
			}
		}
		if intent.DeviceConstraint != "none" {
			deviceChoice = "scheduler_with_authored_preference"
			if hardDevicePin(j.Spec) {
				deviceChoice = "authored_selector"
				limited = append(limited, "authored_device")
			}
		}
		if j.Extension != nil {
			for _, e := range j.Extensions {
				if v := e.variant(machineTarget(m)); e.Digest == j.Extension.Digest && v != nil && v.Needs.GPU != nil && len(v.Needs.GPU.Devices) > 0 {
					if deviceChoice == "scheduler" {
						deviceChoice = "authored_recipe_selector"
					}
					limited = append(limited, "authored_recipe_device")
				}
			}
		}
		if len(intent.Targets) > 0 && !slices.Contains(relaxed, "targets") || len(intent.RequiredBackends) > 0 && !slices.Contains(relaxed, "needs.platform") {
			limited = append(limited, "authored_platform")
		}
		if intent.Environment.State != "not_required" {
			limited = append(limited, "environment_coverage")
		}
		if intent.Qualification == "required" {
			limited = append(limited, "qualification")
		}
	}
	if len(q.s.Policies[j.Spec.Project].AllowedMachines) > 0 {
		limited = append(limited, "project_policy")
	}
	reason := "normal admission"
	if j.Timing != nil && j.Timing.PlacementReason != "" {
		reason = j.Timing.PlacementReason
	}
	if len(relaxed) > 0 {
		reason = "used available capacity outside placement preferences: " + strings.Join(relaxed, ", ") + "; " + reason
		if j.Timing != nil {
			j.Timing.PlacementReason = reason
		}
	}
	devices := slices.Clone(j.AllocatedDevices)
	if len(devices) == 0 && m.GPU != "cpu" && m.Device != "" {
		devices = []string{m.Device}
	}
	j.Placement = &PlacementDecision{Origin: "scheduler", Attempt: j.Attempt, AssignedAt: q.clock.Now(), Host: hostID(m), Devices: devices,
		HostChoice: hostChoice, DeviceChoice: deviceChoice, Reason: reason, LimitedBy: limited}
}

// placementStatus marks a job submitted before intents were frozen.
func placementStatus(j *Job) {
	if j.PlacementIntent == nil {
		j.PlacementIntent = &PlacementIntent{Origin: "unknown", Scope: "unknown", HostConstraint: "unknown", DeviceConstraint: "unknown",
			Environment: PlacementCoverage{Origin: "unknown", State: "unknown"}, Qualification: "unknown", Parity: "unknown"}
	}
}

// RequirementReasonStatus says whether a constraint has an authored reason
// and where it lives. Raw prose and arbitrary keys stay in frozen intent.
type RequirementReasonStatus struct {
	Constraint   string `json:"constraint"`
	ReasonSource string `json:"reason_source"` // authored or missing; never proof
	Source       string `json:"source"`
}

func (r RequirementReasonStatus) Summary() string {
	return fmt.Sprintf("%s: reason %s; consult %s (raw text omitted)", r.Constraint, r.ReasonSource, r.Source)
}

var requirementConstraints = []string{"host", "device", "target", "platform", "backend:cpu", "backend:cuda", "backend:xpu", "backend:metal", "backend:fake",
	"min_host_memory_gb", "min_device_memory_gb", "min_cpu_cores", "min_scratch_bytes"}

func requirementReasonStatus(j *Job) []RequirementReasonStatus {
	var rows []RequirementReasonStatus
	add := func(source string, reasons map[string]string, required []string) {
		authored := map[string]bool{}
		for _, key := range required {
			authored[key] = false
		}
		for key, text := range reasons {
			if !slices.Contains(requirementConstraints, key) {
				key = "other"
			}
			authored[key] = authored[key] || strings.TrimSpace(text) != ""
		}
		for key, ok := range authored {
			row := RequirementReasonStatus{key, "missing", source + "[" + key + "]"}
			if ok {
				row.ReasonSource = "authored"
			}
			if key == "other" {
				row.Source = source + "[redacted key]"
			}
			rows = append(rows, row)
		}
	}
	var required, minimums []string
	if len(j.Spec.AllowedMachines) > 0 || len(j.Spec.ExcludedMachines) > 0 {
		required = append(required, "host")
	}
	if len(j.Spec.Targets) > 0 {
		required = append(required, "target")
	}
	if j.PlacementIntent != nil && j.PlacementIntent.DeviceConstraint == "selector" || j.PlacementIntent == nil && j.Spec.Needs.GPU != nil && len(j.Spec.Needs.GPU.Devices) > 0 {
		required = append(required, "device")
	}
	for _, m := range []struct {
		set bool
		key string
	}{{j.Spec.Needs.MinHostMemoryGB > 0, "min_host_memory_gb"}, {j.Spec.Needs.MinDeviceMemoryGB > 0, "min_device_memory_gb"},
		{j.Spec.Needs.MinCPUCores > 0, "min_cpu_cores"}, {j.Spec.Disk != nil && j.Spec.Disk.MinScratchBytes > 0, "min_scratch_bytes"}} {
		if m.set {
			minimums = append(minimums, m.key)
		}
	}
	if len(j.Extensions) == 0 {
		add("spec.requirement_reasons", j.Spec.RequirementReasons, append(required, minimums...))
	} else {
		add("spec.requirement_reasons", j.Spec.RequirementReasons, minimums)
		for _, e := range j.Extensions {
			constraints := slices.Clone(required)
			for _, v := range e.Variants {
				if v.Needs.GPU != nil && len(v.Needs.GPU.Devices) > 0 {
					constraints = append(constraints, "device")
				}
			}
			// The frozen digest names the source without an authored path or key.
			add("extensions[digest="+e.Digest+"].requirement_reasons", e.RequirementReasons, constraints)
		}
	}
	slices.SortFunc(rows, func(a, b RequirementReasonStatus) int { return strings.Compare(a.Source, b.Source) })
	return rows
}
