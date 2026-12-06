package myce

import (
	"context"
	"slices"
	"strings"

	"mycelium/internal/placement"
)

const variantParityAction = "MY-19 production parity approval required: compare this variant's outputs with the reference within the project's accuracy criteria in a check or experiment on a machine of this kind, then approve the kind with myce parity add --project PROJECT --work WORK --evidence JOB_ID; native qualification alone is not cross-variant parity"

// The hold kind for production outside the project's approved machine kinds.
const productionParityHostHold = "production_parity_kind"

// ExtensionRegistration is a registration reply. Registering neither runs an
// implementation nor proves its requirements or parity.
type ExtensionRegistration struct {
	OK       bool     `json:"ok"`
	Warnings []string `json:"warnings,omitempty"`
}

func portabilityWarnings(report PortabilityReport) []string {
	warnings := []string{}
	for _, row := range report.Targets {
		if !row.Observed || row.Runtime != "supported" || !slices.ContainsFunc(row.Hosts, func(h PortabilityHost) bool { return h.Freshness == "fresh" }) {
			continue
		}
		if !row.Declared {
			warnings = append(warnings, "Missing variant for observed "+targetLabel(row.Target)+". Investigate an explicit implementation with its own resources, lock/environment and native check; run myce portability for per-target actions. Preserve genuine requirement_reasons and obtain owner-accepted MY-19 parity before production.")
		} else if slices.ContainsFunc(row.Hosts, func(h PortabilityHost) bool { return h.Freshness == "fresh" && h.Qualification != "qualified" }) {
			warnings = append(warnings, "Declared "+targetLabel(row.Target)+" coverage still needs exact native qualification on unqualified hosts; declaration or environment preparation alone does not qualify it.")
		}
	}
	if report.Inventory != "fresh" {
		warnings = append(warnings, "Inventory coverage is "+report.Inventory+"; unavailable or stale inventory cannot establish complete portability. Run myce portability again after fresh inventory arrives.")
	}
	return warnings
}

func (q *Queue) extensionRegistrationWarnings(e Extension, contexts ...context.Context) []string {
	report, err := q.Portability(PortabilityRequest{Extension: extensionKey(e)}, contexts...)
	if err != nil {
		return []string{"Live portability coverage unknown; run myce portability --extension NAME@VERSION after repairing inventory or frozen inputs. Registration remains accepted."}
	}
	return portabilityWarnings(report)
}

func productionJob(j *Job) bool {
	return j.Spec.Priority == "production" || jobClass(j.Spec) == "production"
}

// parityHostListHolds: the owner's production machine kinds exclude m.
// Placement and the wait read this one decision.
func (q *Queue) parityHostListHolds(j *Job, m *Machine) bool {
	return !q.commandDiscoveryProduction(j) && j.Spec.ExtensionCheck == nil && productionJob(j) && !q.productionParityAllowed(j, m)
}

// variantParityReason is why production may not use j's variant on m, or "".
func (q *Queue) variantParityReason(j *Job, m *Machine) string {
	if q.commandDiscoveryProduction(j) {
		return commandDiscoveryParityAction
	}
	if j.Spec.ExtensionCheck != nil {
		return ""
	}
	if q.parityHostListHolds(j, m) {
		return productionParityHostHold + ": held: " + targetLabel(jobTargetOn(j, m)) + " is not a machine kind the project approved for production; " + variantParityAction
	}
	approved, _ := q.parityApproved(j, m)
	reason := ""
	for _, e := range j.Extensions {
		if !e.matchesTarget(m) || (j.State == "running" || j.State == "stopping") && j.Extension != nil && j.Extension.Digest != e.Digest {
			continue
		}
		one := *j
		one.Extensions = []Extension{e}
		if qualifiedExtension(&one, m) == nil {
			continue
		}
		measured, failure := variantQuality(e, j.Spec, m)
		switch {
		case failure != "":
			reason = failure
		case productionJob(j) && !measured && !approved && (e.ProductionParityRequired || e.hasQuality(j.Spec.workType())):
			reason = "quality measurements unknown; " + variantParityAction
		default:
			return ""
		}
	}
	return reason
}

func (q *Queue) variantParityHold(j *Job, m *Machine) *Hold {
	why := q.variantParityReason(j, m)
	switch {
	case why == "":
		return nil
	case q.parityHostListHolds(j, m):
		return newHold(productionParityHostHold, why)
	}
	return newHold("production_parity", why)
}

func jobHasVariants(j *Job) bool {
	return slices.ContainsFunc(j.Extensions, func(e Extension) bool { return len(e.Variants) > 0 })
}

const (
	nativeFailureReason = "the recorded native check failed"
	nativeFailureSource = "matching native qualification report"
	nativeFailureAction = "inspect the recorded native check failure before changing the implementation"
	darwinToolsReason   = "the job requires Darwin developer tools; SDK availability requires native qualification"
	darwinToolsSource   = "authored Darwin targets and xcodebuild requirement"
	darwinToolsAction   = "qualify the required SDK on a Darwin target"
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
	}
	return ""
}

// darwinQualificationTools reads the inventory that gates launch for the
// check's frozen recipe; the PATH observation only explains the toolchain.
func darwinQualificationTools(candidate *Job, m *Machine) (reason, observed string) {
	if machineTarget(m).OS != "darwin" || !slices.Contains(candidate.Spec.Needs.Tools, "xcodebuild") {
		return "", ""
	}
	probe := nativeQualificationProbe(candidate)
	if !slices.Contains(missingTools(&probe, m), "xcodebuild") {
		return "", ""
	}
	return "tools_missing: the worker does not report usable xcodebuild", m.DarwinDeveloperTools.reason()
}

// holdSource names the evidence a hold reason comes from.
func holdSource(h *Hold, source string) *Hold {
	h.Reason = "source: " + source + "; " + h.Reason
	return h
}

// darwinDeveloperToolsRequired: every authored target or variant is Darwin
// and needs xcodebuild.
func darwinDeveloperToolsRequired(j *Job) bool {
	if len(j.Spec.Targets) > 0 && slices.Contains(j.Spec.Needs.Tools, "xcodebuild") && !slices.ContainsFunc(j.Spec.Targets, func(t ExecutionTarget) bool { return t.OS != "darwin" }) {
		return true
	}
	if len(j.Extensions) == 0 {
		return false
	}
	for _, e := range j.Extensions {
		if len(e.Variants) == 0 {
			return false
		}
		for _, v := range e.Variants {
			if v.Target.OS != "darwin" || !slices.Contains(v.Needs.Tools, "xcodebuild") && !slices.Contains(j.Spec.Needs.Tools, "xcodebuild") {
				return false
			}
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

// frozenCommandLockCoverage is the intersection of the selected immutable
// member locks' targets, as myce portability computes it.
func frozenCommandLockCoverage(s Spec, main map[string]EnvironmentRecipe, sides map[string]map[string]EnvironmentRecipe) ([]ExecutionTarget, bool) {
	if s.extensionJob() || !s.Needs.cpuOnly() || len(s.Targets) == 0 || s.Environment.Key() == "" {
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
	for _, recipes := range sides {
		if !known {
			break
		}
		var others []ExecutionTarget
		others, known = member(recipes)
		targets = slices.DeleteFunc(targets, func(t ExecutionTarget) bool { return !slices.Contains(others, t) })
	}
	if !known {
		return nil, false
	}
	return targets, true
}

// targetPlacementWait plans j alone on one target with that target's
// current custody and memory evidence.
func (q *Queue) targetPlacementWait(j *Job, target *Machine) placement.Reason {
	owner := q.s.Machines[target.ID]
	if owner == nil {
		return placement.Reason{Kind: placement.CannotRun, Code: "no_machine"}
	}
	now := q.clock.Now()
	m := q.placementMachine(owner, now)
	pj := q.placementJob(j, []*Machine{owner}, false, now)
	pj.Needs.Backends, pj.Needs.Pin.Machine = nil, target.ID
	if target.GPU != "cpu" {
		pj.Needs.Backends, pj.Needs.Pin.Device = []string{target.GPU}, target.Device
		if owner.Devices == nil {
			pj.Needs.Pin.Device = legacyCard
		}
	}
	pj.History, pj.FamilyRuns, pj.UnifiedProductionFloor = q.learnedRuns(j, []*Machine{owner}, q.currentMemoryEvidence())
	s := placement.Snapshot{Machines: []placement.Machine{m}, Jobs: []placement.Job{pj}, Policy: q.placementPolicy(), Retained: q.placementReleases(m.ID)}
	for _, live := range q.liveJobs() {
		if live.ID != j.ID && live.Machine == m.ID && batchReservesCapacity(live) {
			s.Jobs = append(s.Jobs, q.placementJob(live, []*Machine{owner}, false, now))
		}
	}
	return placement.Place(s, q.clock).Waiting[j.ID]
}

// qualificationPlacement plans j on target with its permanent room: no
// occupancy, every card free and present.
func (q *Queue) qualificationPlacement(j *Job, target *Machine) (placement.Start, placement.Reason) {
	if j.Spec.Needs.cpuOnly() {
		target = startView(target, nil, true)
	}
	now := q.clock.Now()
	m := q.placementMachine(target, now)
	m.Gone, m.Disabled, m.Silent, m.Builder, m.Preparing, m.OccupiedCores, m.OccupiedSlots = false, false, false, false, nil, 0, 0
	ram := max(m.RAM.Capacity, target.FreeHostMemoryGB)
	if m.RAM.Allowance > 0 {
		ram = min(ram, m.RAM.Allowance)
	}
	m.RAM = placement.Pool{Capacity: ram, Allowance: m.RAM.Allowance, Reading: &ram, Free: ram, Declared: m.RAM.Declared, Measured: m.RAM.Measured}
	devices := targetDevices(target)
	m.Cards = slices.DeleteFunc(m.Cards, func(c placement.Card) bool {
		return target.GPU == "cpu" || c.Backend != target.GPU || target.Devices != nil && !slices.Contains(devices, c.ID)
	})
	for i := range m.Cards {
		c := &m.Cards[i]
		c.Off, c.Unknown, c.Stale, c.Free, c.Reading = false, false, false, c.Capacity, &c.Capacity
	}
	pj := q.placementJob(j, nil, false, now)
	pj.Environment, pj.Upstream, pj.Paused = "", "", false
	pj.Needs.Pin.Machine, pj.Needs.Pin.Device, pj.Needs.Backends = target.ID, "", nil
	if target.GPU != "cpu" {
		pj.Needs.Backends = []string{target.GPU}
	}
	pj.Needs.MinRAM = max(pj.Needs.MinRAM, memoryMemberFloor(j, target))
	pj.History, pj.FamilyRuns, pj.UnifiedProductionFloor = q.learnedRuns(j, []*Machine{target}, q.currentMemoryEvidence())
	p := placement.Place(placement.Snapshot{Machines: []placement.Machine{m}, Jobs: []placement.Job{pj}, Policy: q.placementPolicy()}, q.clock)
	if len(p.Starts) > 0 {
		return p.Starts[0], placement.Reason{}
	}
	return placement.Start{}, p.Waiting[j.ID]
}

// memoryMemberFloor is the largest declared member memory, including the
// qualified variant's members on target.
func memoryMemberFloor(j *Job, target *Machine) float64 {
	floor := j.Spec.Run.MemoryGB
	for _, s := range j.Spec.Run.Sidecars {
		floor = max(floor, s.MemoryGB)
	}
	if e := qualifiedExtension(j, target); e != nil {
		if v := e.variant(machineTarget(target)); v != nil {
			floor = max(floor, v.Execution.Main.MemoryGB)
			for _, s := range v.Execution.Sidecars {
				floor = max(floor, s.MemoryGB)
			}
		}
	}
	return floor
}
