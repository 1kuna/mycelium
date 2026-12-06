package myce

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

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

// registrationWarnings are what registering e does not establish, from the
// live portability report: observed targets with no variant, declared ones
// still unqualified, and inventory too stale to show coverage.
func (q *Queue) registrationWarnings(e Extension, contexts ...context.Context) []string {
	report, err := q.Portability(PortabilityRequest{Extension: extensionKey(e)}, contexts...)
	if err != nil {
		return []string{"Live portability coverage unknown; run myce portability --extension NAME@VERSION after repairing inventory or frozen inputs. Registration remains accepted."}
	}
	warnings := []string{}
	for _, row := range report.Targets {
		fresh := slices.DeleteFunc(slices.Clone(row.Hosts), func(h PortabilityHost) bool { return h.Freshness != "fresh" })
		switch label := targetLabel(row.Target); {
		case !row.Observed || row.Runtime != "supported" || len(fresh) == 0:
		case !row.Declared:
			warnings = append(warnings, "Missing variant for observed "+label+". Investigate an explicit implementation with its own resources, lock/environment and native check; run myce portability for per-target actions. Preserve genuine requirement_reasons and obtain owner-accepted MY-19 parity before production.")
		case slices.ContainsFunc(fresh, func(h PortabilityHost) bool { return h.Qualification != "qualified" }):
			warnings = append(warnings, "Declared "+label+" coverage still needs exact native qualification on unqualified hosts; declaration or environment preparation alone does not qualify it.")
		}
	}
	if report.Inventory != "fresh" {
		warnings = append(warnings, "Inventory coverage is "+report.Inventory+"; unavailable or stale inventory cannot establish complete portability. Run myce portability again after fresh inventory arrives.")
	}
	return warnings
}

func productionJob(j *Job) bool {
	return j.Spec.Priority == "production" || jobClass(j.Spec) == "production"
}

// parityHostListHolds: the owner's production machine kinds exclude m.
// Placement and the wait read this one decision.
func (q *Queue) parityHostListHolds(j *Job, m *Machine) bool {
	return !q.commandDiscoveryProduction(j) && j.Spec.ExtensionCheck == nil && productionJob(j) && !q.productionParityAllowed(j, m)
}

// variantParityReason is why production may not use j's variant on m: an
// unapproved machine kind, a failed quality measurement, or a variant whose
// required parity is unmeasured. "" when one qualified variant may run.
func (q *Queue) variantParityReason(j *Job, m *Machine) string {
	switch {
	case q.commandDiscoveryProduction(j):
		return commandDiscoveryParityAction
	case j.Spec.ExtensionCheck != nil:
		return ""
	case q.parityHostListHolds(j, m):
		return productionParityHostHold + ": held: " + targetLabel(jobTargetOn(j, m)) + " is not a machine kind the project approved for production; " + variantParityAction
	}
	approved, _ := q.parityApproved(j, m)
	started := j.State == "running" || j.State == "stopping"
	reason := ""
	for _, e := range j.Extensions {
		one := *j
		one.Extensions = []Extension{e}
		if !e.matchesTarget(m) || started && j.Extension != nil && j.Extension.Digest != e.Digest || qualifiedExtension(&one, m) == nil {
			continue
		}
		measured, failure := variantQuality(e, j.Spec, m)
		unmeasured := productionJob(j) && !measured && !approved && (e.ProductionParityRequired || e.hasQuality(j.Spec.workType()))
		if failure == "" && !unmeasured {
			return ""
		}
		reason = cmp.Or(failure, "quality measurements unknown; "+variantParityAction)
	}
	return reason
}

// variantParityHold holds production on m for its machine kind or its
// variant's parity.
func (q *Queue) variantParityHold(j *Job, m *Machine) *Hold {
	kind := "production_parity"
	if q.parityHostListHolds(j, m) {
		kind = productionParityHostHold
	}
	if why := q.variantParityReason(j, m); why != "" {
		return newHold(kind, why)
	}
	return nil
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

var darwinToolIssues = map[darwinDeveloperToolIssue]string{
	darwinCommandLineTools:          "the worker selected Command Line Tools; xcodebuild requires full Xcode",
	darwinInvalidDeveloperDirectory: "the worker's selected Xcode developer directory is missing or invalid",
}

func (e darwinDeveloperToolIssue) reason() string { return darwinToolIssues[e] }

// darwinQualificationTools: on Darwin, a check needing xcodebuild that the
// launch inventory lacks, with the worker's toolchain observation.
func darwinQualificationTools(candidate *Job, m *Machine) (reason, observed string) {
	lacksXcode := func() bool {
		probe := nativeQualificationProbe(candidate)
		return slices.Contains(missingTools(&probe, m), "xcodebuild")
	}
	if machineTarget(m).OS == "darwin" && slices.Contains(candidate.Spec.Needs.Tools, "xcodebuild") && lacksXcode() {
		reason, observed = "tools_missing: the worker does not report usable xcodebuild", m.DarwinDeveloperTools.reason()
	}
	return reason, observed
}

// holdSource prefixes a hold's reason with the evidence it comes from.
func holdSource(h *Hold, source string) *Hold {
	h.Reason = fmt.Sprintf("source: %s; %s", source, h.Reason)
	return h
}

// darwinDeveloperToolsRequired: every authored target, or every variant of
// every extension, is Darwin and needs xcodebuild.
func darwinDeveloperToolsRequired(j *Job) bool {
	xcode := func(tools []string) bool { return slices.Contains(tools, "xcodebuild") }
	if len(j.Spec.Targets) > 0 && xcode(j.Spec.Needs.Tools) && !slices.ContainsFunc(j.Spec.Targets, func(t ExecutionTarget) bool { return t.OS != "darwin" }) {
		return true
	}
	needsXcode := func(v ExtensionVariant) bool {
		return v.Target.OS == "darwin" && (xcode(v.Needs.Tools) || xcode(j.Spec.Needs.Tools))
	}
	return len(j.Extensions) > 0 && !slices.ContainsFunc(j.Extensions, func(e Extension) bool {
		return len(e.Variants) == 0 || slices.ContainsFunc(e.Variants, func(v ExtensionVariant) bool { return !needsXcode(v) })
	})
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

// plannedJob is j as the planner sees it, with its learned memory runs on
// runsOn.
func (q *Queue) plannedJob(j *Job, machines, runsOn []*Machine, now time.Time) placement.Job {
	pj := q.placementJob(j, machines, false, now)
	pj.History, pj.FamilyRuns, pj.UnifiedProductionFloor = q.learnedRuns(j, runsOn, q.currentMemoryEvidence())
	return pj
}

// targetPlacementWait is j's reason on one target, planned with the work
// already holding that machine and its memory evidence.
func (q *Queue) targetPlacementWait(j *Job, target *Machine) placement.Reason {
	owner := q.s.Machines[target.ID]
	if owner == nil {
		return placement.Reason{Kind: placement.CannotRun, Code: "no_machine"}
	}
	now, here := q.clock.Now(), []*Machine{owner}
	pj := q.plannedJob(j, here, here, now)
	pj.Needs.Pin.Machine, pj.Needs.Backends = target.ID, nil
	if target.GPU != "cpu" {
		pj.Needs.Backends, pj.Needs.Pin.Device = []string{target.GPU}, target.Device
		if owner.Devices == nil {
			pj.Needs.Pin.Device = legacyCard
		}
	}
	s := placement.Snapshot{Machines: []placement.Machine{q.placementMachine(owner, now)}, Jobs: []placement.Job{pj}, Policy: q.placementPolicy(), Retained: q.placementReleases(owner.ID)}
	for _, live := range q.liveJobs() {
		if live.ID != j.ID && live.Machine == owner.ID && batchReservesCapacity(live) {
			s.Jobs = append(s.Jobs, q.placementJob(live, here, false, now))
		}
	}
	return placement.Place(s, q.clock).Waiting[j.ID]
}

// qualificationPlacement plans j alone on target's permanent room.
func (q *Queue) qualificationPlacement(j *Job, target *Machine) (placement.Start, placement.Reason) {
	if j.Spec.Needs.cpuOnly() {
		target = startView(target, nil, true)
	}
	now := q.clock.Now()
	pj := q.plannedJob(j, nil, []*Machine{target}, now)
	pj.Environment, pj.Upstream, pj.Paused = "", "", false
	pj.Needs.Pin.Machine, pj.Needs.Pin.Device, pj.Needs.Backends = target.ID, "", nil
	if target.GPU != "cpu" {
		pj.Needs.Backends = []string{target.GPU}
	}
	pj.Needs.MinRAM = max(pj.Needs.MinRAM, memoryMemberFloor(j, target))
	p := placement.Place(placement.Snapshot{Machines: []placement.Machine{q.permanentRoom(target, now)}, Jobs: []placement.Job{pj}, Policy: q.placementPolicy()}, q.clock)
	if len(p.Starts) > 0 {
		return p.Starts[0], placement.Reason{}
	}
	return placement.Start{}, p.Waiting[j.ID]
}

// permanentRoom is target's planner machine with nothing on it: no other
// attempts, preparations or contact limits, its RAM whole within any
// allowance, and every card of its backend present and free.
func (q *Queue) permanentRoom(target *Machine, now time.Time) placement.Machine {
	m := q.placementMachine(target, now)
	m.Gone, m.Disabled, m.Silent, m.Builder, m.Preparing, m.OccupiedCores, m.OccupiedSlots = false, false, false, false, nil, 0, 0
	ram := max(m.RAM.Capacity, target.FreeHostMemoryGB)
	if m.RAM.Allowance > 0 {
		ram = min(ram, m.RAM.Allowance)
	}
	m.RAM = placement.Pool{Capacity: ram, Allowance: m.RAM.Allowance, Reading: &ram, Free: ram, Declared: m.RAM.Declared, Measured: m.RAM.Measured}
	devices := targetDevices(target)
	cards := m.Cards[:0]
	for _, c := range m.Cards {
		if target.GPU != "cpu" && c.Backend == target.GPU && (target.Devices == nil || slices.Contains(devices, c.ID)) {
			cards = append(cards, c)
		}
	}
	for i := range cards {
		cards[i].Off, cards[i].Unknown, cards[i].Stale, cards[i].Free = false, false, false, cards[i].Capacity
		cards[i].Reading = &cards[i].Capacity
	}
	m.Cards = cards
	return m
}

// memoryMemberFloor is the largest declared member memory, the qualified
// variant's members on target included.
func memoryMemberFloor(j *Job, target *Machine) float64 {
	members := []float64{j.Spec.Run.MemoryGB}
	for _, s := range j.Spec.Run.Sidecars {
		members = append(members, s.MemoryGB)
	}
	if e := qualifiedExtension(j, target); e != nil {
		if v := e.variant(machineTarget(target)); v != nil {
			members = append(members, v.Execution.Main.MemoryGB)
			for _, s := range v.Execution.Sidecars {
				members = append(members, s.MemoryGB)
			}
		}
	}
	return slices.Max(members)
}
