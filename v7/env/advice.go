package env

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
)

// The read-only advice behind `myce spec check --resolve` and
// `myce portability`, in r6.77's JSON shapes, answered from live inventory.
// Production approval names a machine kind, never a host.

type resolveRequest struct {
	SourceUnverified   bool                `json:"source_unverified,omitempty"`
	UnstagedInputs     []string            `json:"unstaged_inputs,omitempty"`
	InspectNAS         bool                `json:"inspect_nas,omitempty"`
	Recipe             *contract.Extension `json:"recipe,omitempty"`
	Spec               contract.Spec       `json:"spec"`
	RequirementReasons map[string]string   `json:"requirement_reasons,omitempty"`
}

// ResolveReport is the /api/resolve body.
type ResolveReport struct {
	ToolHintsChecked   bool             `json:"tool_hints_checked,omitempty"`
	ToolHintsPending   bool             `json:"tool_hints_pending,omitempty"`
	TranslationChecked bool             `json:"translation_checked,omitempty"`
	ReferenceChecked   bool             `json:"reference_checked,omitempty"`
	TrialKeys          bool             `json:"trial_keys,omitempty"` // includes selected tools and preparation
	Hold               *contract.Hold   `json:"hold,omitempty"`
	ObservedAt         time.Time        `json:"observed_at"`
	Resolved           []string         `json:"resolved"`
	Targets            []ResolveTarget  `json:"targets"`
	Findings           []ResolveFinding `json:"findings"`
	Notes              []string         `json:"notes"`
}

type ResolveTarget struct {
	ToolPreference string                   `json:"tool_preference,omitempty"`
	Stage          string                   `json:"stage,omitempty"`
	ResourceWait   string                   `json:"resource_wait,omitempty"`
	Comparison     string                   `json:"comparison,omitempty"`
	Devices        []string                 `json:"devices,omitempty"`
	Scope          string                   `json:"trial_scope,omitempty"`
	Revision       string                   `json:"comparison_revision,omitempty"`
	ReadyCost      *float64                 `json:"ready_cost_seconds,omitempty"`
	DeviceIdentity string                   `json:"device_identity,omitempty"`
	Machine        string                   `json:"machine"`
	Target         contract.ExecutionTarget `json:"target"`
	Freshness      string                   `json:"freshness"`
	Eligible       bool                     `json:"eligible"`
	Reason         string                   `json:"reason"`
}

// ResolveFinding names the field, the side that can't see or run it, and a fix.
type ResolveFinding struct {
	Field   string `json:"field"`
	Side    string `json:"side"`
	Problem string `json:"problem"`
	Fix     string `json:"fix"`
}

func decode(body []byte, v any) error {
	if err := json.Unmarshal(body, v); err != nil {
		return &contract.APIError{Status: 400, Code: contract.CodeRequestInvalid, Message: "request body is not valid JSON"}
	}
	return nil
}

// Resolve distinguishes eligible targets from current resource waits.
func Resolve(_ context.Context, body []byte, v contract.View) (any, error) {
	var req resolveRequest
	if err := decode(body, &req); err != nil {
		return nil, err
	}
	report := ResolveReport{ObservedAt: v.At, Resolved: []string{}, Targets: []ResolveTarget{}, Findings: []ResolveFinding{}, Notes: []string{}}
	s := req.Spec
	report.TranslationChecked = s.Needs.Translate != ""
	if err := s.FoldAdvanced(req.RequirementReasons); err != nil {
		report.Findings = append(report.Findings, ResolveFinding{Field: "advanced", Side: "submitter", Problem: err.Error(), Fix: "correct the advanced section"})
		return report, nil
	}
	if req.SourceUnverified {
		report.Notes = append(report.Notes, "source not verified locally; the frozen source is checked at submission")
	}
	for _, in := range req.UnstagedInputs {
		report.Findings = append(report.Findings, ResolveFinding{Field: "inputs." + in, Side: "submitter", Problem: "input is not readable here", Fix: "create the file or correct its path"})
	}
	if len(s.Reference) != 0 {
		report.ReferenceChecked = true
		report.TrialKeys = v.ToolChecks != nil
	}
	// Never offer a target or issue trial keys for choices admission refuses.
	start := len(report.Findings)
	checks := []error{s.ValidateSubmissionKey(), s.NormalizeClass(), s.ValidateSubmissionPriority(), v.Policy.ValidateTranslation(s)}
	// Coverage probes may ask about resources alone. An actual command
	// can also be checked against admission's execution and file rules.
	if s.Pipeline == nil && (s.Run.Command != nil || s.Execution != nil || s.Extension != "" || s.ExtensionDigest != "") {
		s.FoldDiagnostics()
		checks = append(checks, s.ValidateJob())
	} else {
		checks = append(checks, s.ValidateReferences(), s.ValidateRecovery())
	}
	for _, err := range checks {
		if err != nil {
			report.Findings = append(report.Findings, finding(err))
		}
	}
	if len(report.Findings) > start {
		return report, nil
	}
	if s.Pipeline != nil {
		report.stages(&s, v)
	} else {
		report.placements(s, req.Recipe, v)
	}
	return report, nil
}

func (report *ResolveReport) placements(s contract.Spec, recipe *contract.Extension, v contract.View) {
	x := extensionFor(s, recipe, v)
	variants, err := previewVariants(s, x)
	if err != nil {
		report.Findings = append(report.Findings, finding(err))
	} else if err := s.ValidateResumeCompatibility(variants); err != nil {
		report.Findings = append(report.Findings, finding(err))
		return
	}
	job := previewJob(s, x, &v)
	report.ToolHintsChecked = len(s.ToolHints) != 0
	pendingHints := map[string][]string{}
	var preferred bool
	var macTools []string
	var parity *contract.Hold
	if job.ResidentStage {
		variants = contract.ResidentVariants(variants)
	}
	// Saved grant indexes matter in the queue only. A CPU placeholder
	// must not hide the missing accelerator implementation in a preview.
	if slices.ContainsFunc(variants, func(v contract.Variant) bool { return !v.PlatformConflict }) {
		variants = slices.DeleteFunc(variants, func(v contract.Variant) bool { return v.PlatformConflict })
	}
	// Plain variants share one lock. Explain an unavoidable private install
	// once, without echoing the submitter's package sources or credentials.
	if job.Ephemeral && len(variants) != 0 && variants[0].Extension == "" {
		r := variants[0].Environment
		if r != nil && r.ImageKey == "" && !r.PublicPackages && len(r.Files["requirements.txt"]) != 0 {
			if why := publicWheelFinding(*r); why != "" {
				report.Notes = append(report.Notes, "Each attempt installs privately because "+why+". To prepare before a grant on workers with isolated builds, specify the Python version and pin every package with a SHA-256 hash.")
			}
		}
	}
	job.Work = s.SiblingRecipe()
	if v.Estimator != nil {
		job.MemoryWork = s.MemoryRecipe()
	}
	if report.ReferenceChecked {
		job.Inputs = contract.InputKeys(s.Files, s.SharedInputs, s.ModelSnapshots)
		job.PriceInputs = len(job.Inputs) > 0
	}
	for _, m := range v.Machines {
		listed := false
		var cached map[string]bool
		if job.PriceInputs && !job.Ephemeral {
			cached = m.TransferHints()
		}
		input := job.EstimateInput(cached)
		for _, vt := range variants {
			if !offers(m, vt.Target) {
				continue
			}
			var estimate contract.Estimate
			if v.Estimator != nil {
				estimate = v.Estimator.Estimate(input, vt.ForInventory(m.Inventory), m)
			}
			if report.ReferenceChecked {
				report.compare(&s, job, m, vt, v, estimate)
				listed = true
				continue
			}
			ok, why, hold := admission(m, vt, job, &v)
			if hold != nil {
				parity = hold
			}
			t := concrete(vt.Target, m)
			target := ResolveTarget{Machine: m.ID, Target: t, Freshness: freshness(m), Eligible: ok, Reason: why}
			if ok {
				target.ResourceWait = pour.ResourceWait(&v, m, job, vt, estimate)
				if len(vt.ToolHints) != 0 && m.Fresh {
					lane, _ := m.Inventory.Lane(vt.Target)
					mac := vt.MacToolHints()
					for _, tool := range vt.ToolHints {
						if !slices.Contains(lane.Tools, tool) && !slices.Contains(lane.ToolsAsked, tool) {
							pendingHints[m.ID] = append(pendingHints[m.ID], tool)
						}
					}
					switch {
					case vt.HasToolHints(m.Inventory):
						preferred, target.ToolPreference = true, "matched"
					case slices.ContainsFunc(vt.ToolHints, func(tool string) bool {
						return slices.Contains(lane.ToolsAsked, tool) && !slices.Contains(lane.Tools, tool)
					}):
						target.ToolPreference = "missing"
					default:
						target.ToolPreference = "unchecked"
					}
					if lane.HasMacTools(mac) {
						if blocked, pending := job.Never(&vt, &m, false); blocked == "" && pending == "" {
							macTools, target.ToolPreference = mac, "required"
						}
					}
				}
			}
			if ok && s.ExclusiveDevice && len(s.ExtensionCheck) != 0 && s.Needs.GPU != nil && len(s.Needs.GPU.Devices) == 1 {
				for _, d := range m.Inventory.Devices {
					if d.ID == s.Needs.GPU.Devices[0] {
						target.DeviceIdentity = d.Identity
					}
				}
			}
			report.Targets = append(report.Targets, target)
			listed = true
			if ok {
				report.Resolved = append(report.Resolved, m.ID+" "+t.OS+"/"+t.Arch+"/"+t.Platform)
			}
		}
		if !listed && len(variants) > 0 {
			// Name the missing build on the worker's actual execution
			// lane. Several packaged architectures may request one backend.
			seen := make(map[contract.ExecutionTarget]bool)
			for _, lane := range m.Inventory.ExecutionLanes() {
				k := lane.Kind
				for _, variant := range variants {
					t := contract.ExecutionTarget{OS: k.OS, Arch: k.Arch, Platform: variant.Target.Platform}
					if seen[t] {
						continue
					}
					seen[t] = true
					fix := "provide a native build for " + t.Platform
					if !slices.Contains(k.Platforms, t.Platform) {
						fix = "this system lacks " + t.Platform + ", check the required platform and native build"
					} else if s.Environment.LockFile != "" {
						fix += " and check the environment lock"
					}
					report.Targets = append(report.Targets, ResolveTarget{Machine: m.ID, Target: t, Freshness: freshness(m),
						Reason: fmt.Sprintf("no variant for %s/%s (%s), %s", k.OS, k.Arch, strings.Join(k.Platforms, ", "), fix)})
				}
			}
		}
	}
	if len(macTools) != 0 {
		report.Resolved = report.Resolved[:0]
		for i := range report.Targets {
			t := &report.Targets[i]
			if t.ToolPreference == "required" {
				report.Resolved = append(report.Resolved, t.Machine+" "+t.Target.OS+"/"+t.Target.Arch+"/"+t.Target.Platform)
			} else if t.Eligible {
				t.Eligible, t.Reason = false, "needs a Mac with "+strings.Join(macTools, ", ")
			}
		}
	} else if report.ToolHintsChecked && !preferred {
		report.ToolHintsPending = len(pendingHints) > 0
		for machine, tools := range pendingHints {
			if v.ToolChecks != nil {
				v.ToolChecks[machine] = append(v.ToolChecks[machine], tools...)
			}
		}
		if !report.ToolHintsPending && slices.ContainsFunc(report.Targets, func(t ResolveTarget) bool { return t.ToolPreference == "missing" }) {
			report.Notes = append(report.Notes, "No available worker has all inferred tools ("+strings.Join(s.ToolHints, ", ")+"), so usual placement applies.")
		}
	}
	if report.TrialKeys {
		// Another implementation can complete between submission and
		// retry. Reuse the original key while this exact trial is live.
		pending := make(map[string]string)
		for i := range v.Jobs {
			j := &v.Jobs[i]
			if trial := j.Spec.Trial; trial != nil && !j.State.Terminal() && j.Spec.Project == s.Project {
				if old := pending[trial.Scope]; old == "" || trial.Revision < old {
					pending[trial.Scope] = trial.Revision
				}
			}
		}
		for i := range report.Targets {
			t := &report.Targets[i]
			if t.Scope != "" && pending[t.Scope] != "" {
				t.Revision = pending[t.Scope]
			}
		}
	}
	if len(report.Resolved) == 0 {
		if parity != nil {
			report.Hold = parity
			return
		}
		report.Hold = &contract.Hold{Kind: contract.ReasonCantRunAnywhere, Owner: contract.OwnerYou, Reason: "no machine in the fleet can run this spec now",
			Clears: "a machine with a fitting variant joins, or the spec is relaxed", Next: "read targets[].reason; add a variant or relax a requirement"}
		for _, tool := range s.Needs.Tools {
			if fleetLacksTool(v.Machines, tool) {
				report.Notes = append(report.Notes, "No available worker has "+tool+".")
			}
		}
	}
}

// An unprobed online lane may still have the tool. Keep the normal per-route
// advice until inventory confirms an absence.
func fleetLacksTool(machines []contract.MachineView, tool string) bool {
	checked := false
	for _, machine := range machines {
		if !machine.Fresh || machine.Off != "" || machine.Silent {
			continue
		}
		for _, lane := range machine.Inventory.ExecutionLanes() {
			if lane.ToolProbeFailed || slices.Contains(lane.Tools, tool) || !slices.Contains(lane.ToolsAsked, tool) {
				return false
			}
			checked = true
		}
	}
	return checked
}

// No worker runs the pipeline parent. A different worker may be needed for
// each stage, and one missing stage blocks the whole pipeline.
func (report *ResolveReport) stages(parent *contract.Spec, view contract.View) {
	pipeline, _, err := parent.PreparePipeline()
	if err != nil {
		report.Findings = append(report.Findings, finding(err))
		return
	}
	for i, stage := range pipeline.Stages {
		field := fmt.Sprintf("pipeline.stages[%d].job", i)
		var r ResolveReport
		r.placements(stage.Job, nil, view)
		for _, t := range r.Targets {
			t.Stage = stage.Name
			report.Targets = append(report.Targets, t)
		}
		for _, f := range r.Findings {
			f.Field = field + "." + f.Field
			report.Findings = append(report.Findings, f)
		}
		for _, note := range r.Notes {
			report.Notes = append(report.Notes, stage.Name+": "+note)
		}
		if len(r.Resolved) == 0 && len(r.Findings) == 0 {
			f := ResolveFinding{Field: field, Side: "worker",
				Problem: "no eligible worker for stage " + stage.Name, Fix: "check the stage's targets and worker requirements"}
			if r.Hold != nil && r.Hold.Kind == contract.ReasonParityRequired {
				f.Side, f.Problem, f.Fix = "submitter", stage.Name+": "+r.Hold.Detail, r.Hold.Next
			}
			report.Findings = append(report.Findings, f)
		}
		report.Resolved = append(report.Resolved, r.Resolved...)
	}
	if len(report.Findings) != 0 {
		report.Resolved = []string{}
	}
}

func (report *ResolveReport) compare(s *contract.Spec, job contract.JobView, m contract.MachineView, vt contract.Variant, view contract.View, estimate contract.Estimate) {
	t := concrete(vt.Target, m)
	for _, devices := range comparisonTargets(m, vt, job, estimate) {
		job := job
		selected := m
		if len(devices) == 1 {
			job.PinDevice = devices[0]
		} else if len(devices) > 1 {
			selected.Inventory.Devices = slices.DeleteFunc(slices.Clone(m.Inventory.Devices), func(d contract.Device) bool {
				return !slices.Contains(devices, d.ID)
			})
		}
		ok, why, _ := admission(selected, vt, job, &view)
		// The initial worker check-in need not wait for the image probe.
		// Qualification must wait, or it can execute an extra trial for
		// a temporary fallback before the image becomes available.
		if ok && m.Fresh && view.ToolChecks != nil && vt.Environment != nil && vt.Environment.ImageKey != "" {
			inv := m.Inventory
			if inv.IsolatedEnvironmentBuilds == contract.IsolatedBuildProbePending ||
				inv.IsolatedEnvironmentBuilds == contract.IsolatedViewsPending && inv.WheelImageProbePending {
				if _, waiting := view.ToolChecks[m.ID]; !waiting {
					view.ToolChecks[m.ID] = nil
				}
				ok, why = false, "waiting for the worker's environment probe, retry after its next check-in"
			}
		}
		// A trial can fail before producing a comparison. Key even the
		// first attempt by the selected tools and environment, so repairs
		// don't recover a failed job from the previous implementation.
		target := ResolveTarget{Machine: m.ID, Target: t, Devices: devices, Freshness: freshness(m),
			Eligible: ok, Reason: why, Comparison: "unverified"}
		evidence := estimate.Comparisons.For(devices)
		var prior contract.Comparison
		if evidence.Fingerprint == "" {
			prior = previousTrial(estimate.Superseded, vt, devices)
		}
		current := m.Inventory.ComparisonFingerprint(vt)
		target.Revision = prior.TrialRevision(current)
		if report.TrialKeys && current != "" && evidence.Fingerprint == "" {
			data, _ := json.Marshal([]any{s.SubmissionKey, job.Work, m.ID, t, devices, current})
			target.Scope = fmt.Sprintf("%x", sha256.Sum256(data))
		}
		if evidence.Matched {
			target.Comparison = "matched"
			current := estimate.OnDevices(devices)
			if cost := current.T(0); cost != contract.Unknown {
				seconds := cost.Seconds()
				target.ReadyCost = &seconds
			} else if ok {
				if current.Setup == contract.Unknown {
					target.Reason += ", setup cost unknown for current inputs and environment"
				} else {
					target.Reason += ", no measured run time"
				}
			}
		} else if evidence.Fingerprint != "" {
			target.Comparison = "mismatch"
		}
		// StaticFit sees hardware only. Check the exact card group's
		// comparison here, after selecting it from the measured routes.
		if why := evidence.Blocker(s.VerifiedOnly); why != "" && ok {
			target.Eligible, target.Reason = false, why
		}
		if target.Eligible {
			job.VerifiedOnly = s.VerifiedOnly
			target.ResourceWait = pour.ResourceWait(&view, selected, job, vt, estimate)
			report.Resolved = append(report.Resolved, m.ID+" "+t.OS+"/"+t.Arch+"/"+t.Platform)
		}
		report.Targets = append(report.Targets, target)
	}
}

func previousTrial(stale contract.Comparisons, v contract.Variant, devices []string) contract.Comparison {
	if v.Cards == 0 || len(devices) != 0 {
		return stale.For(devices)
	}
	// A shard trial has no device pin at submission. Its receipt names
	// the actual group, which may be different when it runs again.
	for i := len(stale) - 1; i >= 0; i-- {
		if len(stale[i].Devices) > 1 {
			return stale[i]
		}
	}
	return contract.Comparison{}
}

// A trial can name a single card. The planner chooses a shard set. Show
// only measured groups of the current width, or the untested route.
func comparisonTargets(m contract.MachineView, v contract.Variant, j contract.JobView, e contract.Estimate) [][]string {
	if v.Cards == 0 {
		return [][]string{nil}
	}
	lane, _ := m.Inventory.Lane(v.Target)
	var devices [][]string
	var capacities []uint64
	for _, d := range m.Inventory.Devices {
		if lane.DeviceFor(v, d, j.PinDevice) {
			devices = append(devices, []string{d.ID})
			capacities = append(capacities, d.MemoryBytes)
		}
	}
	_, declared := v.DeclaredMemory(lane.Kind.MemoryLayout)
	width, _ := contract.DeviceWidth(capacities, max(declared, e.PeakCard, v.MinDeviceBytes), v.Shardable)
	if width == 1 {
		return devices
	}
	var sets [][]string
	for _, c := range e.Comparisons {
		if len(c.Devices) == width && width > 1 {
			sets = append(sets, c.Devices)
		}
	}
	if len(sets) == 0 {
		return [][]string{nil}
	}
	return sets
}

func finding(err error) ResolveFinding {
	f := ResolveFinding{Field: "spec", Side: "submitter", Problem: err.Error(), Fix: "correct the spec"}
	var api *contract.APIError
	if errors.As(err, &api) {
		f.Field = cmp.Or(api.Field, f.Field)
		if api.Code == contract.CodeSubmissionInvalid {
			f.Field = "submission_key"
		}
		f.Problem = api.Code + ": " + api.Message
	}
	return f
}

// extensionFor is the extension a spec names: the request's own recipe
// (checked as registration would), else the registered one by digest or
// name@version.
func extensionFor(s contract.Spec, recipe *contract.Extension, v contract.View) *contract.Extension {
	if recipe != nil {
		if len(recipe.Files) == 0 {
			// The client can strip source files for preview. Apply the same
			// rule as registration even when it omitted the derived flag.
			x := *recipe
			x.ProductionParityRequired = x.ProductionParityRequired || len(x.Variants) > 1
			return &x
		}
		if x, err := Register(*recipe); err == nil {
			return &x
		}
		return recipe
	}
	if s.Extension == "" && s.ExtensionDigest == "" {
		return nil
	}
	for i, x := range v.Extensions {
		if x.Digest == s.ExtensionDigest || s.ExtensionDigest == "" && x.Name+"@"+x.Version == s.Extension {
			return &v.Extensions[i]
		}
	}
	return nil
}

func freshness(m contract.MachineView) string {
	switch {
	case m.Fresh:
		return "fresh"
	case m.Silent:
		return "silent"
	}
	return "stale"
}

// offers: the machine is of the target's OS and architecture and has its
// platform (every machine has cpu).
func offers(m contract.MachineView, t contract.ExecutionTarget) bool {
	_, ok := m.Inventory.Lane(t)
	return ok
}

// concrete fills a wildcard target from the machine.
func concrete(t contract.ExecutionTarget, m contract.MachineView) contract.ExecutionTarget {
	return t.On(m.Inventory.KindFor(t))
}

// Build the input map once per preview, outside the machine and variant loops.
func previewJob(s contract.Spec, x *contract.Extension, view *contract.View) contract.JobView {
	j := adviceJob(s)
	j.Project, j.Class, j.Priority = s.Project, s.EffectiveClass(), s.JobPriority
	if !j.Recheck && x.NeedsProductionParity(j.Class) && view.ApprovedKinds != nil {
		j.ParityKinds = view.ApprovedKinds(j.Project, "extension:"+x.Name)
	}
	j.ResidentStage = s.AuthoringOrigin == "pipeline_replica"
	j.Extension, j.PlacementCost = s.Extension, s.PlacementCost
	j.RAMLimit = s.ColdRAMLimit()
	j.Ephemeral = s.WorkerData == contract.WorkerDataEphemeral
	j.SetupDisk = &contract.SetupDisk{}
	j.PrivateDisk = s.StagingDisk(nil, nil, j.SetupDisk)
	return j
}

// admission explains policy exclusions in the live reports. JobPortability
// measures coverage only within the project's permitted fleet.
func admission(m contract.MachineView, v contract.Variant, j contract.JobView, view *contract.View) (bool, string, *contract.Hold) {
	if why := view.Policy.MachineRestriction(j.Project, j.Class, m.ID); why != "" {
		return false, why, nil
	}
	ok, why, _ := fits(m, v, j, view.Policy, view.ToolChecks)
	if ok && j.ParityKinds != nil {
		target := concrete(v.Target, m)
		if !target.ApprovedBy(j.ParityKinds) {
			block := pour.ParityRequired(m.ID, target)
			return false, block.Detail, block.Hold()
		}
	}
	return ok, why, nil
}

// fits uses submission's hardware rules, then checks live availability
// and the tools already verified by this worker.
func fits(m contract.MachineView, v contract.Variant, j contract.JobView, p contract.Policy, checks map[string][]string) (ok bool, why string, missing []string) {
	// Only usable cards count toward a live route. The view shares the
	// queue's inventory, so never filter its backing slice in place.
	unavailable := func(d contract.Device) bool {
		return d.Fault != "" || m.DevicesOff[d.ID] != "" || p.DeviceHeld(m.ID, d, &j, &v) || j.FailedDevice(v, m.Ready, d.ID)
	}
	if v.Cards > 0 && slices.ContainsFunc(m.Inventory.Devices, unavailable) {
		m.Inventory.Devices = slices.DeleteFunc(slices.Clone(m.Inventory.Devices), unavailable)
	}
	if _, why := pour.StaticFit(&j, &v, &m); why != "" {
		return false, why, nil
	}
	switch {
	case m.Off != "":
		return false, "machine is off: " + m.Off, nil
	case m.Silent:
		return false, "machine missed its check-ins", nil
	}
	lane, _ := m.Inventory.Lane(v.Target)
	var unchecked []string
	for _, tool := range v.Tools {
		if slices.Contains(lane.Tools, tool) {
			continue
		}
		if !lane.ToolProbeFailed && slices.Contains(lane.ToolsAsked, tool) {
			missing = append(missing, tool)
			continue
		}
		unchecked = append(unchecked, tool)
	}
	if len(missing) > 0 {
		return false, missing[0] + " missing from this execution target's PATH", missing
	}
	if len(unchecked) > 0 {
		if checks != nil && v.CompareTools && m.Fresh {
			checks[m.ID] = append(checks[m.ID], unchecked...)
			return false, "waiting for the worker to verify " + strings.Join(unchecked, ", ") + ", repeat qualification after its next inventory report", nil
		}
		return true, "eligible; tools verified after submission: " + strings.Join(unchecked, ", "), nil
	}
	if why := m.Inventory.ToolBlocker(v); why != "" {
		return false, why, nil
	}
	return true, "eligible", nil
}

func gbOf(b uint64) float64 { return float64(b) / (1 << 30) }

func outsideAllowList(s contract.Spec, machine string) bool {
	return len(s.AllowedMachines) > 0 && !slices.Contains(s.AllowedMachines, machine)
}

// JobPortability is the small coverage summary in submit and job status.
// It uses resolve's static eligibility checks. Only the planner's observation
// of an authoring opportunity can add the idle marker.
func JobPortability(j contract.Job, variants []contract.Variant, x *contract.Extension, view contract.View) *contract.JobPortability {
	s := j.Spec
	if len(view.Machines) == 0 || len(s.Run.Command) == 0 && s.Execution == nil && s.Extension == "" && s.ExtensionDigest == "" {
		return nil
	}
	if len(variants) == 0 {
		variants, _ = Variants(s, x)
		if len(variants) == 0 {
			return nil
		}
	}
	// Try the submitted variants without the machine or device selectors.
	// A target selector is applied at compilation, so remove it there too.
	unpinned := s
	unpinned.AllowedMachines, unpinned.ExcludedMachines = nil, nil
	unpinned.RequirementReasons = nil
	var unfiltered []contract.Variant
	if len(s.Targets) > 0 {
		unpinned.Targets = nil
		unfiltered, _ = previewVariants(unpinned, x)
	}
	report := &contract.JobPortability{Blocked: []contract.PortabilityBlock{}}
	job := adviceJob(s)
	missing := make(map[string]bool)
	for _, m := range view.Machines {
		if view.Policy.MachineRestriction(s.Project, s.EffectiveClass(), m.ID) != "" {
			continue
		}
		report.FleetMachines++
		// Count registered coverage independently of whether the worker is
		// online at this instant.
		available := m.Fresh && m.Off == "" && !m.Silent
		m.Off, m.Silent = "", false
		if slices.ContainsFunc(variants, func(v contract.Variant) bool {
			ok, _, tools := fits(m, v, job, view.Policy, nil)
			if available && s.EffectiveClass() != "production" {
				for _, tool := range tools {
					missing[tool] = true
				}
			}
			return ok
		}) {
			report.EligibleMachines++
			continue
		}
		if block := portabilityBlock(view.Policy, m, s, unpinned, variants, unfiltered); block != nil {
			block.Idle = available && hasIdleOpportunity(j, m.ID, view.Plan)
			report.Blocked = append(report.Blocked, *block)
		}
	}
	if report.EligibleMachines == 0 {
		report.MissingTools = slices.Sorted(maps.Keys(missing))
	}
	if len(report.Blocked) == 0 && len(report.MissingTools) == 0 {
		return nil
	}
	slices.SortFunc(report.Blocked, func(a, b contract.PortabilityBlock) int { return cmp.Compare(a.Machine, b.Machine) })
	return report
}

func fittingTargets(p contract.Policy, m contract.MachineView, variants []contract.Variant, s contract.Spec) []contract.ExecutionTarget {
	var targets []contract.ExecutionTarget
	for _, v := range variants {
		if ok, _, _ := fits(m, v, adviceJob(s), p, nil); ok {
			targets = append(targets, concrete(v.Target, m))
		}
	}
	return sortedTargets(targets)
}

func portabilityBlock(p contract.Policy, m contract.MachineView, s, unpinned contract.Spec, variants, unfiltered []contract.Variant) *contract.PortabilityBlock {
	block := &contract.PortabilityBlock{Machine: m.ID, Cause: contract.CapacityPin}
	add := func(field string) {
		block.Placement = append(block.Placement, contract.PortabilityPlacement{Field: field, Unreasoned: !s.HasPlacementReason(field)})
	}
	if outsideAllowList(s, m.ID) {
		add("allowed_machines")
	}
	if slices.Contains(s.ExcludedMachines, m.ID) {
		add("excluded_machines")
	}
	// Keep the device pin when checking what removing the machine lists
	// alone would allow.
	machineRelaxed := unpinned
	machineRelaxed.RequirementReasons = s.RequirementReasons
	targets := fittingTargets(p, m, variants, machineRelaxed)
	if len(targets) == 0 {
		targets = fittingTargets(p, m, variants, unpinned)
		if len(targets) > 0 {
			add("device")
		}
	}
	if len(targets) == 0 {
		targets = fittingTargets(p, m, unfiltered, machineRelaxed)
		if len(targets) > 0 {
			add("targets")
		} else if targets = fittingTargets(p, m, unfiltered, unpinned); len(targets) > 0 {
			add("targets")
			add("device")
		}
	}
	if len(targets) > 0 {
		block.Targets = targets
		return block
	}
	if slices.ContainsFunc(variants, func(v contract.Variant) bool {
		return offers(m, v.Target) && v.EnvironmentBlocker(concrete(v.Target, m)) == ""
	}) {
		return nil // an existing variant is vetoed by another requirement
	}
	for _, lane := range m.Inventory.ExecutionLanes() {
		if !slices.ContainsFunc(variants, lane.Allows) {
			continue
		}
		for _, platform := range lane.Kind.Platforms {
			targets = append(targets, contract.ExecutionTarget{OS: lane.Kind.OS, Arch: lane.Kind.Arch, Platform: platform})
		}
	}
	if len(targets) == 0 {
		return nil
	}
	block.Cause, block.Targets = contract.CapacityVariant, sortedTargets(targets)
	return block
}

func sortedTargets(targets []contract.ExecutionTarget) []contract.ExecutionTarget {
	slices.SortFunc(targets, func(a, b contract.ExecutionTarget) int {
		return cmp.Or(cmp.Compare(a.OS, b.OS), cmp.Compare(a.Arch, b.Arch), cmp.Compare(a.Platform, b.Platform))
	})
	return slices.Compact(targets)
}

func hasIdleOpportunity(j contract.Job, machine string, plan contract.Plan) bool {
	if j.State != contract.StateQueued {
		return false
	}
	for _, slot := range plan.Idle {
		if slot.Machine != machine || !slot.Opportunity {
			continue
		}
		for _, a := range plan.Capacity {
			if a.Machine == machine && slices.Contains(a.Slots, slot.Slot) &&
				(a.Job == j.ID || j.FanOut != nil && slices.Contains(j.FanOut.Children, a.Job)) {
				return true
			}
		}
	}
	return false
}

// ---- Portability ---------------------------------------------------------

type portabilityRequest struct {
	Coverage           bool                `json:"coverage,omitempty"`
	SourceUnverified   bool                `json:"source_unverified,omitempty"`
	Project            string              `json:"project,omitempty"`
	Extension          string              `json:"extension,omitempty"`
	Recipe             *contract.Extension `json:"recipe,omitempty"`
	Spec               *contract.Spec      `json:"spec,omitempty"`
	RequirementReasons map[string]string   `json:"requirement_reasons,omitempty"`
}

// PortabilityReport is the /api/portability body.
type PortabilityReport struct {
	ParityChecked bool                       `json:"parity_checked,omitempty"`
	FleetTargets  []contract.ExecutionTarget `json:"fleet_targets,omitempty"`
	ObservedAt    time.Time                  `json:"observed_at"`
	Inventory     string                     `json:"inventory"`
	Requirements  []PortabilityRequirement   `json:"requirements"`
	Targets       []PortabilityTarget        `json:"targets"`
	Notes         []string                   `json:"notes"`
}

type PortabilityRequirement struct {
	Constraint   string `json:"constraint"`
	ReasonSource string `json:"reason_source"`
	Reason       string `json:"reason"` // the reason's category; authored prose stays in the source
}

type PortabilityTarget struct {
	NativeCheck  string                   `json:"native_check,omitempty"`
	Parity       string                   `json:"parity,omitempty"`
	Target       contract.ExecutionTarget `json:"target"`
	Observed     bool                     `json:"observed"`
	Declared     bool                     `json:"declared"`
	Runtime      string                   `json:"runtime"`
	Needs        *PortabilityResources    `json:"needs,omitempty"`
	Environments []PortabilityEnvironment `json:"environments"`
	Hosts        []PortabilityHost        `json:"hosts"`
	Actions      []string                 `json:"actions"`
}

type PortabilityResources struct {
	CPUCores        int     `json:"cpu_cores"`
	MemoryGB        float64 `json:"memory_gb"`
	HostMemoryGB    float64 `json:"host_memory_gb"`
	AutomaticMemory bool    `json:"automatic_memory"`
}

type PortabilityEnvironment struct {
	Name         string `json:"name"`
	Backend      string `json:"backend"`
	Key          string `json:"key,omitempty"`
	Inputs       string `json:"inputs"`
	LockCoverage string `json:"lock_coverage"`
}

// PortabilityHost names a host by an opaque ordinal, never its identity.
type PortabilityHost struct {
	Parity                  string                    `json:"parity,omitempty"`
	DeviceChecks            map[string]string         `json:"device_checks,omitempty"`
	Target                  *contract.ExecutionTarget `json:"target,omitempty"`
	Host                    string                    `json:"host"`
	LastSeen                time.Time                 `json:"last_seen"`
	Freshness               string                    `json:"freshness"`
	LogicalCPUs             int                       `json:"logical_cpus"`
	FreeCPUCores            int                       `json:"free_cpu_cores"`
	AcceleratorMemoryGB     float64                   `json:"accelerator_memory_gb"`
	FreeAcceleratorMemoryGB float64                   `json:"free_accelerator_memory_gb"`
	Prepared                string                    `json:"prepared"`
	Builds                  map[string]string         `json:"builds"`
	Qualification           string                    `json:"qualification"`
	Admission               string                    `json:"admission"`
}

// Portability says, per machine kind, whether a spec or extension runs
// there, what each host still has to prepare, and the next action.
func Portability(_ context.Context, body []byte, v contract.View) (any, error) {
	var req portabilityRequest
	if err := decode(body, &req); err != nil {
		return nil, err
	}
	report := PortabilityReport{ObservedAt: v.At, Inventory: fmt.Sprintf("%d machines", len(v.Machines)), Requirements: []PortabilityRequirement{}, Targets: []PortabilityTarget{}, Notes: []string{}}
	if req.Coverage {
		for _, m := range v.Machines {
			for _, lane := range m.Inventory.ExecutionLanes() {
				for _, p := range lane.Kind.Platforms {
					report.FleetTargets = append(report.FleetTargets, contract.ExecutionTarget{OS: lane.Kind.OS, Arch: lane.Kind.Arch, Platform: p})
				}
			}
		}
		report.FleetTargets = sortedTargets(report.FleetTargets)
	}
	var s contract.Spec
	if req.Spec != nil {
		s = *req.Spec
	} else {
		s.Extension, s.Project = req.Extension, req.Project
	}
	if err := s.FoldAdvanced(req.RequirementReasons); err != nil {
		return nil, &contract.APIError{Status: 400, Code: "job_placement_invalid", Message: err.Error()}
	}
	reasons := maps.Clone(s.RequirementReasons)
	if reasons == nil {
		reasons = map[string]string{}
	}
	maps.Copy(reasons, req.RequirementReasons)
	for _, k := range slices.Sorted(maps.Keys(reasons)) {
		category, _, _ := strings.Cut(reasons[k], ":")
		report.Requirements = append(report.Requirements, PortabilityRequirement{Constraint: k, ReasonSource: "spec", Reason: strings.TrimSpace(category)})
	}
	x := extensionFor(s, req.Recipe, v)
	if (s.Extension != "" || req.Recipe != nil) && x == nil {
		return nil, &contract.APIError{Status: 404, Code: "extension_unknown", Message: "extension " + s.Extension + " is not registered"}
	}
	variants, err := previewVariants(s, x)
	if err != nil {
		return nil, err
	}
	if req.SourceUnverified {
		report.Notes = append(report.Notes, "source not verified locally; the frozen source is checked at submission")
	}
	job := previewJob(s, x, &v)
	var rebuilt []string
	for _, vt := range variants {
		if vt.Form != nil {
			rebuilt = append(rebuilt, vt.Target.Platform)
			continue // not something the author declares, checks or approves
		}
		pt := PortabilityTarget{Target: vt.Target, Declared: vt.Target.OS != "" || len(s.Targets) > 0, Runtime: "native", Environments: []PortabilityEnvironment{}, Hosts: []PortabilityHost{}, Actions: []string{}}
		if x != nil && x.ProductionParityRequired {
			pt.Parity = "production needs approval for this machine kind (myce parity add)"
		}
		n := s.Needs
		pt.Needs = &PortabilityResources{CPUCores: vt.CPUCores, MemoryGB: gbOf(vt.FirstRunDevice), HostMemoryGB: gbOf(vt.FirstRunHost), AutomaticMemory: n.Memory == "auto"}
		var hasCheck bool
		if req.Coverage && x != nil {
			variant, _ := variantFor(x, vt.Target)
			hasCheck = len(variant.Check) > 0
		}
		recipes := portabilityRecipes(vt)
		for _, r := range recipes {
			pt.Environments = append(pt.Environments, PortabilityEnvironment{Name: r.Environment, Backend: backend(r.Backend), Key: r.Key, Inputs: "bundled", LockCoverage: "exact lock"})
		}
		for i, m := range v.Machines {
			if !offers(m, vt.Target) {
				continue
			}
			ok, why, _ := admission(m, vt, job, &v)
			pt.Observed = true
			h := PortabilityHost{Host: fmt.Sprintf("host-%d", i+1), LastSeen: m.Sample.At, Freshness: freshness(m), LogicalCPUs: m.Inventory.LogicalCPUs,
				FreeCPUCores: int(m.Sample.FreeCPUs), Builds: map[string]string{}, Prepared: "nothing to prepare", Qualification: "not needed", Admission: why}
			if req.Coverage {
				target := concrete(vt.Target, m)
				h.Target = &target
			}
			for _, d := range m.Inventory.Devices {
				if d.Platform == vt.Target.Platform {
					h.AcceleratorMemoryGB += gbOf(d.MemoryBytes)
				}
			}
			for _, p := range m.Sample.Pools {
				if p.Name != "ram" && slices.ContainsFunc(m.Inventory.Devices, func(d contract.Device) bool { return d.ID == p.Name && d.Platform == vt.Target.Platform }) {
					h.FreeAcceleratorMemoryGB += gbOf(p.FreeBytes)
				}
			}
			// Keep report keys stable across hosts while checking each
			// worker's selected image, including sidecar environments.
			if len(recipes) > 0 {
				h.Prepared = "ready"
				chosen := vt.ForInventory(m.Inventory)
				for i, selected := range portabilityRecipes(chosen) {
					key := recipes[i].Key
					switch {
					case !chosen.ReusesRecipe(&selected, job.Ephemeral, &m):
						h.Builds[key] = "attempt"
						h.Prepared = "prepares each attempt"
					case slices.Contains(m.Ready, selected.Key):
						h.Builds[key] = "ready"
					default:
						h.Builds[key] = "absent"
						if h.Prepared == "ready" {
							h.Prepared = "builds on first use"
						}
					}
				}
			}
			if req.Coverage && vt.Extension != "" && vt.Cards == 1 {
				// A host-wide cache hit cannot attest to a particular card.
				h.DeviceChecks = deviceChecks(m, vt, s, v.Policy)
				h.Qualification = "see device checks"
			} else if req.Coverage && x != nil && !hasCheck {
				h.Qualification = "no check defined"
			} else if vt.Extension != "" {
				h.Qualification = "checks on first use"
				if slices.Contains(m.Ready, contract.FailedKey(vt)) {
					h.Qualification = "failed"
				} else if slices.Contains(m.Ready, contract.ReadyKey(vt)) {
					h.Qualification = "qualified"
				}
			}
			if !ok {
				h.Admission = "refused: " + why
			}
			pt.Hosts = append(pt.Hosts, h)
		}
		if req.Coverage && x != nil {
			if !hasCheck {
				pt.NativeCheck = vt.Target.Platform + ": add a native check to the extension variant"
			} else if needsNativeCheck(pt.Hosts) {
				if req.Recipe != nil {
					pt.NativeCheck = vt.Target.Platform + ": run the entry on native hardware with synthetic inputs to register and check this recipe"
				} else {
					device := ""
					if vt.Cards > 0 {
						device = " --device DEVICE"
					}
					pt.NativeCheck = fmt.Sprintf("myce extension check --host HOST --gpu %s%s --digest %s --key NEW_ID %s@%s", vt.Target.Platform, device, x.Digest, x.Name, x.Version)
				}
			}
		}
		if !pt.Observed {
			pt.Actions = append(pt.Actions, "no machine of this kind is in the fleet; join one or run another variant")
		} else if !slices.ContainsFunc(pt.Hosts, func(h PortabilityHost) bool { return !strings.HasPrefix(h.Admission, "refused") }) {
			pt.Actions = append(pt.Actions, "every machine of this kind refuses it now; read hosts[].admission")
		}
		report.Targets = append(report.Targets, pt)
	}
	if len(rebuilt) > 0 {
		report.Notes = append(report.Notes, "may also run rebuilt for "+strings.Join(rebuilt, " and ")+", once a trial there shows the same result")
	}
	if x != nil && v.ApprovedKinds != nil && (req.Coverage || x.ProductionParityRequired) {
		work := "extension:" + x.Name
		kinds := job.ParityKinds
		if kinds == nil {
			kinds = v.ApprovedKinds(s.Project, work)
		}
		report.ShowParity(s.Project, work, kinds)
	}
	return report, nil
}

var plainProjectArg = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

// ShowParity handles wildcard variants on several concrete kinds. Approval follows
// the granted kind, independently of current availability and native checks.
func (report *PortabilityReport) ShowParity(project, work string, kinds []string) {
	report.ParityChecked = true
	projectArg := project
	if !plainProjectArg.MatchString(project) {
		projectArg = "PROJECT"
	}
	action := "after comparing outputs: myce parity add --project " + projectArg + " --work " + work + " --evidence JOB_ID"
	for i := range report.Targets {
		t := &report.Targets[i]
		if project == "" {
			t.Parity = "check parity with --project PROJECT"
			continue
		}
		t.Parity = ""
		for j := range t.Hosts {
			h := &t.Hosts[j]
			target := cmp.Or(h.Target, &t.Target)
			if target.OS == "" || target.Arch == "" || target.Platform == "" {
				h.Parity = "unknown"
				continue
			}
			if target.ApprovedBy(kinds) {
				h.Parity = "recorded"
				continue
			}
			h.Parity = "missing"
			t.Parity = action
		}
	}
}

func adviceJob(s contract.Spec) contract.JobView {
	j := contract.JobView{Recheck: len(s.ExtensionCheck) != 0, CheckIdentity: s.CheckIdentity(), Allowed: s.AllowedMachines, Excluded: s.ExcludedMachines, NeedsNAS: s.NeedsNAS()}
	if s.RequirementReasons["device"] != "" && s.Needs.GPU != nil && len(s.Needs.GPU.Devices) == 1 {
		j.PinDevice = s.Needs.GPU.Devices[0]
	}
	return j
}

func deviceChecks(m contract.MachineView, v contract.Variant, s contract.Spec, policy contract.Policy) map[string]string {
	lane, _ := m.Inventory.Lane(v.Target)
	j := adviceJob(s)
	checks := make(map[string]string)
	for _, d := range m.Inventory.Devices {
		if !lane.DeviceFor(v, d, j.PinDevice) {
			continue
		}
		state := "unchecked"
		switch {
		case slices.Contains(m.Ready, contract.FailedKey(v)+"/"+d.ID):
			state = "failed"
		case slices.Contains(m.Ready, contract.ReadyKey(v)+"/"+d.ID):
			state = "qualified"
		}
		if !m.Fresh || m.Silent || m.Off != "" || m.DevicesOff[d.ID] != "" || d.Fault != "" {
			state += " (unavailable)"
		} else if policy.MachineRestriction(s.Project, s.EffectiveClass(), m.ID) != "" || policy.DeviceHeld(m.ID, d, &j, &v) {
			state += " (policy hold)"
		} else {
			// A recheck can replace a failed receipt, but the selected
			// card must still fit this entry, including its host selectors.
			check := j
			check.Recheck, check.PinDevice = true, d.ID
			selected := m
			selected.Inventory.Devices = []contract.Device{d}
			if ok, why, _ := fits(selected, v, check, policy, nil); !ok {
				state += " (blocked: " + why + ")"
			}
		}
		checks[d.ID] = state
	}
	return checks
}

func portabilityRecipes(v contract.Variant) []contract.EnvironmentRecipe {
	if v.Environment == nil {
		return v.SidecarEnvironments
	}
	return append([]contract.EnvironmentRecipe{*v.Environment}, v.SidecarEnvironments...)
}

func needsNativeCheck(hosts []PortabilityHost) bool {
	for _, h := range hosts {
		if h.Freshness == "fresh" && !strings.HasPrefix(h.Admission, "refused:") &&
			(h.Qualification == "checks on first use" || h.Qualification == "failed") {
			return true
		}
		for _, state := range h.DeviceChecks {
			if state == "failed" || state == "unchecked" {
				return true
			}
		}
	}
	return false
}

func backend(b string) string {
	if b == "" {
		return "uv"
	}
	return b
}

var (
	_ contract.AdviceFunc = Resolve
	_ contract.AdviceFunc = Portability
)
