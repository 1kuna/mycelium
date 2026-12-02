package myce

import (
	"context"
	"errors"
	"slices"
	"strings"

	"mycelium/internal/planner"
)

const scarceHostYieldCause = "scarce_host_yield"
const scarceHostYieldCapability = "scarce_host_yield_v1"

// These are author assertions backed by the named result/resume tests, not
// inferred portability. Admission still requires the frozen recipe's ordinary
// environment and qualification evidence on each exact target.
type ResumeCompatibility struct {
	CheckpointFormat string         `json:"checkpoint_format" yaml:"checkpoint_format"`
	ResultContract   string         `json:"result_contract" yaml:"result_contract"`
	Targets          []ResumeTarget `json:"targets" yaml:"targets"`
}
type ScarceYieldProjection struct {
	Host         string             `json:"host,omitempty"`
	Requirements []string           `json:"requirements,omitempty"`
	Victims      []*ScarceHostYield `json:"victims,omitempty"`
	Reason       string             `json:"reason"`
}

type ResumeTarget struct {
	Target      ExecutionTarget `json:"target" yaml:"target"`
	Environment string          `json:"environment" yaml:"environment"`
	ResultCheck string          `json:"result_check" yaml:"result_check"`
}

// Intent belongs to exactly one victim attempt. The stop itself is an ordinary
// move; this record keeps the resume off the scarce host while its demand
// needs it.
type ScarceHostYield struct {
	Cause             string          `json:"cause"`
	Demand            string          `json:"demand"`
	Victim            string          `json:"victim"`
	Attempt           int             `json:"attempt"`
	Machine           string          `json:"machine"`
	Session           string          `json:"session"`
	Destination       string          `json:"destination"`
	DestinationDevice string          `json:"destination_device"`
	DestinationTarget ExecutionTarget `json:"destination_target"`
	Generation        int64           `json:"generation"` // the victim's verified save when it was chosen
	// Always true. The previous release's reader holds a yield until both are
	// set; drop them once no supported release reads them.
	Authorized    bool `json:"authorized"`
	FinalReceived bool `json:"final_received"`
}

func validateYieldContract(s Spec) error {
	if s.Preemptible && (s.Resumable || s.Priority != "experiment" && s.Class != "experiment" && (s.Priority != "" || s.Class != "")) {
		return errors.New("preemptible: true is only for disposable, non-resumable experiments")
	}
	r := s.ResumeCompatibility
	if r == nil {
		return nil
	}
	if !s.Resumable && !s.Preemptible {
		return errors.New("resume_compatibility requires resumable or preemptible work")
	}
	if !extensionName.MatchString(r.CheckpointFormat) || !extensionName.MatchString(r.ResultContract) || len(r.Targets) == 0 {
		return errors.New("resume_compatibility requires checkpoint_format, result_contract and proven exact targets")
	}
	seen := map[ExecutionTarget]bool{}
	for _, p := range r.Targets {
		t := p.Target
		if !extensionName.MatchString(t.OS) || !extensionName.MatchString(t.Arch) || !validGPU(t.Platform) || seen[t] || strings.TrimSpace(p.Environment) == "" || !extensionName.MatchString(p.ResultCheck) {
			return errors.New("resume targets require unique exact OS/arch/platform, environment identity (none or qualified for native recipes), and a result_check evidence identifier")
		}
		seen[t] = true
	}
	return nil
}

func finiteYieldJob(j *Job) bool {
	return j.Spec.Needs.Model == "" && j.Spec.FanOut == nil && j.Batch == nil && j.Spec.ExtensionCheck == nil
}
func (q *Queue) yieldContractMatches(j *Job, m *Machine) bool {
	if j.Spec.Needs.cpuOnly() {
		m = cpuMachineView(m)
	}
	r := j.Spec.ResumeCompatibility
	if r == nil {
		return false
	}
	environment := environmentKey(j, m)
	if j.Spec.extensionJob() {
		environment = "qualified"
	} else if environment == "" {
		environment = "none"
	}
	return slices.ContainsFunc(r.Targets, func(p ResumeTarget) bool { return p.Target == machineTarget(m) && p.Environment == environment })
}

// Unknown software support cannot manufacture hard uniqueness. Compare all
// physical hosts at permanent capacity, including busy/stale/maintained peers.
// Authored pins without a hard host reason and target labels without an OS/arch
// reason are deliberately not evidence for excluding another capable host.
func (q *Queue) scarceDemandHost(j *Job) (string, string) {
	// Planning may pass a candidate already sized for one target. Hardware
	// uniqueness must use the same frozen intent at planning and stop delivery.
	if stored := q.s.Jobs[j.ID]; stored != nil {
		j = stored
	}
	if !finiteYieldJob(j) || j.State != "queued" || cancelled(j) || !dependencyReady(j) {
		return "", ""
	}
	reasons := j.Spec.RequirementReasons
	for _, e := range j.Extensions {
		if len(reasons) == 0 {
			reasons = e.RequirementReasons
		}
	}
	var os, arch []string
	hard := false
	for k, v := range reasons {
		if strings.TrimSpace(v) == "" {
			continue
		}
		switch {
		case strings.HasPrefix(k, "os:"):
			os = append(os, strings.TrimPrefix(k, "os:"))
		case strings.HasPrefix(k, "arch:"):
			arch = append(arch, strings.TrimPrefix(k, "arch:"))
		case k == "host", k == "device", strings.HasPrefix(k, "backend:"):
			hard = true
		}
	}
	if !hard && len(os)+len(arch) == 0 {
		return "", ""
	}
	physical := Job{Spec: Spec{Needs: j.Spec.Needs, RequirementReasons: reasons}}
	if hardPlacementReason(reasons["host"]) || j.Spec.hardHostPin() {
		physical.Spec.AllowedMachines, physical.Spec.ExcludedMachines = j.Spec.AllowedMachines, j.Spec.ExcludedMachines
	}
	n := &physical.Spec.Needs
	n.Tools, n.Network = nil, false
	if n.Memory == "auto" {
		n.HostMemoryGB, n.MemoryGB = max(n.MinHostMemoryGB, minimumHostMemoryGB), n.MinDeviceMemoryGB
	}
	if n.GPU != nil && strings.TrimSpace(reasons["device"]) == "" {
		gpu := *n.GPU
		gpu.Devices = nil
		n.GPU = &gpu
	}
	fits := make([]planner.HostFit, 0)
	for _, m := range q.plannerMachines() {
		if m.CapabilityProfile == nil {
			fits = append(fits, planner.HostFit{})
			break
		}
		if !q.projectAllows(j.Spec.Project, m.ID) || !machineAllowed(physical.Spec.AllowedMachines, m.ID) ||
			contains(physical.Spec.ExcludedMachines, m.ID) {
			continue
		}
		target := machineTarget(m)
		if len(os) > 0 && !slices.Contains(os, target.OS) || len(arch) > 0 && !slices.Contains(arch, target.Arch) {
			continue
		}
		capacity := q.qualificationCapacity(m)
		if fitsTargetResourcesChecked(&physical, &capacity, capacity.TotalMemoryGB, nil) &&
			hostFits(&capacity, n.MemoryGB, n.HostMemoryGB) {
			fits = append(fits, planner.HostFit{Host: hostID(m), Known: true, Fits: true})
		}
	}
	plan := planner.Place(planner.Snapshot{ScarceHostFits: fits}, q.clock)
	if plan.ScarcityWait.Kind != "" {
		return "", "scarce_host_yield: " + plan.ScarcityWait.Detail
	}
	return plan.ScarceHost, ""
}

func yieldMatches(j *Job) bool {
	y := j.ScarceHostYield
	return y != nil && y.Attempt == j.Attempt && y.Machine == j.Machine && y.Session == j.Session
}
func (q *Queue) yieldDemandNeedsHost(y *ScarceHostYield) bool {
	d := q.s.Jobs[y.Demand]
	if d == nil || cancelled(d) || terminal(d.State) {
		return false
	}
	if d.State == "running" || d.State == "stopping" {
		return q.executionHost(d.Machine) == q.executionHost(y.Machine)
	}
	host, _ := q.scarceDemandHost(d)
	return host != "" && host == q.executionHost(y.Machine)
}

// Resume only after the exact release, on a target the saved compatibility
// names, and off the scarce host while its recorded demand still needs it.
// Cancelling the demand removes that routing exclusion at once.
func (q *Queue) yieldPlacementAllows(j *Job, m *Machine) bool {
	y := j.ScarceHostYield
	if y == nil {
		return true
	}
	return !q.yieldReleasePending(y) && q.yieldContractMatches(j, m) &&
		(!q.yieldDemandNeedsHost(y) || hostID(m) != q.executionHost(y.Machine))
}

// Project a resume alongside waiting work, with the current source excluded.
// Prior destinations debit this plan only. They do not reserve queue capacity.
func (q *Queue) yieldAlternative(v *Job, scarce string, reserved []planner.Start) (*Machine, planner.Start) {
	previous := q.memoryAdmissionCapture
	q.memoryAdmissionCapture = nil
	defer func() { q.memoryAdmissionCapture = previous }()

	copy := *v
	copy.State, copy.Machine, copy.Session, copy.StartedAt = "queued", "", "", nil
	copy.MemoryEnvelope, copy.PreemptionPlacement, copy.ScarceHostYield = nil, nil, nil
	jobs := []*Job{&copy}
	for _, j := range q.liveJobs() {
		if j.ID != copy.ID && j.State == "queued" {
			jobs = append(jobs, j)
		}
	}
	reports := q.plannerReports()
	reports = slices.DeleteFunc(reports, func(m *Machine) bool {
		return hostID(m) == scarce || !q.hostLaunchAllowed(m, m.Session) ||
			q.preparationActive(m) || q.preparationStopping(m)
	})
	offers := make(map[plannerRoute]plannerOffer)
	s, _ := q.buildPlacement(reports, offers, jobs...)
	s.Reserved = reserved
	s.Jobs[0].Variants = slices.DeleteFunc(s.Jobs[0].Variants, func(route planner.Variant) bool {
		offer, ok := offers[plannerRoute{copy.ID, route.Machine, route.ID}]
		return !ok || offer.prepare || !q.yieldContractMatches(offer.job, offer.target) ||
			!q.yieldHasTurnBeforeCalls(offer.job, offer.target)
	})
	for _, start := range planner.Place(s, q.clock).Starts {
		if start.Job == copy.ID {
			offer := offers[plannerRoute{start.Job, start.Machine, start.Variant}]
			return offer.target, start
		}
	}
	return nil, planner.Start{}
}

func (q *Queue) yieldHasTurnBeforeCalls(j *Job, m *Machine) bool {
	work := []*Job{j}
	for _, c := range q.calls {
		if room, _ := q.callRoom(m, c); room != nil {
			work = append(work, callJob(c))
		}
	}
	return q.plannerCandidateTurn(work, nil).ID == j.ID
}

func (q *Queue) scarceYieldPlan(d *Job, m *Machine) (*placementPlan, string) {
	if !finiteYieldJob(d) || len(d.Spec.RequirementReasons) == 0 && len(d.Extensions) == 0 {
		return nil, ""
	}
	host, why := q.scarceDemandHost(d)
	if host == "" || host != hostID(m) {
		return nil, why
	}
	if !q.yieldDemandTargetReady(d, m) {
		return nil, "scarce_host_yield: demand target is not ready"
	}
	yields := map[string]*ScarceHostYield{}
	reason := "scarce_host_yield: no portable victim with proven target/environment/result compatibility"
	for _, v := range q.liveJobs() {
		if !batchReservesCapacity(v) || v.State != "running" || q.executionHost(v.Machine) != host || !finiteYieldJob(v) || cancelled(v) || q.comparePriority(d.Spec, v.Spec) > 0 || v.Spec.Priority == "production" && d.Spec.Priority != "production" || v.Spec.Class == "production" && d.Spec.Class != "production" || q.preemptionProtected(v.PreemptionCount, v.StartedAt) {
			continue
		}
		// Ordinary higher-tier preemption retains its original contract.
		if q.batchPreemptible(v, d.Spec) {
			continue
		}
		if !v.Spec.Resumable && !(v.Spec.Preemptible && v.Spec.Priority == "experiment") {
			continue
		}
		source := allocationMachine(q.s.Machines[v.Machine], v.AllocatedDevices)
		if source != nil && v.Spec.Needs.cpuOnly() {
			source = cpuMachineView(source)
		}
		if source == nil || !q.yieldContractMatches(v, source) {
			continue
		}
		generation := v.YieldGeneration
		if v.FileTransport {
			generation = 0
			if save, ok := v.FileCheckpoints[v.Attempt]; ok {
				generation = save.Generation
			}
		}
		if v.Spec.Resumable && generation <= 0 {
			reason = "scarce_host_yield: waiting for a verified portable checkpoint generation"
			continue
		}
		dest, _ := q.yieldAlternative(v, host, nil)
		if dest == nil {
			reason = "scarce_host_yield: no qualified currently admissible destination (resources, readiness or fair turn)"
			continue
		}
		yields[v.ID] = &ScarceHostYield{Cause: scarceHostYieldCause, Demand: d.ID, Victim: v.ID, Attempt: v.Attempt, Machine: v.Machine, Session: v.Session, Generation: generation, Authorized: true, FinalReceived: true, Destination: dest.ID, DestinationDevice: dest.Device, DestinationTarget: machineTarget(dest)}
	}
	if len(yields) == 0 {
		return nil, reason
	}
	p := q.roomPlanWithBatch(d, m, true, true, yields)
	if p == nil || !q.addDeviceTierStops(p, d) {
		return nil, reason
	}
	selected := false
	var destinations []planner.Start
	for _, v := range p.jobs {
		y := yields[v.ID]
		if y == nil {
			continue
		}
		dest, start := q.yieldAlternative(v, host, destinations)
		if dest == nil {
			return nil, "scarce_host_yield: selected victims have no simultaneous destination capacity"
		}
		y.Destination, y.DestinationDevice, y.DestinationTarget = dest.ID, dest.Device, machineTarget(dest)
		destinations = append(destinations, start)
		selected = true
	}
	if !selected {
		return nil, ""
	}
	return p, ""
}

func (q *Queue) stopForScarceYield(v, d *Job, y *ScarceHostYield) {
	if v.State != "running" || cancelled(v) || v.Attempt != y.Attempt || v.Machine != y.Machine || v.Session != y.Session {
		return
	}
	stop := q.preemption(d, v.ID)
	stop.Cause = scarceHostYieldCause
	if q.moveAttempt(v, moveOrder{cause: scarceHostYieldCause, why: "scarce_host_yield: checkpoint and exact release for " + d.ID + "; alternative " + y.Destination,
		stop: stop, demand: &d.Spec, asker: d.Spec.Priority}) {
		v.ScarceHostYield = y
	}
}

// authorizeYieldStop answers previous-release workers, which ask before they
// deliver a scarce-host stop. The stop is an ordinary move now: it is allowed
// for the exact attempt the queue is stopping.
func (q *Queue) authorizeYieldStop(ctx context.Context, r Result) (bool, error) {
	allowed := false
	err := q.updateRequest(ctx, func() error {
		v, err := q.current(r)
		if err == nil {
			allowed = yieldMatches(v) && v.State == "stopping" && !cancelled(v)
		}
		return err
	})
	return allowed, err
}

func (q *Queue) yieldDemandTargetReady(d *Job, m *Machine) bool {
	if m.HostMemoryError != "" || !d.Spec.Needs.cpuOnly() && m.MemoryError != "" {
		return false
	}
	capacity := q.qualificationCapacity(m)
	return q.placementAllowed(d, m) && q.checkpointReady(d, m) && environmentReady(d, m) &&
		q.capReasonFor(d, m) == "" && sharedInputCacheReason(d.Spec, m, false) == "" &&
		fitsTargetResourcesChecked(d, &capacity, capacity.TotalMemoryGB, nil) &&
		hostFits(&capacity, d.Spec.Needs.MemoryGB, d.Spec.Needs.HostMemoryGB)
}

func (q *Queue) yieldWaitReason(j *Job) string {
	if y := j.ScarceHostYield; y != nil && q.yieldDemandNeedsHost(y) {
		return "scarce_host_yield: waiting for a qualified alternative to " + q.executionHost(y.Machine)
	}
	return ""
}

func scarceYieldStop(p *PriorityPreemption) bool { return p != nil && p.Cause == scarceHostYieldCause }
func (q *Queue) yieldReleasePending(y *ScarceHostYield) bool {
	_, ok := q.s.HostReleases[releaseKey(HostRelease{Job: y.Victim, Machine: y.Machine, Session: y.Session, Attempt: y.Attempt})]
	return ok
}
func (q *Queue) yieldProjection(j *Job) *ScarceYieldProjection {
	if j.State != "queued" || j.ScarceHostYield != nil {
		return nil
	}
	host, why := q.scarceDemandHost(j)
	if host == "" {
		if why == "" {
			return nil
		}
		return &ScarceYieldProjection{Reason: why}
	}
	out := &ScarceYieldProjection{Host: host, Reason: "scarce_host_yield: no safe relocation plan"}
	for k := range j.Spec.RequirementReasons {
		out.Requirements = append(out.Requirements, requirementConstraint(k))
	}
	slices.Sort(out.Requirements)
	out.Requirements = slices.Compact(out.Requirements)
	for _, m := range q.plannerMachines() {
		if hostID(m) != host {
			continue
		}
		for _, candidate := range q.memoryCandidates(j, m) {
			capacity := q.qualificationCapacity(m)
			if !q.fitsResources(candidate, &capacity, m.TotalMemoryGB) {
				continue
			}
			p, reason := q.scarceYieldPlan(candidate, m)
			if p != nil {
				out.Reason = "scarce_host_yield: verified portable progress; checkpoint, exact release, then qualified alternative"
				for _, v := range p.jobs {
					if y := p.yields[v.ID]; y != nil {
						out.Victims = append(out.Victims, y)
					}
				}
				return out
			}
			if reason != "" {
				out.Reason = reason
			}
		}
	}
	return out
}
