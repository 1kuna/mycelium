package myce

import (
	"context"
	"errors"
	"slices"
	"strings"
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
	return j.Spec.FanOut == nil && j.Batch == nil && j.Spec.ExtensionCheck == nil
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

func yieldMatches(j *Job) bool {
	y := j.ScarceHostYield
	return y != nil && y.Attempt == j.Attempt && y.Machine == j.Machine && y.Session == j.Session
}

// authorizeYieldStop answers previous-release workers, which ask before they
// deliver a scarce-host stop. Current workers deliver it as an ordinary move.
// Remove the route once no previous-release worker asks.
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

func scarceYieldStop(p *PriorityPreemption) bool { return p != nil && p.Cause == scarceHostYieldCause }
func (q *Queue) yieldReleasePending(y *ScarceHostYield) bool {
	_, ok := q.s.HostReleases[releaseKey(HostRelease{Job: y.Victim, Machine: y.Machine, Session: y.Session, Attempt: y.Attempt})]
	return ok
}

// Check the recorded move at the worker's launch fence. Ordinary placement
// owns route choice, and this gate protects exact release and saved compatibility.
func (q *Queue) yieldPlacementAllows(j *Job, m *Machine) bool {
	y := j.ScarceHostYield
	if y == nil {
		return true
	}
	if q.yieldReleasePending(y) || !q.yieldContractMatches(j, m) {
		return false
	}
	demand := q.s.Jobs[y.Demand]
	return hostID(m) != q.executionHost(y.Machine) || demand == nil || cancelled(demand) ||
		terminal(demand.State) || demand.Machine != "" && q.executionHost(demand.Machine) != hostID(m)
}
