package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"mycelium/internal/placement"

	"gopkg.in/yaml.v3"
)

// MaxConcurrent covers all classes; legacy experiment caps retain their scope.
type ProjectPolicy struct {
	DefaultCallPriority      string              `json:"default_call_priority,omitempty" yaml:"default_call_priority,omitempty"`
	AllowedMachines          []string            `json:"allowed_machines,omitempty" yaml:"allowed_machines,omitempty"`
	ProductionParityHosts    map[string][]string `json:"production_parity_hosts,omitempty" yaml:"production_parity_hosts,omitempty"`
	MaxConcurrent            int                 `json:"max_concurrent,omitempty" yaml:"max_concurrent,omitempty"`
	Weight                   float64             `json:"weight" yaml:"weight"`
	MaxConcurrentExperiments int                 `json:"max_concurrent_experiments" yaml:"max_concurrent_experiments"`
	MaxMemoryShare           float64             `json:"max_memory_share" yaml:"max_memory_share"`
	// Optional Go duration after which this project's terminal job inputs and
	// results expire. It can only shorten the queue-wide --file-retention; empty
	// keeps the queue-wide policy (zero there retains until explicit release).
	FileRetention string `json:"file_retention,omitempty" yaml:"file_retention,omitempty"`
}
type FairUsage struct {
	Seconds float64   `json:"seconds"`
	At      time.Time `json:"at"`
	// Measured demand/service cycle, retained across idle time and restart.
	HorizonSeconds float64 `json:"horizon_seconds,omitempty"`
	WaitSeconds    float64 `json:"wait_seconds,omitempty"`
	ServiceSeconds float64 `json:"service_seconds,omitempty"`
	QuantumSeconds float64 `json:"quantum_seconds,omitempty"`
	// Only current allocations; values are covered seconds, never elapsed age.
	Active map[string]float64 `json:"active,omitempty"`
}

func decayed(u FairUsage, now time.Time) float64 {
	if u.HorizonSeconds <= 0 || u.QuantumSeconds <= 0 {
		return u.Seconds // Initial learning awaits a completed service observation.
	}
	return u.Seconds * math.Exp2(-max(0, now.Sub(u.At).Seconds())/u.HorizonSeconds)
}
func (q *Queue) weight(project string) float64 {
	if p := q.s.Policies[project]; p.Weight > 0 {
		return p.Weight
	}
	return 1
}

// Resource families have separate ledgers: GPU seconds cannot be converted to
// CPU core-seconds. CPU admission/accounting is supplied by the core ledger slice.
func fairResourceFamily(s Spec) string {
	if !s.Needs.cpuOnly() && s.Needs.MemoryGB > 0 {
		return "gpu"
	}
	return "cpu"
}
func fairUsageKey(tier, family, project string) string {
	key, _ := json.Marshal([3]string{tier, family, project})
	return string(key)
}
func (q *Queue) fairKey(s Spec) string {
	return fairUsageKey(q.priorityMatch(s).Tier, fairResourceFamily(s), s.Project)
}

func ReadProjectPolicies(path string) (policies map[string]ProjectPolicy, err error) {
	defer func() { err = policyFileError(path, err) }()
	if path == "" {
		return nil, nil
	}
	f, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	var p map[string]ProjectPolicy
	d := yaml.NewDecoder(f)
	d.KnownFields(true)
	e = d.Decode(&p)
	if e == nil {
		var extra any
		if d.Decode(&extra) != io.EOF {
			e = errors.New("expected one project policy document")
		}
	}
	return p, e
}
func validateProjectPolicies(p map[string]ProjectPolicy) error {
	for name, v := range p {
		if err := validateProjectIdentifier(name); err != nil {
			return err
		}
		if v.DefaultCallPriority != "" && v.DefaultCallPriority != "experiment" && v.DefaultCallPriority != "production" {
			return errors.New("default_call_priority must be experiment or production")
		}

		for _, machine := range v.AllowedMachines {
			if strings.TrimSpace(machine) == "" {
				return errors.New("project allowed_machines must contain nonempty machine names")
			}
		}
		for work, hosts := range v.ProductionParityHosts {
			prefix, name, _ := strings.Cut(work, ":")
			if (prefix != "kind" && prefix != "program" && prefix != "extension") || strings.TrimSpace(name) == "" || work != strings.TrimSpace(work) {
				return errors.New("production_parity_hosts keys must be exact kind:<name>, program:<type> or extension:<name> work identifiers")
			}
			for _, host := range hosts {
				if strings.TrimSpace(host) == "" || host != strings.TrimSpace(host) {
					return errors.New("production_parity_hosts must contain nonempty exact host names")
				}
			}
		}
		if _, err := parseProjectFileRetention(v.FileRetention); err != nil {
			return err
		}
		if name == "" || !validMemoryValue(v.Weight) || v.Weight <= 0 || v.MaxConcurrent < 0 || v.MaxConcurrentExperiments < 0 || !validMemoryValue(v.MaxMemoryShare) || v.MaxMemoryShare > 1 {
			return errors.New("project requires positive finite weight, nonnegative concurrency caps, and memory share in [0,1]")
		}
	}
	return nil
}

func cloneProductionParityHosts(approvals map[string][]string) map[string][]string {
	if approvals == nil {
		return nil
	}
	copy := make(map[string][]string, len(approvals))
	for work, hosts := range approvals {
		copy[work] = slices.Clone(hosts)
	}
	return copy
}

// A physical host may be configured before its first worker check-in.
func (q *Queue) validateProductionParityHosts(approvals map[string][]string) error {
	for _, hosts := range approvals {
		for _, host := range hosts {
			known := q.s.Hosts[host] != nil
			for _, m := range q.s.Machines {
				known = known || hostID(m) == host && m.Replacement == nil
			}
			if !known {
				return fmt.Errorf("production_parity_hosts: unknown host %q; use a configured or registered physical host ID", host)
			}
		}
	}
	return nil
}

// SeedProjects applies startup configuration only before any policy is stored.
// Later operator edits use SetPriorityPolicy with the current revision.
func (q *Queue) SeedProjects(p map[string]ProjectPolicy) error {
	return q.configureProjects(p, true)
}

func (q *Queue) ConfigureProjects(p map[string]ProjectPolicy) error {
	return q.configureProjects(p, false)
}

func (q *Queue) configureProjects(p map[string]ProjectPolicy, seedOnly bool) error {
	if err := validateProjectPolicies(p); err != nil {
		return err
	}
	var previous map[string]ProjectPolicy
	return q.updateTransaction(context.Background(), func() error {
		previous = q.s.Policies
		if seedOnly && (q.s.PriorityPolicy != nil || len(q.s.Policies) > 0) {
			return nil
		}
		copy := map[string]ProjectPolicy{}
		for k, v := range p {
			if err := q.validateMachineNames(v.AllowedMachines); err != nil {
				return err
			}
			if err := q.validateProductionParityHosts(v.ProductionParityHosts); err != nil {
				return err
			}
			v.AllowedMachines = slices.Clone(v.AllowedMachines)
			v.ProductionParityHosts = cloneProductionParityHosts(v.ProductionParityHosts)
			copy[k] = v
		}
		if q.policyRevision() == ^uint64(0) {
			return errors.New("policy revision exhausted")
		}
		policy := q.effectivePriorityPolicy()
		q.s.PriorityPolicy = &PriorityPolicyRecord{Revision: q.policyRevision() + 1, Policy: policy}
		q.s.Policies = copy
		q.seedProjectParity(copy)
		q.mirrorProjectParity()
		return nil
	}, false, func() { q.reindexProjectFileDeadlines(previous) })

}
func (q *Queue) plannerMachines() []*Machine {
	machines := make([]*Machine, 0, len(q.s.Machines))
	for _, m := range q.s.Machines {
		machines = append(machines, q.placementTargets(m)...)
	}
	slices.SortFunc(machines, func(a, b *Machine) int { return strings.Compare(targetKey(a), targetKey(b)) })
	return machines
}

func (q *Queue) waitReason(j *Job) string {
	h := q.waitHold(j)
	if h.Detail != "" {
		return h.Detail
	}
	return h.Reason
}

func (q *Queue) waitHold(j *Job) *Hold {
	if h := q.jobHold(j); h != nil {
		return h
	}
	return plannerHold(placement.Reason{Kind: placement.StartingSoon})
}

func machineAllowed(allowed []string, machine string) bool {
	return len(allowed) == 0 || contains(allowed, machine)
}

func (s Spec) allowsMachine(machine string) bool {
	return s.matchesHostPin(machine) || !s.hardHostPin()
}

func (q *Queue) validateJobExclusions(s Spec) error {
	if len(s.ExcludedMachines) == 0 || !s.hardHostPin() {
		return nil
	}
	if err := q.validateMachineNames(s.ExcludedMachines); err != nil {
		return fmt.Errorf("excluded_machines: %w", err)
	}
	allowed := q.s.Policies[s.Project].AllowedMachines
	if len(allowed) > 0 && s.hardHostPin() {
		for _, name := range allowed {
			if s.matchesHostPin(name) {
				return nil
			}
		}
		return errors.New("excluded_machines leaves no overlap with project allowed_machines")
	}
	return nil
}

func (q *Queue) jobAllowsMachine(j *Job, machine string) bool {
	return j.Spec.allowsMachine(machine) && q.projectAllows(j.Spec.Project, machine) && q.entryCoverageAllows(j, machine)
}

func (q *Queue) projectAllows(project, machine string) bool {
	v := q.s.Policies[project].AllowedMachines
	return machineAllowed(v, machine)
}

func (q *Queue) validateProjectPlacement(project string, allowed []string) error {
	if err := q.validateMachineNames(allowed); err != nil {
		return err
	}
	p := q.s.Policies[project].AllowedMachines
	if len(p) > 0 && len(allowed) > 0 {
		for _, m := range allowed {
			if contains(p, m) {
				return nil
			}
		}
		return fmt.Errorf("project %s allowed_machines has no overlap with job allowed_machines", project)
	}
	return nil
}

// Missing inventory can return later; reject only restrictions whose entire
// last-known fleet is structurally incompatible, never temporary occupancy.
func (q *Queue) validateProjectCapacity(j *Job) error {
	if g := j.Spec.Needs.GPU; g != nil && g.Devices != nil {
		return nil
	} // Selected devices may return later.
	allowed := q.s.Policies[j.Spec.Project].AllowedMachines
	if len(allowed) == 0 {
		return nil
	}
	for _, name := range allowed {
		if !j.Spec.allowsMachine(name) {
			continue
		}
		m := q.s.Machines[name]
		if m == nil || m.TotalMemoryGB == 0 {
			return nil
		}
		if _, reason := cpuCapacity(m); reason != "" {
			return nil // Unknown telemetry can return; it is not impossibility.
		}
		for _, target := range q.placementTargets(m) {
			copy := *target
			copy.DiskVolumes = diskCapacityVolumes(copy.DiskVolumes)
			copy.Gone = false
			copy.Leaving = false
			copy.MemoryError = ""
			copy.CheckpointUnavailable = false
			// Submit validation uses total admitted capacity, never current occupancy.
			copy.CPUInUseCores = 0
			copy.FreeCPUCores = copy.EffectiveCPUCores
			copy.CPUCapacityReason = "" // Acknowledgement affects dispatch only.
			possible := false
			for _, candidate := range extensionJobs(j, &copy, false) {
				value := *candidate
				// These are intent checks over the project's allowed machines.
				// Only hard job minimums can reject a route.
				value.Spec.Needs.HostMemoryGB = candidate.Spec.Needs.MinHostMemoryGB
				value.Spec.Needs.MemoryGB = candidate.Spec.Needs.MinDeviceMemoryGB
				// Preserve this candidate's frozen policy before suppressing extension
				// qualification. Public isolation text and other alternatives grant nothing.
				value.Spec.Isolation, value.Spec.Reason = "sandboxed", ""
				if nativeCIRequired(candidate) {
					value.Spec.Isolation = nativeIsolationCI
				}
				if reasons := nativeUnsandboxedReasons(candidate); len(reasons) > 0 {
					value.Spec.Isolation, value.Spec.Reason = "unsandboxed", reasons[0]
				}
				value.Spec.Kind, value.Spec.Program = "", nil
				value.Spec.Extension, value.Spec.ExtensionDigest, value.Spec.ExtensionCheck = "", "", nil
				var fit targetFit
				q.fitsResourcesChecked(&value, &copy, copy.TotalMemoryGB, &fit)
				unknownCacheOnly := copy.SharedInputCache == nil && fit.failures == 1 && fit.first == "shared input cache"
				if fit.failures == 0 || unknownCacheOnly {
					possible = true
					break
				}
			}
			if !possible {
				continue
			}
			return nil
		}
	}
	return fmt.Errorf("no compatible machine in project %s allowed_machines (last-known platform, capacity and environment)", j.Spec.Project)
}
