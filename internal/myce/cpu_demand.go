package myce

import (
	"fmt"
	"math"
	"time"
)

// CPUDemandEvidence keeps complete lifecycle averages separate from observed
// lower bounds. Neither describes instantaneous runnable parallelism.
type CPUDemandEvidence struct {
	CompleteSamples   int     `json:"complete_samples"`
	LowerBoundSamples int     `json:"lower_bound_samples"`
	CompleteCores     float64 `json:"complete_cores"`
	LowerBoundCores   float64 `json:"lower_bound_cores"`
	ElapsedSeconds    float64 `json:"elapsed_seconds"`
	UsageSeconds      float64 `json:"usage_seconds"`
}

type CPUDemandSample struct {
	Cores float64 `json:"cores"`
	Basis string  `json:"basis"`
}

// JobCPUDemand is the frozen comparable-work input and charge at assignment.
// Exact release and recovery keep the charge even if the catalog changes.
type JobCPUDemand struct {
	Key         string             `json:"key"`
	ChargeCores int                `json:"charge_cores"`
	Learned     *CPUDemandEvidence `json:"learned,omitempty"`
	Samples     int                `json:"samples,omitempty"`
	RecordedAt  *time.Time         `json:"recorded_at,omitempty"`
	Observed    *CPUDemandSample   `json:"observed,omitempty"`
	SharedHost  bool               `json:"shared_host,omitempty"`
}

func cpuWorkIdentity(j *Job) string {
	s := j.Spec
	if !s.Needs.cpuOnly() || !plainCommandWork(s) || j.Batch != nil || s.FanOut != nil ||
		s.After != nil || len(s.Inputs) != 0 || s.Needs.Network || s.Run.Workdir != "" ||
		s.Run.AsksForDocker() || len(s.Run.Sidecars) != 0 || s.Run.MemoryGB > 0 {
		return ""
	}
	// Unlike the memory family, this identity includes every staged digest
	// (including the source archive), arguments and frozen environment recipe.
	return identityHash(struct {
		Project, Name, Isolation string
		Run                      RunSpec
		Execution                *ExecutionSpec
		Args                     []string
		Program                  *struct{} // Retired program jobs; null keeps learned identities.
		Files                    FileManifest
		Shared                   map[string]SharedInput
		Models                   map[string]ModelSnapshot
		Environment              Environment
		Recipes                  map[string]EnvironmentRecipe
		Outputs                  map[string]string
		MemoryLimit              *float64
		PrepareSource, Resumable bool
	}{s.Project, s.Name, s.Isolation, s.Run, s.Execution, s.Args, nil, s.Files, s.SharedInputs,
		s.ModelSnapshots, s.Environment, j.EnvironmentRecipes, s.Outputs, s.MemoryLimitGB, s.PrepareSource, s.Resumable})
}

func (q *Queue) cpuDemandKey(j *Job, m *Machine) *ObservationKey {
	if m == nil || m.GPU != "cpu" || m.ExtensionFingerprint == "" ||
		m.CapabilityProfile == nil || m.CapabilityProfile.LogicalCPUs <= 0 ||
		!j.Spec.Needs.cpuOnly() || j.CPUFallbackFrom != nil || j.Batch != nil ||
		j.Spec.Resumable && (j.Attempt > 1 || j.Attempt > 0 && j.State == "queued") {
		return nil
	}
	if a := machineAvailability(m); a != nil && !a.Available {
		return nil
	}
	work := j.planningCPUWork
	if work == "" {
		work = cpuWorkIdentity(j)
	}
	if work == "" {
		return nil
	}
	needs := j.Spec.Needs
	if j.MemoryFallback != nil {
		needs.HostMemoryGB, needs.MemoryGB = j.MemoryFallback.HostMemoryGB, j.MemoryFallback.MemoryGB
	}
	key, _ := referenceObservationKey("", nil, m, WorkReference{}, "cpu-demand:"+work, needs, nil, "cpu", m.ExtensionFingerprint)
	key.RepeatedWork = work
	key.Environment = environmentKey(j, m)
	key.Configuration = identityHash(struct {
		Configuration, Isolation string
		Shared                   *SharedHostProfile
		LogicalCPUs              int
	}{key.Configuration, m.CPUIsolation, m.SharedHost, m.CapabilityProfile.LogicalCPUs})
	return key
}

func (q *Queue) cpuDemandFor(j *Job, m *Machine) *JobCPUDemand {
	key := q.cpuDemandKey(j, m)
	if key == nil {
		return nil
	}
	id := identityHash(key)
	admission := &JobCPUDemand{Key: id, ChargeCores: j.Spec.Needs.cores(), SharedHost: m.SharedHost != nil}
	p, ok := q.s.WorkObservations[id]
	if ok && p.Key == *key && p.CPU != nil && !p.Forbidden && p.StaleReason == "" && !p.RecordedAt.After(q.clock.Now()) {
		cores := max(p.CPU.CompleteCores, p.CPU.LowerBoundCores)
		if validMemoryValue(cores) && cores <= float64(m.CapabilityProfile.LogicalCPUs) {
			measured := max(1, int(math.Ceil(cores)))
			// Only a complete average can justify a reduction. A higher lower
			// bound means that the complete averages do not cover observed use.
			if p.CPU.CompleteSamples > 0 && p.CPU.CompleteCores >= p.CPU.LowerBoundCores {
				admission.ChargeCores = measured
			} else {
				admission.ChargeCores = max(admission.ChargeCores, measured)
			}
			admission.ChargeCores = max(admission.ChargeCores, j.Spec.Needs.MinCPUCores)
			admission.Learned, admission.RecordedAt, admission.Samples = p.CPU, &p.RecordedAt, p.Samples
		}
	}
	return admission
}

func (q *Queue) recordCPUDemand(j *Job, r Result) {
	e := j.CPUDemand
	if e == nil || !r.Success || r.ReleasePending || r.ReleaseOnly || r.Interrupted || r.OutOfMemory || r.Forced ||
		j.State != "running" || j.StartedAt == nil || r.PriorityStop != nil || r.PoliteStop || r.OperatorStop ||
		r.ID != j.ID || r.Attempt != j.Attempt || r.Machine != j.Machine || r.Session != j.Session {
		return
	}
	owner := q.s.Machines[j.Machine]
	if owner == nil || owner.Session != j.Session || owner.Gone || q.unreported[owner.ID] {
		return
	}
	m := q.memoryObservationMachine(j, owner)
	key := q.cpuDemandKey(j, m)
	if key == nil || identityHash(key) != e.Key {
		return
	}
	a := r.Resources
	if a == nil || !a.CPUFinalWindow || a.SampledAt.IsZero() || a.CPU.UsageSeconds == nil || !validRate(a.ElapsedSeconds) {
		return
	}
	// Worker-relative age avoids comparing host clocks or treating output
	// publication time as sampler delay.
	period := attemptMemorySamplePeriod
	if a.CPU.Source == "sampled_process_tree" {
		period = attemptStorageSamplePeriod
	}
	if a.AgeSeconds > period.Seconds() {
		return
	}
	cores := *a.CPU.UsageSeconds / a.ElapsedSeconds
	if !validMemoryValue(cores) || cores > float64(m.CapabilityProfile.LogicalCPUs) {
		return
	}

	id := e.Key
	old, exists := q.s.WorkObservations[id]
	var p CPUDemandEvidence
	var samples int
	if old.CPU != nil && old.Key == *key && !old.Forbidden && old.StaleReason == "" {
		p = *old.CPU
		samples = old.Samples
	}
	basis := cpuDemandSampleBasis(a, r.MemoryPeak)
	if basis == "complete" {
		p.CompleteCores = max(p.CompleteCores, cores)
		p.CompleteSamples++
	} else {
		p.LowerBoundCores = max(p.LowerBoundCores, cores)
		p.LowerBoundSamples++
	}
	p.UsageSeconds += *a.CPU.UsageSeconds
	p.ElapsedSeconds += a.ElapsedSeconds
	// The live shared-host interval observer is still authoritative for that
	// logical job. An interval peak never becomes a complete lifetime average.
	if o := j.CPUObservation; o != nil && o.Attempt == j.Attempt && o.Machine == j.Machine && o.Session == j.Session &&
		validRate(o.PeakCores) && o.PeakCores <= float64(m.CapabilityProfile.LogicalCPUs) {
		p.LowerBoundCores = max(p.LowerBoundCores, o.PeakCores)
		if basis == "complete" {
			p.LowerBoundSamples++
		}
	}
	admission := *e
	admission.Observed = &CPUDemandSample{Cores: cores, Basis: basis}
	j.CPUDemand = &admission
	point := WorkObservation{Key: *key, CPU: &p, Samples: samples + 1,
		RecordedAt: q.clock.Now(), Source: "accepted CPU demand", Job: j.ID, Machine: j.Machine, Session: j.Session, Attempt: j.Attempt}
	q.putWorkObservation(id, point)
	q.recordWorkLearning(j, old, exists, point)
}

func cpuDemandSampleBasis(a *AttemptResources, p *AttemptMemoryPeak) string {
	c := a.CPU
	if c.Source != "cgroup_v2" {
		return "sampled_process_tree_lower_bound"
	}
	if c.Unavailable != "" || c.LowerBound {
		return "partial_lower_bound"
	}
	if c.ThrottledSeconds == nil || !cpuDemandPressureMeasured(c.Pressure, a.SampledAt) || !cpuDemandPressureMeasured(a.IO.Pressure, a.SampledAt) ||
		p == nil || p.PressureUnavailable || p.Pressure == nil || p.Pressure.Reason != "eligible" {
		return "contention_unknown_lower_bound"
	}
	if *c.ThrottledSeconds > 0 || c.ThrottledPeriods != nil && *c.ThrottledPeriods > 0 ||
		c.Pressure.Some.TotalUS > 0 || a.IO.Pressure.Some.TotalUS > 0 || p.constrained() {
		return "contended_lower_bound"
	}
	return "complete"
}

func cpuDemandPressureMeasured(p *IOPressure, at time.Time) bool {
	if p == nil || p.Unavailable != "" || p.Some == nil || p.SampledAt.IsZero() {
		return false
	}
	age := at.Sub(p.SampledAt)
	return age >= 0 && age <= attemptMemorySamplePeriod && p.AgeSeconds <= attemptMemorySamplePeriod.Seconds()
}

func cpuAdmissionSpec(j *Job, m *Machine) Spec {
	s := j.Spec
	s.Needs.CPUCores = jobCPUCharge(j, m)
	return s
}

func cpuBasis(j *Job, cpu *ResourceBasis) {
	e := j.CPUDemand
	if e == nil {
		return
	}
	used := float64(frozenCPUCharge(j))
	cpu.Used = &used
	cpu.Note = "comparable CPU demand unknown"
	if p := e.Learned; p != nil {
		learned := max(p.CompleteCores, p.LowerBoundCores)
		cpu.Learned = &learned
		cpu.Evidence = e.Samples
		cpu.Note = fmt.Sprintf("%d complete averages, %d lower-bound observations, %.3fs CPU over %.3fs elapsed", p.CompleteSamples, p.LowerBoundSamples, p.UsageSeconds, p.ElapsedSeconds)
		declared := j.Spec.Needs.cores()
		if e.ChargeCores < declared {
			cpu.Basis = "learned"
			cpu.Note += fmt.Sprintf(". Admission charged %d of %d declared cores based on complete comparable runs", e.ChargeCores, declared)
		} else if e.ChargeCores > declared {
			cpu.Basis = "learned"
			if p.LowerBoundCores > p.CompleteCores {
				cpu.Basis = "lower_bound"
			}
		}
	}
	if p := e.Observed; p != nil {
		cpu.Note += fmt.Sprintf(". This attempt measured %.3f cores (%s)", p.Cores, p.Basis)
	}
}
