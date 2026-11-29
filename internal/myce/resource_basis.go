package myce

import (
	"cmp"
	"math"
	"slices"
	"strings"
)

// ResourceBasis is one admission dimension on job GET (#585 step 2): the
// submitted figure, what learned sizing would reserve with its evidence, and
// the figure admission charged. Nil means none, never zero.
type ResourceBasis struct {
	Dimension string   `json:"dimension"`
	Declared  *float64 `json:"declared,omitempty"`
	Learned   *float64 `json:"learned,omitempty"`
	Evidence  int      `json:"evidence,omitempty"`
	Used      *float64 `json:"used,omitempty"`
	// declared, learned, hint, exploratory, default, manifest or unknown.
	Basis string `json:"basis"`
	Note  string `json:"note,omitempty"`
}

// HostAdmissions counts memory admissions per host by basis: Current over
// running attempts, Recent over every retained assigned job.
type HostAdmissions struct {
	Host    string         `json:"host"`
	Current map[string]int `json:"current,omitempty"`
	Recent  map[string]int `json:"recent"`
	// Recent explicit figures with a learned comparison beside them.
	DeclaredWithEvidence int `json:"declared_with_evidence,omitempty"`
}

// Record the learned comparison once per assignment, from in-memory
// observations only, so explicit figures show what evidence would reserve.

func jobResources(j *Job) []ResourceBasis {
	n, e := j.Spec.Needs, j.MemoryEnvelope
	value := func(v float64) *float64 { return &v }
	host := ResourceBasis{Dimension: "host_memory_gb", Basis: "unknown"}
	device := ResourceBasis{Dimension: "device_memory_gb", Basis: "unknown"}
	hostHint, deviceHint := admissionMemoryHints(j)
	if hostHint > 0 {
		host.Declared = value(hostHint)
		host.Note = "declared RAM is a placement hint; admission uses measured room and workload evidence"
	}
	if deviceHint > 0 {
		device.Declared = value(deviceHint)
		device.Note = "declared device memory is a placement hint; admission uses measured room and workload evidence"
	}
	if e != nil {
		basis := cmp.Or(e.Basis, "unknown")
		host.Used, host.Basis = value(e.HostGB), basis
		if host.Note != "" {
			host.Note += ". "
		}
		host.Note += "used is the RAM estimate, including the device share on unified hosts"
		device.Used, device.Basis = value(e.DeviceGB), basis
		if l := e.Learned; l != nil {
			host.Learned, host.Evidence = value(l.HostGB), l.Evidence
			if l.DeviceGB != nil {
				device.Learned, device.Evidence = value(*l.DeviceGB), l.Evidence
			}
		}
	}
	cpu := jobCPUResources(j)
	storage := ResourceBasis{Dimension: "storage_bytes", Used: value(float64(projectedDiskNeed(j))), Basis: "manifest", Note: "used covers manifests; storage_envelope.scratch_charge_bytes shows the assigned scratch charge separately"}
	if d := j.Spec.Disk; d != nil {
		storage.Declared = value(float64(addDiskBytes(addDiskBytes(addDiskBytes(d.InputBytes, d.OutputBytes), d.CheckpointBytes), max(d.ScratchBytes, d.MinScratchBytes))))
		storage.Basis = "declared"
		if hasDiskHints(d) {
			storage.Note += ". Declared disk sizes are placement hints; admission charges known writes, measured scratch or a hard minimum"
		}
	}
	if s := j.StorageEnvelope; s != nil && s.PredictedNeed != nil {
		storage.Learned, storage.Evidence = value(float64(*s.PredictedNeed)), int(min(s.Samples, 1<<31-1))
	}
	if s := j.StorageEnvelope; s != nil && s.Basis != "" {
		storage.Basis = s.Basis
	}
	out := []ResourceBasis{host}
	if !n.cpuOnly() {
		out = append(out, device)
	}
	return append(out, cpu, storage)
}

func jobCPUResources(j *Job) ResourceBasis {
	n := j.Spec.Needs
	cpuValue := func(v float64) *float64 { return &v }
	cpu := ResourceBasis{Dimension: "cpu_cores", Used: cpuValue(float64(n.cores())), Basis: "default", Note: "no comparable CPU measurement for this admission"}
	if n.CPUCores > 0 {
		cpu.Declared, cpu.Basis = cpuValue(float64(n.CPUCores)), "declared"
	}
	cpuBasis(j, &cpu)
	if o := j.CPUObservation; o != nil && o.PeakCores > 0 {
		if j.CPUDemand != nil && j.CPUDemand.SharedHost {
			used := math.Ceil(o.PeakCores)
			if used > *cpu.Used {
				cpu.Used, cpu.Basis = cpuValue(used), "lower_bound"
			}
		}
		if cpu.Learned == nil || o.PeakCores > *cpu.Learned {
			cpu.Learned = cpuValue(o.PeakCores)
		}
		cpu.Note += ". The observed logical-job peak is a lower bound"
	}
	return cpu
}

func (q *Queue) hostAdmissions() []HostAdmissions {
	byHost := map[string]*HostAdmissions{}
	for _, j := range q.s.Jobs {
		e := j.MemoryEnvelope
		if e == nil || j.AssignedAt == nil {
			continue
		}
		host := e.Machine
		if m := q.s.Machines[e.Machine]; m != nil {
			host = hostID(m)
		}
		h := byHost[host]
		if h == nil {
			h = &HostAdmissions{Host: host, Recent: map[string]int{}}
			byHost[host] = h
		}
		basis := cmp.Or(e.Basis, "unknown")
		h.Recent[basis]++
		if j.State == "running" || j.State == "stopping" {
			if h.Current == nil {
				h.Current = map[string]int{}
			}
			h.Current[basis]++
		}
		if basis == "declared" && e.Learned != nil {
			h.DeclaredWithEvidence++
		}
	}
	out := make([]HostAdmissions, 0, len(byHost))
	for _, h := range byHost {
		out = append(out, *h)
	}
	slices.SortFunc(out, func(a, b HostAdmissions) int { return strings.Compare(a.Host, b.Host) })
	return out
}
