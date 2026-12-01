package myce

import (
	"math"

	"mycelium/internal/planner"
)

type CopyReport struct {
	Attempt        string  `json:"attempt,omitempty"`
	BytesPerSecond float64 `json:"bytes_per_second,omitempty"`
	Model          string  `json:"model"`
	State          string  `json:"state"`
	Bytes          int64   `json:"bytes"`
	Total          int64   `json:"total"`
	Error          string  `json:"error,omitempty"`
}

// Cold estimates use measured throughput, with a visible conservative 40 MB/s
// prior until the first copy. Cached copies have no NAS transfer time.
func (q *Queue) loadSeconds(model string, m *Machine) float64 {
	if contains(m.Models, model) || contains(m.CachedModels, model) {
		return 0
	}
	mm, ok := q.model(model)
	if !ok || mm.SizeBytes <= 0 {
		return 0
	}
	remaining := mm.SizeBytes
	for _, r := range m.CopyReports {
		if r.Model == model {
			remaining = max(0, remaining-min(mm.SizeBytes, r.Bytes))
		}
	}
	speed := m.CopyBytesPerSecond
	if speed <= 0 || math.IsNaN(speed) || math.IsInf(speed, 0) {
		speed = 40_000_000
	}
	return float64(remaining) / speed
}
func (q *Queue) workerIdle(m *Machine, demand *Job) bool {
	if q.launchCapacityBlocked(demand, m) || !q.batchSlotFree(m, demand) || q.untrackedPreparations(m) > 0 {
		return false
	}
	for _, l := range q.s.PreparationPlans {
		// A copy already serving this model demand remains useful preparation.
		if l.Kind == "copy" && l.Key == demand.Spec.Needs.Model {
			continue
		}
		if l.Machine == m.ID && l.Session == m.Session && l.Started && !q.preparationShared(m, demand, &l) {
			return false
		}
	}
	return true
}

// Preparation offers must continue while a build runs, even though that
// worker is busy for placement steering.
func (q *Queue) workerBatchIdle(m *Machine) bool {
	return q.workerBatchIdleExcept(m, nil)
}

// Recovery may adopt its own exact custody, never a sibling or older copy's.
func (q *Queue) workerBatchIdleExcept(m *Machine, own *HostRelease) bool {
	if m.Gone || m.Leaving || q.unreported[m.ID] {
		return false
	}
	for _, j := range q.liveJobs() {
		if own != nil && j.ID == own.Job && j.Machine == own.Machine && j.Session == own.Session && j.Attempt == own.Attempt {
			continue
		}
		if batchOnTarget(j, m) && batchReservesCapacity(j) {
			return false
		}
	}
	for _, r := range q.s.HostReleases {
		if own != nil && releaseKey(r) == releaseKey(*own) {
			continue
		}
		if q.batchReleaseOnTarget(r, m) {
			return false
		}
	}
	return true
}

func (q *Queue) preferPreparationTarget(j *Job, a, b *Machine, stable bool, scan *placementScan) bool {
	values := q.placementValues(scan)
	extension := j.Spec.extensionJob()
	knownHost := plannerHostValue(values[hostID(a)]).Known || plannerHostValue(values[hostID(b)]).Known
	route := func(m *Machine) planner.PreparationRoute {
		r := planner.PreparationRoute{Host: plannerHostValue(values[hostID(m)]), NativeCPU: j.Spec.Needs.cpuOnly() && m.GPU == "cpu",
			Tenants: m.batchTenants, Completion: q.completionOn(j, m)}
		if !extension {
			r.Affinity, r.Preferred = affinity(j, m), contains(j.Spec.Needs.Platform.Preferred, m.GPU)
			r.ModelReady = modelLoaded(j, m)
			r.Setup = q.loadSeconds(j.Spec.Needs.Model, m) + environmentSeconds(j, m)
		} else if !r.Completion.Known && !knownHost {
			r.Completion.DeviceHost = ""
		}
		return r
	}
	return planner.PreferPreparation(route(a), route(b), stable)
}
