package myce

import (
	"context"
	"maps"
	"slices"
	"time"

	"mycelium/internal/planner"
)

type EfficiencyReport struct {
	At           time.Time             `json:"at"`
	Metrics      *EfficiencyMetrics    `json:"metrics,omitempty"`
	Restrictions []ProjectRestrictions `json:"restrictions"`
	Utilization  *UtilizationReport    `json:"utilization,omitempty"`
	MemoryShadow []memoryShadowHost    `json:"memory_shadow,omitempty"`
	ShadowWeek   *MemoryShadowWeek     `json:"memory_shadow_week,omitempty"`
}

// ProjectRestrictions carries the per-project count, including when a new CLI
// reads an older queue's report.
type ProjectRestrictions struct {
	Project             string `json:"project"`
	UnjustifiedHostPins int    `json:"unjustified_host_pins"`
}

type efficiencyDiagnostics struct {
	report    *EfficiencyReport
	placement map[string]placementReceipt
}

func (q *Queue) prepareEfficiencyDiagnostics(ctx context.Context) (*efficiencyDiagnostics, error) {
	if q.simulation {
		return nil, nil
	}
	at := q.clock.Now()
	source := q
	if index := q.publishedReads.Load(); index != nil && !q.unpublishedRecords() {
		// Read the committed generation even if a writer holds a speculative
		// journal. The report owns its derived values.
		var err error
		source, err = index.capture.readQueue(ctx, "", at, nil)
		if err != nil {
			return nil, err
		}
	}
	v, _, err := source.captureObservationInputs("", nil, true, ctx)
	if err != nil {
		return nil, err
	}
	r := &EfficiencyReport{At: at, ShadowWeek: q.memoryShadow.week(at)}
	if r.ShadowWeek != nil {
		v.observeCurrentMemoryStops(r.ShadowWeek)
	}
	pins := make(map[string]int)
	for _, j := range v.s.Jobs {
		if len(j.Spec.AllowedMachines)+len(j.Spec.ExcludedMachines) > 0 && !j.Spec.hardHostPin() {
			pins[j.Spec.Project]++
		}
	}
	for _, project := range slices.Sorted(maps.Keys(pins)) {
		r.Restrictions = append(r.Restrictions, ProjectRestrictions{Project: project, UnjustifiedHostPins: pins[project]})
	}
	for _, id := range slices.Sorted(maps.Keys(v.s.Machines)) {
		m := v.s.Machines[id]
		if m.MemoryShadow != nil && !m.Gone && !v.unreported[id] && !v.workerSuspect(m, at) {
			r.MemoryShadow = append(r.MemoryShadow, memoryShadowHost{Worker: id, Report: m.MemoryShadow})
		}
	}
	snapshot, scan := v.projectPlacement(v.plannerReports(), make(map[plannerRoute]plannerOffer))
	plan := planner.Place(snapshot, v.clock)
	return &efficiencyDiagnostics{report: r, placement: v.placementDiagnostics(plan, scan)}, nil
}

func (q *Queue) publishEfficiencyDiagnostics(d *efficiencyDiagnostics) {
	if d == nil {
		return
	}
	report := d.report
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.efficiencyView == nil || !report.At.Before(q.efficiencyView.At) {
		q.efficiencyView = report
		q.republishReads()
	}
}
