package myce

import (
	"context"
	"fmt"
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
	var v *Queue
	var err error
	if index := q.publishedReads.Load(); index != nil && !q.unpublishedRecords() {
		v, err = index.capture.readQueue(ctx, "", at, nil)
		if err == nil {
			v.observationLive = v.records.live
		}
	} else {
		v, _, err = q.captureObservation("", ctx)
	}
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
	snapshot, scan := v.buildPlacement(v.plannerReports(), make(map[plannerRoute]plannerOffer))
	plan := planner.Place(snapshot, v.clock)
	return &efficiencyDiagnostics{report: r, placement: v.placementDiagnostics(snapshot, plan, scan)}, nil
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

type EfficiencyMetrics struct {
	IdleCompatibleGPUHours    *float64 `json:"idle_compatible_gpu_hours"`
	UnjustifiedHostPins       int      `json:"unjustified_host_pins"`
	NonProductionGPUBusyShare *float64 `json:"non_production_gpu_busy_share"`
}

func (r *EfficiencyReport) efficiencyMetrics() EfficiencyMetrics {
	var m EfficiencyMetrics
	for _, p := range r.Restrictions {
		m.UnjustifiedHostPins += p.UnjustifiedHostPins
	}
	if u := r.Utilization; u != nil {
		var idle, observed float64
		for _, c := range u.Cards {
			if c.Platform == "cpu" {
				continue
			}
			for state, hours := range c.Hours {
				if state != cardUnknown {
					observed += hours
				}
			}
			idle += c.Hours[cardIdleWorkWaiting]
		}
		if observed > 0 {
			m.IdleCompatibleGPUHours = &idle
		}
		if u.nonProductionHours > 0 {
			share := u.nonProductionBusyHours / u.nonProductionHours
			m.NonProductionGPUBusyShare = &share
		}
	}
	return m
}

func (r *EfficiencyReport) EfficiencyLines(project string) []string {
	idle, pins, busy := "unknown", "unknown", "unknown"
	if r != nil && r.Metrics != nil {
		metrics := r.Metrics
		if hours := metrics.IdleCompatibleGPUHours; hours != nil {
			idle = fmt.Sprintf("%.1f", *hours)
		}
		count := metrics.UnjustifiedHostPins
		if project != "" {
			count = 0
			for _, p := range r.Restrictions {
				if p.Project == project {
					count = p.UnjustifiedHostPins
					break
				}
			}
		}
		pins = fmt.Sprint(count)
		if share := metrics.NonProductionGPUBusyShare; share != nil {
			busy = fmt.Sprintf("%.1f%%", *share*100)
		}
	}
	return []string{idle + " idle GPU-hours while compatible work waited",
		pins + " jobs naming a machine without a qualifying placement reason",
		busy + " GPU busy share outside production activity"}
}
