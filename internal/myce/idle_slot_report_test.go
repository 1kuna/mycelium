package myce

import (
	"context"
	"testing"
	"time"
)

func TestIdleSlotReadClipsExactWindowAndLabelsStaleInventory(t *testing.T) {
	q, _ := fixture(t)
	m := cpuMachine("worker", "host", "cpu", 8, 32)
	series := slotIdleSeries(&m)
	fit := idleSeries{fitSeries, "job"}
	h := &idleHistory{db: q.idleHistory.db, allow: 1 << 20}
	// The cut crosses midnight during a single retained observation.
	start := time.Date(2026, 10, 1, 23, 15, 0, 0, time.UTC)
	since := start.Add(90 * time.Minute)
	stop := since.Add(45 * time.Minute)
	stale := unknownIdleObservation(series, "cpu", idleStaleInventory)
	waiting := idleObservation{
		HostIdleEvidence: HostIdleEvidence{Class: "cpu", State: cardIdleWorkWaiting, Reason: "memory"},
		validUntil:       stop, inventoryUntil: stop,
		slot: SlotRefusal{Predicate: predicateSlotHostMemory, Source: "target_resources", WouldFit: fitOwnCharge},
	}
	next := map[idleSeries]idleObservation{series: waiting, fit: {
		HostIdleEvidence: HostIdleEvidence{State: fitOwnCharge}, validUntil: stop,
	}}
	h.observe(1, start, next, true)
	h.observe(2, stop.Add(time.Hour), map[idleSeries]idleObservation{series: stale}, true)
	h.observe(3, stop.Add(2*time.Hour), h.previous, true)
	ctx := context.Background()
	if err := h.persist(ctx, append(h.closed, h.open[series]), h.allow); err != nil {
		t.Fatal(err)
	}
	through := since.Add(idleReportWindow)
	r, err := q.slotReport(ctx, since, through, true)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Since.Equal(since) || !r.Through.Equal(through) || len(r.Cards) != 1 || len(r.Intervals) != 3 {
		t.Fatalf("incorrect 168-hour window: %+v", r)
	}
	c := r.Cards[0]
	if r.IdleCardHoursWhileWait != .75 || r.UnknownCardHours != 167.25 || c.IdleByReason["memory"] != .75 ||
		c.UnknownByReason[idleStaleInventory] != 2 || c.UnknownByReason[idleMissingReport] != 165.25 {
		t.Fatalf("unexpected boundary totals: %+v", c)
	}
	if row := r.Intervals[0]; !row.Start.Equal(since) || !row.End.Equal(stop) || row.Predicate != predicateSlotHostMemory {
		t.Fatalf("first interval not clipped with its refusal: %+v", row)
	}
	if len(r.WouldFit) != 1 || r.WouldFit[0].JobHours != .75 || r.WouldFit[0].Episodes != 0 {
		t.Fatalf("would-fit did not clip at the same boundary: %+v", r.WouldFit)
	}

	if err := h.persist(ctx, nil, h.open[series].size()); err != nil {
		t.Fatal(err)
	}
	r, err = q.slotReport(ctx, since, through, false)
	if err != nil {
		t.Fatal(err)
	}
	if h.retained != h.open[series].size() || r.IdleCardHoursWhileWait != 0 || r.UnknownCardHours != 168 || len(r.Intervals) != 0 {
		t.Fatalf("byte pruning or summary projection failed: %+v (%d retained)", r, h.retained)
	}
}

func TestEfficiencyNumbersUseMeasuredSlotHours(t *testing.T) {
	start := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	report := &UtilizationReport{}
	accelerator := &CardUtilization{Platform: "fake", Hours: map[string]float64{}}
	cpu := &CardUtilization{Platform: "cpu", Hours: map[string]float64{}}
	for _, span := range []struct {
		card     *CardUtilization
		state    string
		activity string
		hours    time.Duration
	}{
		{accelerator, cardIdleWorkWaiting, slotIdle, 2 * time.Hour},
		{accelerator, cardBusy, slotRunning, 3 * time.Hour},
		{accelerator, cardBusy, slotProduction, 4 * time.Hour},
		{accelerator, cardUnknown, "", time.Hour},
		{cpu, cardIdleWorkWaiting, slotIdle, time.Hour},
	} {
		until := start.Add(span.hours)
		if err := report.addSlot(context.Background(), span.card, start, until, span.state, "", SlotRefusal{Activity: span.activity}, false); err != nil {
			t.Fatal(err)
		}
		start = until
	}
	report.Cards = []CardUtilization{*accelerator, *cpu}
	efficiency := &EfficiencyReport{Utilization: report, Restrictions: []ProjectRestrictions{{Project: "test", UnjustifiedHostPins: 3}}}
	metrics := efficiency.efficiencyMetrics()
	if metrics.IdleCompatibleGPUHours == nil || *metrics.IdleCompatibleGPUHours != 2 ||
		metrics.NonProductionGPUBusyShare == nil || *metrics.NonProductionGPUBusyShare != .6 || metrics.UnjustifiedHostPins != 3 {
		t.Fatalf("expected two idle GPU-hours, three named-host jobs and 60%% non-production occupation: %+v", metrics)
	}
	efficiency.Metrics = &metrics
	lines := efficiency.EfficiencyLines("")
	if len(lines) != 3 || lines[0] != "2.0 idle GPU-hours while compatible work waited" ||
		lines[1] != "3 jobs naming a machine without a qualifying placement reason" ||
		lines[2] != "60.0% GPU busy share outside production activity" {
		t.Fatal(lines)
	}
	// Older queues return slot totals and restrictions without activity spans.
	efficiency.Metrics = nil
	report.nonProductionHours, report.nonProductionBusyHours = 0, 0
	legacy := efficiency.EfficiencyLines("")
	if legacy[0] != lines[0] || legacy[1] != lines[1] || legacy[2] != "unknown GPU busy share outside production activity" {
		t.Fatal(legacy)
	}
}
