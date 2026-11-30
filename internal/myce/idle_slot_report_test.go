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
