package myce

import (
	"math"
	"testing"
	"time"
)

func TestRAMOwnersLapseWithIncompleteFootprint(t *testing.T) {
	q, clock := fixture(t)
	const total, allowance, peak = 62.65922546386719, 47.183, 38.81218491489365
	const keep, raw, charge, pending = 4.0, 49.57, 3.494, .023
	const firstCharge, secondCharge = 7.632, 4.079
	m := r5Machine(allowance)
	m.CapabilityProfile.SystemMemoryBytes = uint64(math.Round(total * (1 << 30)))
	var running []*Job
	var previousSession string
	check := func(free, owners float64, hasFootprint, physical bool, age time.Duration) Reply {
		t.Helper()
		p := r5RAM(allowance, free-keep)
		p.KeepGB, p.OwnersGB = keep, owners
		c := Checkin{Machine: m, period: 6 * time.Hour, AttemptProtocol: keyedAttemptProtocol,
			Fresh: previousSession != "", PreviousSession: previousSession}
		c.Machine.HostAvailableMemoryGB = free - keep
		if physical {
			c.Machine.MemoryObservation = &HostMemoryObservation{TotalGB: total, UsedGB: total - free, ReserveGB: keep}
			c.Machine.HostRAMGate = &HostRAMGate{RawGB: free}
		} else {
			p.FreeGB = nil
		}
		for _, run := range running {
			size := run.Spec.Needs.HostMemoryGB
			attempt := MemoryShadowAttempt{ID: run.ID, Attempt: run.Attempt, ExpectedGB: size}
			if hasFootprint {
				attempt.FootprintGB = shadowGB(size - pending)
			}
			p.Attempts = append(p.Attempts, attempt)
			c.Attempts = append(c.Attempts, AttemptReport{
				Execution: Execution{ID: run.ID, Attempt: run.Attempt}, Session: run.Session, Started: true,
				CurrentHostMemory: &CurrentHostMemory{NonreclaimableGB: size - pending},
			})
			if c.Machine.HostRAMGate != nil {
				c.Machine.HostRAMGate.HeldGB += size
				c.Machine.HostRAMGate.PendingGB += pending
			}
		}
		p.sum()
		c.Machine.MemoryShadow = &MemoryShadowReport{Pools: []MemoryShadowPool{p}, stopForecast: true, sampleAge: age}
		reply, err := q.Checkin(c)
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	terms := func() *HostMemoryTerms {
		t.Helper()
		snapshot, err := q.snapshot(true)
		if err != nil {
			t.Fatal(err)
		}
		return snapshot.Machines[0].HostMemory
	}
	check(raw, 0, true, true, 0)
	first := submit(t, q, cpuSpec(1, charge))
	holder := r5Start(t, q, check(raw, 0, true, true, 0), first.ID)
	running = append(running, holder)
	key := ownersKey(&m, "ram")
	if err := q.update(func() error {
		q.stagedMemoryEvidence().writeOwners(key, memoryOwnersHold{PeakGB: peak, Window: firstOwnersWindow})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, sample := range []struct {
		owners   float64
		complete bool
		source   string
		wantRoom float64
	}{
		{11.218, true, "attributed", min(raw-keep-pending, allowance-charge) - (peak - 11.218)},
		{0, true, "physical_peak_bound", total - keep - peak - charge},
		{0, false, "physical_peak_bound", total - keep - peak - charge},
	} {
		clock.Advance(time.Second)
		check(raw, sample.owners, sample.complete, true, 0)
		got := terms()
		if got == nil || got.OwnersWindow == nil {
			t.Fatalf("missing host RAM evidence: %+v", got)
		}
		if got.OwnersPeakGB != peak ||
			got.OwnersWindow.Source != sample.source || got.OwnersWindow.WindowState != "observing" ||
			math.Abs(got.RoomGB-sample.wantRoom) > .001 || math.Abs(got.PendingGB-pending) > .001 ||
			got.RoomGB < firstCharge+secondCharge {
			t.Fatalf("fresh RAM falls short or lacks evidence: %+v, window %+v", got, got.OwnersWindow)
		}
	}

	// Both reference jobs fit through actual admission with incomplete footprints.
	a := submit(t, q, cpuSpec(1, firstCharge))
	aRun := r5Start(t, q, check(raw, 0, false, true, 0), a.ID)
	running = append(running, aRun)
	b := submit(t, q, cpuSpec(1, secondCharge))
	bRun := r5Start(t, q, check(raw, 0, false, true, 0), b.ID)
	finish(t, q, aRun, true)
	finish(t, q, bRun, true)
	finish(t, q, holder, true)
	running = nil

	// Two low samples establish six hours. A stale sample is no evidence
	// for either deduction or expiry, and cannot advance the stored clock.
	clock.Advance(6 * time.Hour)
	check(raw, 0, true, true, 0)
	clock.Advance(time.Minute)
	check(raw, 0, true, true, 12*time.Hour)
	got := terms()
	if got.OwnersWindow.Source != "unavailable" || got.OwnersWindow.WindowState != "paused" ||
		got.OwnersWindow.BelowPeakSeconds != (6*time.Hour+2*time.Second).Seconds() || got.OwnersHoldGB != peak {
		t.Fatalf("stale reading altered the deduction or proof: %+v, window %+v", got, got.OwnersWindow)
	}

	q = reopenCancellationQueue(t, q, clock)
	clock.Advance(time.Minute)
	previousSession, m.Session = m.Session, "upgraded"
	check(raw, 0, false, false, 0)
	previousSession = ""
	if got := terms().OwnersWindow; got.WindowState != "paused" || got.BelowPeakSeconds < (6*time.Hour).Seconds() {
		t.Fatalf("restart and upgrade discarded proof: %+v", got)
	}
	clock.Advance(time.Minute)
	check(raw, 0, true, true, 0)
	if got := terms().OwnersWindow; got.WindowState != "observing" ||
		got.BelowPeakSeconds != (6*time.Hour+2*time.Second).Seconds() {
		t.Fatalf("resume counted the gap: %+v", got)
	}

	// Wait for both sustained evidence and a fresh sample to complete the
	// original window. An above-capacity job remains queued until it lapses.
	s := cpuSpec(1, 24)
	s.Needs.MinHostMemoryGB = 24
	j := submit(t, q, s)
	for range 2 {
		clock.Advance(6 * time.Hour)
		if got := assignedJob(check(raw, 0, true, true, 0)); got != nil {
			t.Fatalf("job offered before 24 hours of proof: %s", got.ID)
		}
	}
	clock.Advance(6 * time.Hour)
	run := r5Start(t, q, check(raw, 0, true, true, 0), j.ID)
	if h := q.currentMemoryEvidence().owners[key]; h.PeakGB != 0 || !h.LapsedAt.Equal(clock.Now()) {
		t.Fatalf("owners' hold did not lapse on sustained evidence: %+v", h)
	}
	if got := terms().OwnersWindow; got.WindowState != "lapsed" {
		t.Fatalf("status did not report the lapse: %+v", got)
	}
	finish(t, q, run, true)

	// Once actual external use reaches the old peak, the live reading
	// protects admission on that check-in and the hold returns for the next.
	clock.Advance(time.Second)
	check(total-peak, peak, true, true, 0)
	if got := terms(); got.OwnersPeakGB != peak || got.RoomGB >= 24 || got.OwnersWindow.WindowState != "waiting_below_peak" {
		t.Fatalf("returning external spike failed to restore the hold: %+v, window %+v", got, got.OwnersWindow)
	}
	clock.Advance(time.Second)
	check(raw, 0, true, true, 0)
	if got := terms(); got.OwnersHoldGB <= 0 || got.RoomGB >= 24 ||
		got.OwnersWindow.WindowSeconds != (2*firstOwnersWindow).Seconds() {
		t.Fatalf("hold back-off was not applied after the spike: %+v, window %+v", got, got.OwnersWindow)
	}

	clock.Advance(time.Hour)
	check(raw, 0, false, true, 0)
	clock.Advance(time.Second)
	check(total-peak-1, 0, false, true, 0)
	if got := terms().OwnersWindow; got.WindowState != "paused" || got.BelowPeakSeconds != time.Hour.Seconds() {
		t.Fatalf("ambiguous high physical use erased proven time: %+v", got)
	}
	clock.Advance(time.Second)
	check(total-peak-1, peak+1, true, true, 0)
	if got := terms().OwnersWindow; got.WindowState != "waiting_below_peak" || got.BelowPeakSeconds != 0 {
		t.Fatalf("confirmed high owners' use did not clear the window: %+v", got)
	}

	// A worker's raw gate is enough to bound the hold when it has neither
	// a shadow report nor a per-process observation, including during rollout.
	clock.Advance(time.Second)
	m.HostAvailableMemoryGB = raw - keep
	m.HostRAMGate = &HostRAMGate{RawGB: raw}
	if _, err := q.Checkin(Checkin{Machine: m, period: 6 * time.Hour, AttemptProtocol: keyedAttemptProtocol}); err != nil {
		t.Fatal(err)
	}
	if got := terms(); got.OwnersWindow.Source != "physical_peak_bound" ||
		got.OwnersWindow.WindowState != "observing" || math.Abs(got.RoomGB-(total-keep-peak)) > .001 {
		t.Fatalf("raw gate lost the bound or its keep: %+v, window %+v", got, got.OwnersWindow)
	}
}
