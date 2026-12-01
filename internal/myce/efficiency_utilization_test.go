package myce

import (
	"encoding/json"
	"math"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// A two-card host with one attempt on card 0 and RAM-refused compatible
// demand: card 1 is idle while work waits, the refusal is a memory wait, and
// the job fits once the holder is charged at its measured peak (#2183).
func TestUtilizationCountsIdleCardBesideBusyOne(t *testing.T) {
	q, clock := fixture(t)
	q.evidenceMaintenance.capacity = idleTestCapacity
	setStatusTestCapacity(q)
	m := m3Machine()
	holderSpec := spec("experiment")
	holderSpec.Needs.MemoryGB, holderSpec.Needs.HostMemoryGB = 4, 20
	holderSpec.Needs.GPU = &GPUSelection{Devices: []string{"0"}}
	submit(t, q, holderSpec)
	holder := assignedJob(machineCheck(t, q, m))
	if holder == nil {
		t.Fatal("holder not assigned")
	}
	if err := q.Started(result(holder, false)); err != nil {
		t.Fatal(err)
	}
	demandSpec := spec("experiment")
	demandSpec.Name = "demand"
	// Require a fixed floor so first-run sizing cannot shrink the demand
	// to fit before the measured-fit counterfactual is evaluated.
	demandSpec.Needs.MemoryGB, demandSpec.Needs.MinHostMemoryGB = 4, 16
	demand := submit(t, q, demandSpec)
	// The holder has measurably used 3 GiB at its peak; the ledger still
	// reserves the rest of its 20 GiB charge as pending growth.
	m.HostAvailableMemoryGB = 24
	measure := func() {
		t.Helper()
		if got := assignedJob(machineCheck(t, q, m, holder)); got != nil {
			t.Fatal("demand admitted at its charge", got.ID)
		}
		if err := q.update(func() error {
			q.hostMemorySamples[m.ID][jobKey(*q.s.Jobs[holder.ID])] = hostMemorySample{id: clock.Now().UnixNano(), at: clock.Now(), receivedAt: clock.Now(), gb: 3, footprintGB: 3, peakGB: 3, growthObserved: true, started: true}
			q.refreshHostMemory()
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := q.Tick(); err != nil {
			t.Fatal(err)
		}
	}
	// Observations hold only while inventory is fresh; maintenance observes
	// far more often than the loss timeout.
	measure()
	clock.Advance(30 * time.Second)
	measure()
	const half = 30.0 / 3600

	if hold := q.waitHold(q.s.Jobs[demand.ID]); hold == nil || hold.Kind != memoryWaitReason {
		t.Fatalf("RAM refusal beside a busy card is not a memory wait: %+v reason=%q", hold, q.waitReason(q.s.Jobs[demand.ID]))
	}
	report := readEfficiencyForIdle(t, q)
	r := report.Utilization
	if r == nil {
		t.Fatal("no utilization section")
	}
	var idle, busy *CardUtilization
	for i := range r.Cards {
		switch r.Cards[i].Device {
		case "0":
			busy = &r.Cards[i]
		case "1":
			idle = &r.Cards[i]
		}
	}
	if idle == nil || busy == nil {
		t.Fatalf("cards=%+v", r.Cards)
	}
	if idle.IdleWouldFit[fitHolderGrowth] != half || idle.IdleByReason["memory"] != half ||
		idle.Hours[cardIdleWorkWaiting] != half || idle.Current != cardIdleWorkWaiting {
		t.Fatalf("idle card=%+v", idle)
	}
	if busy.Hours[cardBusyWorkWaiting] != half || busy.Hours[cardIdleWorkWaiting] != 0 {
		t.Fatalf("busy card=%+v", busy)
	}
	if r.IdleCardHoursWhileWait != half {
		t.Fatalf("idle card-hours=%v", r.IdleCardHoursWhileWait)
	}
	if idle.UnknownByReason[idleMissingReport] != idle.Hours[cardUnknown] ||
		math.Abs(idle.Hours[cardUnknown]+half-168) > 1e-9 {
		t.Fatalf("unknown=%v total=%v", idle.Hours[cardUnknown], r.UnknownCardHours)
	}
	var fit *WouldFitRow
	for i := range r.WouldFit {
		if r.WouldFit[i].Blocker == fitHolderGrowth {
			fit = &r.WouldFit[i]
		}
	}
	if fit == nil || fit.Episodes != 1 || fit.JobHours != half {
		t.Fatalf("would-fit=%+v", r.WouldFit)
	}
	status := readStatusOptions(t, q, "?sections=idle")
	if !reflect.DeepEqual(status.Idle.Slots, r) {
		t.Fatalf("idle status and efficiency differ: %+v vs %+v", status.Idle.Slots, r)
	}

}

// A demand that does not fit even with holders at their measured peaks is a
// real limit: it is counted idle-while-waiting but never as would-fit.
func TestUtilizationRealLimitIsNotWouldFit(t *testing.T) {
	q, clock := fixture(t)
	q.evidenceMaintenance.capacity = idleTestCapacity
	setStatusTestCapacity(q)
	m := m3Machine()
	holderSpec := spec("experiment")
	holderSpec.Needs.MemoryGB, holderSpec.Needs.HostMemoryGB = 4, 20
	holderSpec.Needs.GPU = &GPUSelection{Devices: []string{"0"}}
	submit(t, q, holderSpec)
	holder := assignedJob(machineCheck(t, q, m))
	if err := q.Started(result(holder, false)); err != nil {
		t.Fatal(err)
	}
	demandSpec := spec("experiment")
	demandSpec.Needs.MemoryGB, demandSpec.Needs.MinHostMemoryGB = 4, 30
	submit(t, q, demandSpec)
	m.HostAvailableMemoryGB = 13 // The holder really uses 19 GiB.
	for range 2 {
		machineCheck(t, q, m, holder)
		if err := q.update(func() error {
			q.hostMemorySamples[m.ID][jobKey(*q.s.Jobs[holder.ID])] = hostMemorySample{id: clock.Now().UnixNano(), at: clock.Now(), receivedAt: clock.Now(), gb: 19, footprintGB: 19, peakGB: 19, growthObserved: true, started: true}
			q.refreshHostMemory()
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := q.Tick(); err != nil {
			t.Fatal(err)
		}
		clock.Advance(20 * time.Second)
	}
	report := readEfficiencyForIdle(t, q)
	r := report.Utilization
	if r == nil || len(r.WouldFit) != 0 || r.IdleCardHoursWhileWait == 0 {
		t.Fatalf("real limit counted as would-fit: %+v", r)
	}
}

func readEfficiencyForIdle(t *testing.T, q *Queue) EfficiencyReport {
	t.Helper()
	req := httptest.NewRequest("GET", "/api/efficiency", nil)
	req.Header.Set("Authorization", "Bearer test")
	w := httptest.NewRecorder()
	API{Queue: q, Token: "test"}.Handler().ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatalf("efficiency: %d %s", w.Code, w.Body.String())
	}
	var r EfficiencyReport
	if err := json.Unmarshal(w.Body.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	return r
}

// Project usage rows carry no occupancy: a project has no observed-time
// denominator, so the field was always zero (#2184).
func TestUsageProjectRowsHaveNoBusyPercent(t *testing.T) {
	data, err := json.Marshal(UsageReport{Projects: []ProjectUsage{{Name: "p", GPUHours: 1}}, Daily: []DailyUsage{{Date: "2026-11-26", Project: "p", GPUHours: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "busy_percent") {
		t.Fatal(string(data))
	}
}
