package myce

import (
	"context"
	"encoding/json"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestMemoryPoolReplayBackfill(t *testing.T) {
	for _, tc := range []struct {
		issue                  string
		ram, holder, head, cpu float64
		accelerator, sameCard  bool
	}{
		{"787", 96, 56, 52, 1, false, false},
		{"1966", 24, 6, 16, 2, true, true},
		{"1717", 16, 11, 9, 8, true, false},
	} {
		t.Run(tc.issue, func(t *testing.T) {
			q, clock := fixture(t)
			m := backfillMachine("pooled", tc.ram)
			m.Capabilities = append(m.Capabilities, pooledMemoryCapability)
			m.HostAvailableMemoryGB = tc.ram
			if tc.sameCard {
				m.CapabilityProfile.MemoryLayout = "separate"
				m.Devices[0].UnifiedMemory = false
				m.Devices[0].MemoryMeasured = true
			}
			gpuSpec := func(host float64) Spec {
				s := spec("experiment")
				s.Needs.Platform = Platform{Required: []string{"cuda"}}
				s.Needs.MemoryGB, s.Needs.HostMemoryGB = 4, host
				return s
			}
			machineCheck(t, q, m)
			s := cpuSpec(1, tc.holder)
			if tc.sameCard {
				s = gpuSpec(tc.holder)
			}
			original := submit(t, q, s)
			first := assignedJob(machineCheck(t, q, m))
			if first == nil || first.ID != original.ID {
				t.Fatal("holder was not assigned")
			}
			clock.Advance(time.Second)
			s = cpuSpec(1, tc.head)
			if tc.accelerator {
				s = gpuSpec(tc.head)
			}
			s.Needs.MinHostMemoryGB = tc.head
			head := submit(t, q, s)
			if got := assignedJob(machineCheck(t, q, m, first)); got != nil {
				t.Fatal("head bypassed its current blocker", got.ID)
			}
			clock.Advance(time.Second)
			smallSpec := cpuSpec(1, tc.cpu)
			if tc.sameCard {
				smallSpec.Project = s.Project
			}
			small := submit(t, q, smallSpec)
			admitted := assignedJob(machineCheck(t, q, m, first))
			if tc.issue == "1717" {
				if admitted != nil {
					t.Fatal("CPU demand consumed required RAM")
				}
				peer := machine("alternate", "cpu")
				peer.Capabilities = append(peer.Capabilities, pooledMemoryCapability)
				peer.HostMemoryMeasured, peer.HostAvailableMemoryGB = true, 16
				if got := assignedJob(machineCheck(t, q, peer)); got == nil || got.ID != small.ID {
					t.Fatal("portable CPU work did not take the alternative target")
				}
			} else if admitted == nil || admitted.ID != small.ID || admitted.Memory.RAM.ChargeGB != tc.cpu {
				t.Fatalf("surplus did not admit the expected small job: %+v", admitted)
			}
			if tc.sameCard {
				largeSpec := cpuSpec(1, 7)
				largeSpec.Needs.MinHostMemoryGB, largeSpec.Project = 7, s.Project
				large := submit(t, q, largeSpec)
				if got := assignedJob(machineCheck(t, q, m, first, admitted)); got != nil && got.ID == large.ID {
					t.Fatal("backfill exceeded the head's surplus")
				}
			}
			finish(t, q, first, true)
			var remaining []*Job
			if admitted != nil {
				remaining = append(remaining, admitted)
			}
			if got := assignedJob(machineCheck(t, q, m, remaining...)); got == nil || got.ID != head.ID {
				t.Fatalf("head did not start on release: %+v, %s", got, job(t, q, head.ID).Reason)
			}
		})
	}
}

func TestMemoryPoolMixedFleetKeepsRunningEnvelope(t *testing.T) {
	path, root := filepath.Join(t.TempDir(), "queue.db"), t.TempDir()
	clock := &fakeClock{now: time.Date(2026, 10, 8, 0, 0, 0, 0, time.UTC)}
	q, err := Open(path, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { q.Close() }()
	reopen := func() {
		t.Helper()
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
		next, err := Open(path, root, clock)
		if err != nil {
			t.Fatal(err)
		}
		q = next
	}
	legacy := machine("legacy", "cpu")
	legacy.HostMemoryMeasured, legacy.HostAvailableMemoryGB, legacy.HostMemoryBudgetGB = true, 24, 24
	pooled := machine("pooled", "cpu")
	pooled.HostMemoryMeasured, pooled.HostAvailableMemoryGB, pooled.HostMemoryBudgetGB = true, 24, 24
	pooled.Capabilities = append(pooled.Capabilities, pooledMemoryCapability)
	pooled.Release = &RunningRelease{Version: "candidate"}
	pooled.MemoryContainment = &MemoryContainment{State: "available"}
	s := cpuSpec(1, 4)
	s.Needs.MinHostMemoryGB = 4
	s.RequirementReasons = map[string]string{"host": "data_residency: this fixture checks two worker versions"}
	s.AllowedMachines = []string{legacy.ID}
	old := submit(t, q, s)
	a := assignedJob(machineCheck(t, q, legacy))
	if a == nil || a.ID != old.ID {
		t.Fatal("could not seed running custody")
	}
	envelope := &JobMemoryEnvelope{Basis: "declared", HostGB: 4, LimitHostGB: 4}
	a.Memory, a.MemoryEnvelope = nil, envelope
	if err := q.update(func() error {
		running := q.touchJob(a.ID)
		running.Memory, running.MemoryEnvelope = nil, envelope
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	r := result(a, true)
	if err := q.Started(r); err != nil {
		t.Fatal(err)
	}
	s.AllowedMachines = []string{pooled.ID}
	current := submit(t, q, s)
	b := assignedJob(machineCheck(t, q, pooled))
	if b == nil || b.ID != current.ID || b.Memory == nil || b.Memory.RAM.ChargeGB != 4 {
		t.Fatal("pooled worker did not receive an estimate")
	}

	// Seed the stored format directly so startup must load it before placing work.
	ownerRow := "owners-v2/" + ownersKey(&pooled, "ram").Family + "/ram"
	history := pooledEvidenceKey(a, &legacy)
	if pooledEvidenceKey(b, &pooled) != history {
		t.Fatal("attempts must train the same memory evidence series")
	}
	encodeKey := func(key memoryEvidenceKey) string {
		t.Helper()
		data, err := json.Marshal(key)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	evidenceRows := []struct {
		kind, key, data string
	}{
		{"projection", ownerRow, `{"PeakGB":9,"Window":86400000000000}`},
		{"exact", encodeKey(history), `{"Peaks":[6],"Lower":0}`},
		{"family", encodeKey(history.familyKey()), `{"Peaks":[6],"Lower":0}`},
		{"first", encodeKey(history.platformKey()), `[8]`},
	}
	for _, row := range evidenceRows {
		if _, err := q.db.Exec("INSERT INTO memory_evidence(kind,key,data) VALUES(?,?,?)", row.kind, row.key, []byte(row.data)); err != nil {
			t.Fatal(err)
		}
	}
	sharingHost := sharedUnifiedMachine()
	sharingTarget := sharingHost.Devices[0].machine(sharingHost)
	sharingJob := &Job{Spec: Spec{Project: "fixture", Name: "retained-sharing"}}
	sharing, ok := sharingKey(sharingJob, &sharingTarget)
	if !ok {
		t.Fatal("fixture has no GPU sharing key")
	}
	sharingRow, err := json.Marshal(sharing)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.db.Exec("INSERT INTO gpu_sharing_evidence(key,data) VALUES(?,?)", string(sharingRow),
		[]byte(`{"SoloSeconds":[2],"PairSeconds":6,"Exclusive":true}`)); err != nil {
		t.Fatal(err)
	}
	reopen()
	if hold, _, _ := q.ramOwnersDeduction(&pooled, 24, 0); hold != 9 {
		t.Fatalf("reopened RAM owner hold = %g GiB, want 9", hold)
	}
	loaded := q.currentMemoryEvidence()
	if !loaded.gpuSharing[sharing].Exclusive {
		t.Fatal("reopen lost the exclusive GPU sharing restriction")
	}
	if exact := loaded.exact[history]; !slices.Equal(exact.Peaks, []float64{6}) || exact.Lower != 0 {
		t.Fatalf("reopen changed exact memory evidence: %+v", exact)
	}
	if family := loaded.family[history.familyKey()]; !slices.Equal(family.Peaks, []float64{6}) || family.Lower != 0 {
		t.Fatalf("reopen changed family memory evidence: %+v", family)
	}
	if first := loaded.first[history.platformKey()]; !slices.Equal(first, []float64{8}) {
		t.Fatalf("reopen changed first-run memory evidence: %v", first)
	}
	legacy.Release = &RunningRelease{Version: "v3.1.0-rc.20261123.s087r6.35"}
	submit(t, q, cpuSpec(1, 2))
	reply := machineCheck(t, q, legacy, a)
	if assignedJob(reply) != nil || workerMemoryHold(&legacy).Kind != workerMemoryReleaseReason {
		t.Fatal("previous-release worker received new work")
	}
	uncontained := pooled
	uncontained.MemoryContainment = nil
	if hold := workerMemoryHold(&uncontained); hold == nil || hold.Kind != workerMemoryContainmentReason {
		t.Fatalf("uncontained Linux worker did not receive a typed refusal: %+v", hold)
	}
	stored := job(t, q, old.ID)
	if stored.State != "running" || stored.Attempt != a.Attempt || stored.Session != a.Session || stored.Memory != nil || stored.MemoryEnvelope == nil || stored.MemoryEnvelope.HostGB != 4 {
		t.Fatalf("restart rewrote a running legacy envelope: %+v", stored)
	}
	peak := 8.0
	r.MemoryPeak = &AttemptMemoryPeak{HostGB: &peak}
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	if got := job(t, q, old.ID); got.State != "succeeded" {
		t.Fatalf("legacy result was not accepted: %s", got.State)
	}
	machineCheck(t, q, pooled, b)
	limited := result(b, true)
	constrainedPeak := 10.0
	limited.MemoryPeak = &AttemptMemoryPeak{HostGB: &constrainedPeak, Events: &MemoryEventCounts{Max: 1}}
	if err := q.Complete(limited); err != nil {
		t.Fatal(err)
	}
	reopen()
	persisted := q.currentMemoryEvidence()
	wantPeaks := []float64{6, 8}
	if exact := persisted.exact[history]; !slices.Equal(exact.Peaks, wantPeaks) || exact.Lower != 10 {
		t.Errorf("persisted exact evidence = %+v, want peaks %v and lower bound 10", exact, wantPeaks)
	}
	if family := persisted.family[history.familyKey()]; !slices.Equal(family.Peaks, wantPeaks) || family.Lower != 0 {
		t.Errorf("persisted family evidence = %+v, want peaks %v and lower bound 0", family, wantPeaks)
	}
	w := Worker{Machine: pooled, Clock: clock, HostMemorySource: func(context.Context) (float64, error) { return 24, nil }}
	offered := *a
	w.acceptMemoryOffer(&offered)
	if offered.Memory.RAM.ChargeGB != 4 || offered.Memory.LimitGB != 0 {
		t.Fatalf("old envelope was not interpreted as a soft estimate: %+v", offered.Memory)
	}
	if err := localAttemptAdmission(w, nil, offered); err != nil {
		t.Fatal(err)
	}
}

func TestMemoryPoolUnifiedProductionUsesComparableCompletedPeak(t *testing.T) {
	q, clock := fixture(t)
	m := sharedUnifiedMachine()
	const allowance, previousEstimate, completedPeak = 44, 7.7, 24.4
	m.HostMemoryBudgetGB = allowance
	pool := r5RAM(allowance, allowance)
	r5Check(t, q, m, pool)

	s := sharedSpec("production", 0)
	s.Needs.HostMemoryGB, s.Needs.Memory = 0, "auto"
	target := m.Devices[0].machine(m)
	key := pooledEvidenceKey(&Job{Spec: s}, &target)
	q.currentMemoryEvidence().observeExpected(key, previousEstimate)

	calibration := submit(t, q, s)
	first := r5Start(t, q, r5Check(t, q, m, pool), calibration.ID)
	if first.Memory.RAM.ChargeGB != previousEstimate {
		t.Fatalf("fixture did not start at the previous estimate: %+v", first.Memory)
	}
	// A sampling gap does not erase the observed footprint. It still cannot
	// replace the qualified series used to permit device sharing.
	r5Clean(t, q, first, memoryRunPool{PeakGB: completedPeak}, memoryRunPool{})
	if peaks := q.currentMemoryEvidence().exact[key.v2()].Peaks; !slices.Equal(peaks, []float64{previousEstimate}) {
		t.Fatalf("incomplete measurement qualified sharing: %v", peaks)
	}

	a := submit(t, q, s)
	clock.Advance(time.Second)
	b := submit(t, q, s)
	next := r5Start(t, q, r5Check(t, q, m, pool), a.ID)
	if ram := next.Memory.RAM; ram.ChargeGB != completedPeak || ram.TypicalGB != completedPeak || ram.PriorPeakGB != 0 {
		t.Fatalf("new job did not inherit the comparable completed peak: %+v", ram)
	}
	if got := assignedJob(r5Check(t, q, m, pool, next)); got != nil {
		t.Fatalf("offered overlapping production before measuring the running attempt: %s", got.ID)
	}
	finish(t, q, next, true)
	r5Start(t, q, r5Check(t, q, m, pool), b.ID)
}

func TestUnifiedBackfillKeepsHighestRankedRAMTurn(t *testing.T) {
	q, _ := fixture(t)
	m := sharedUnifiedMachine()
	m.HostMemoryBudgetGB = 100
	m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
	m.HostAvailableMemoryGB = 60
	target := m.Devices[0].machine(m)
	high := sharedSpec("production", 0)
	high.Needs.MinHostMemoryGB = 70
	q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: high}, &target), 70)
	low := sharedSpec("experiment", 5)
	low.Needs.MinHostMemoryGB = 5
	head := submit(t, q, high)
	small := submit(t, q, low)
	pool := r5RAM(100, 60)
	if got := assignedJob(r5Check(t, q, m, pool)); got != nil {
		t.Fatalf("lower-ranked cold work took custody while the head could not fit: %+v", got)
	}
	m.HostAvailableMemoryGB = 100
	next := r5Start(t, q, r5Check(t, q, m, r5RAM(100, 100)), head.ID)
	if got := assignedJob(r5Check(t, q, m, r5RAM(100, 100), next)); got != nil {
		t.Fatalf("exclusive backfill %s was offered beside the head; candidate %s", got.ID, small.ID)
	}
}

// #2829: a raise past the largest pool was charged the pool's free room and
// its launch needed all of it again; the worker's next read was a little
// lower, five times. It launches from what it reached, as a first run does.
func TestReachChargeLaunchesFromWhatItReached(t *testing.T) {
	pools := MemoryPools{KeepGB: 4.4, RAM: memoryPoolEstimate{TypicalGB: 113.41, ChargeGB: 113.41, PriorPeakGB: 62.93,
		Learned: true, Evidence: memoryEstimateEvidence{Level: "reach"}}}
	m := &Machine{}
	if err := (HostRAMGate{RawGB: 117.74}).check(m, pools, true); err != nil {
		t.Fatalf("refused a whole-pool launch with room for what it reached: %v", err)
	}
	if err := (HostRAMGate{RawGB: 60}).check(m, pools, true); err == nil {
		t.Fatal("launched below what it reached")
	}
}
