package myce

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func seedPoolReplay(q *Queue, job *Job, m *Machine, pool string, typical, charge float64) {
	key := pooledEvidenceKey(job, m)
	key.Pool = pool
	e := q.memoryEvidence.stage()
	for i := 0; i < 9; i++ {
		family := key
		family.Family, family.Exact = fmt.Sprintf("family-%d", i), fmt.Sprintf("exact-%d", i)
		peak := typical
		if i == 8 {
			peak = charge
		}
		e.observe(memoryEvidencePoint{Key: family, Peak: peak})
	}
	q.memoryEvidence = e
}

func TestMemoryPoolExplicitLimitBoundsCharge(t *testing.T) {
	for _, limit := range []float64{2, 64, 120} {
		q, _ := fixture(t)
		m := cpuMachine("worker", "host", "cpu", 8, 96)
		m.Devices = []MachineDevice{}
		m.Capabilities = append(m.Capabilities, pooledMemoryCapability)
		m.HostMemoryBudgetGB = 96
		s := cpuSpec(1, 4)
		s.MemoryLimitGB = &limit
		j := submit(t, q, s)
		run := assignedJob(machineCheck(t, q, m))
		if run == nil || run.ID != j.ID || run.Memory == nil {
			t.Fatalf("job with limit %.0f GiB was not admitted: %s", limit, job(t, q, j.ID).Reason)
		}
		if want := min(4, limit); run.Memory.RAM.ChargeGB != want || run.Memory.LimitGB != limit {
			t.Fatalf("limit %.0f GiB: got charge %.0f and limit %.0f GiB, want charge %.0f GiB", limit, run.Memory.RAM.ChargeGB, run.Memory.LimitGB, want)
		}
	}
}

func TestMemoryPoolChargeAboveAllowance(t *testing.T) {
	for _, tc := range []struct {
		name, backend           string
		typical, charge, budget float64
	}{
		{"cold Metal", "metal", 3, 5.651, 5.618},
		{"Darwin CPU", "cpu", 6, 14.560, 13.212},
		{"typical exceeds allowance", "metal", 6, 7, 5.618},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			s := cpuSpec(1, 0)
			s.Needs.Memory = "auto"
			m := cpuMachine("small", "small", tc.backend, 8, 2)
			m.CapabilityProfile.OS, m.CapabilityProfile.Arch = "darwin", "arm64"
			m.HostMemoryBudgetGB = tc.budget
			m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
			if tc.backend == "metal" {
				m.UnifiedMemory = true
				m.CapabilityProfile.MemoryLayout = "unified"
				s.Needs.Platform = Platform{Required: []string{"metal"}}
			} else {
				s.Needs.Platform = Platform{Required: []string{"cpu"}}
			}
			seedPoolReplay(q, &Job{Spec: s}, &m, "ram", tc.typical, tc.charge)
			machineCheck(t, q, m)
			demand := submit(t, q, s)
			if got := assignedJob(machineCheck(t, q, m)); got != nil {
				t.Fatal("admitted below the typical estimate", got.ID)
			}
			stored, err := q.jobSnapshot(demand.ID)
			if err != nil || stored.Hold == nil || stored.Starts != 0 {
				t.Fatalf("queued receipt = %+v, %v", stored, err)
			}
			if tc.typical > tc.budget {
				if stored.Hold.Kind != "needs_you" || stored.DiagnosticCode != "memory_capacity" || stored.Hold.Owner != ownerConsumer ||
					!strings.Contains(stored.Hold.Detail, "typical 6.000 GiB") ||
					!strings.Contains(stored.Hold.Detail, "host allowance 5.618 GiB") {
					t.Fatalf("permanent pool shortage = %+v", stored.Hold)
				}
				return
			}
			if stored.Hold.Kind != memoryWaitReason || stored.Hold.Owner != ownerQueue ||
				!strings.Contains(stored.Hold.Detail, "2.00 GiB available") {
				t.Fatalf("temporary physical shortage = %+v", stored.Hold)
			}
			// Room reaches the typical estimate but remains below the original
			// platform charge. Both the queue and worker must admit it now.
			m.HostAvailableMemoryGB = tc.typical + 0.25
			offered := assignedJob(machineCheck(t, q, m))
			if offered == nil || offered.ID != demand.ID || offered.Attempt != 1 ||
				offered.Memory.RAM.ChargeGB != tc.typical || offered.Memory.RAM.Evidence.Level != "platform" {
				t.Fatalf("admission with typical room = %+v", offered)
			}
			w := Worker{Machine: m, Clock: clock, HostMemorySource: func(context.Context) (float64, error) {
				return m.HostAvailableMemoryGB, nil
			}}
			if err := localAttemptAdmission(w, nil, *offered, nil); err != nil {
				t.Fatal(err)
			}
			if limit, err := w.jobCeilingBytes(*offered); limit != 0 || err != nil {
				t.Fatalf("estimate set a kill limit: %d, %v", limit, err)
			}
		})
	}
}

func TestMemoryPoolUnifiedAcceleratorLearnsBeforeSharing(t *testing.T) {
	q, clock := fixture(t)
	m := sharedUnifiedMachine()
	checkMemory := func(runs ...*Job) Reply {
		return r5Check(t, q, m, r5RAM(112, 90), runs...)
	}
	checkMemory()
	known := sharedSpec("experiment", 2)
	cold := sharedSpec("experiment", 0)
	cold.Name, cold.Needs.HostMemoryGB, cold.Needs.Memory = "cold", 0, "auto"
	e := q.currentMemoryEvidence()
	target := m.Devices[0].machine(m)
	e.observeExpected(pooledEvidenceKey(&Job{Spec: known}, &target), 23)
	holder := submit(t, q, known)
	first := assignedJob(checkMemory())
	if first == nil || first.ID != holder.ID {
		t.Fatal("fixture did not admit holder")
	}
	waiter := submit(t, q, cold)
	if got := assignedJob(checkMemory(first)); got != nil {
		t.Fatal("a platform prior was used to share uncontained RAM", got.ID)
	}
	finish(t, q, first, true)
	second := assignedJob(checkMemory())
	if second == nil || second.ID != waiter.ID || second.Memory.Card != nil ||
		!second.Memory.RAM.Alone || second.Memory.RAM.Evidence.Level != "platform" {
		t.Fatalf("cold work could not learn on an idle pool: %+v", second)
	}
	w := sharedWorker(m, clock)
	if err := localAttemptAdmission(w, []Job{*first}, *second, nil); err == nil {
		t.Fatal("launch gate allowed a concurrent attempt")
	}
	if err := localAttemptAdmission(w, nil, *second, nil); err != nil {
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

func TestMemoryPoolColdDiscreteCardAndSharedRAM(t *testing.T) {
	q, _ := fixture(t)
	m := m3Machine()
	m.HostMemoryBudgetGB, m.HostAvailableMemoryGB = 12, 12
	cold := func(name, id string) Spec {
		s := spec("experiment")
		s.Name, s.Needs.MemoryGB, s.Needs.Memory = name, 0, "auto"
		s.Needs.Platform = Platform{Required: []string{"fake"}}
		s.Needs.GPU = &GPUSelection{Devices: []string{id}}
		s.RequirementReasons = map[string]string{"device": "architecture: exercise the selected physical test target"}
		return s
	}
	s := cold("holder", "0")
	s.Needs.HostMemoryGB = 2
	holder := submit(t, q, s)
	first := assignedJob(machineCheck(t, q, m))
	if first == nil || first.ID != holder.ID || !first.Memory.Card.Alone {
		t.Fatalf("missing cold-card holder: %+v", first)
	}
	waiter := submit(t, q, cold("same-card", "0"))
	if offered := assignedJob(machineCheck(t, q, m, first)); offered != nil {
		t.Fatal("cold work joined an occupied discrete card", offered.ID)
	}
	stored, err := q.jobSnapshot(waiter.ID)
	if err != nil || stored.Hold == nil || stored.DiagnosticCode != "memory_pool_custody" || stored.Hold.Owner != ownerQueue ||
		!strings.Contains(stored.Hold.Detail, first.ID) {
		t.Fatalf("occupied card receipt = %+v, %v", stored.Hold, err)
	}
	other := submit(t, q, cold("other-card", "1"))
	second := assignedJob(machineCheck(t, q, m, first))
	if second == nil || second.ID != other.ID || !slices.Equal(second.AllocatedDevices, []string{"1"}) ||
		!second.Memory.Card.Alone || second.Memory.RAM.Alone {
		t.Fatalf("cold card incorrectly required the host to itself: %+v", second)
	}
	finish(t, q, first, true)
	if offered := assignedJob(machineCheck(t, q, m, second)); offered == nil || offered.ID != waiter.ID {
		t.Fatalf("card waiter did not start when its holder released: %+v", offered)
	}
}

func TestMemoryPoolReplay1967(t *testing.T) {
	for _, seeded := range []bool{false, true} {
		t.Run(fmt.Sprint("history=", seeded), func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("pooled-cpu", "cpu")
			m.Capabilities = append(m.Capabilities, pooledMemoryCapability)
			m.HostMemoryMeasured, m.HostAvailableMemoryGB, m.HostMemoryBudgetGB = true, 16, 24
			m.MemoryEnforcement = cgroupMemoryEnforcement
			s := cpuSpec(1, 0)
			s.Needs.Memory, s.Priority, s.Class = "auto", "production", "production"
			s.StartWindow = "2m"
			if seeded {
				seedPoolReplay(q, &Job{Spec: s}, &m, "ram", 1, 3)
			}
			machineCheck(t, q, m)
			queued := submit(t, q, s)
			run := assignedJob(machineCheck(t, q, m))
			if run == nil || run.ID != queued.ID || run.Attempt != 1 || run.Memory == nil || run.Memory.RAM.Alone == seeded {
				t.Fatalf("first attempt = %+v, queued = %s", run, job(t, q, queued.ID).Reason)
			}
			w := Worker{Machine: m, Clock: clock, HostMemorySource: func(context.Context) (float64, error) { return 16, nil }}
			if err := localAttemptAdmission(w, nil, *run, nil); err != nil {
				t.Fatal(err)
			}
			limit, err := w.jobCeilingBytes(*run)
			if err != nil || limit != 0 {
				t.Fatalf("estimated RAM became a ceiling: %d %v", limit, err)
			}
			a, err := fakeCeilings(t).createAttempt("short-cpu", limit, 0, true)
			if err != nil {
				t.Fatal(err)
			}
			b, err := os.ReadFile(filepath.Join(a.path, "memory.max"))
			if err != nil || string(b) != "max" {
				t.Fatalf("attempt memory.max = %q, %v", b, err)
			}
			r := result(run, true)
			if err := q.Started(r); err != nil {
				t.Fatal(err)
			}
			peak := 31.8 / 1024
			r.MemoryPeak = &AttemptMemoryPeak{HostGB: &peak}
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			key := pooledEvidenceKey(run, &m)
			if learned := q.memoryEvidence.exact[key].Peaks; len(learned) != 1 || learned[0] != peak {
				t.Fatalf("payload peak wasn't learned: %v", learned)
			}
		})
	}
}

func TestMemoryPoolReplay1970(t *testing.T) {
	for _, shortage := range []bool{false, true} {
		t.Run(fmt.Sprint("shortage=", shortage), func(t *testing.T) {
			q, clock, m, _ := gpuHostFixture(t)
			m.Capabilities = append(m.Capabilities, pooledMemoryCapability)
			m.HostAvailableMemoryGB, m.HostMemoryBudgetGB = 16.9, 24
			m.Devices[0].MemoryMode, m.Devices[0].MemoryMeasured = "fixed", false
			s := spec("production")
			s.Needs = ResourceNeeds{Memory: "auto", Platform: Platform{Required: []string{"xpu"}}}
			s.StartWindow = "2m"
			card := m.Devices[0].machine(m)
			seedPoolReplay(q, &Job{Spec: s}, &card, "ram", 6.3, 7)
			machineCheck(t, q, m)
			queued := submit(t, q, s)
			run := assignedJob(machineCheck(t, q, m))
			if run == nil || run.ID != queued.ID || run.Memory == nil || run.Memory.RAM.ChargeGB != 7 {
				t.Fatalf("first-run XPU prior was not assigned: %+v; %s", run, job(t, q, queued.ID).Reason)
			}
			available := 16.9 - 2.0/1024
			if shortage {
				available = 4.9
			}
			w := Worker{Machine: m, Clock: clock, HostMemorySource: func(context.Context) (float64, error) { return available, nil }}
			err := localAttemptAdmission(w, nil, *run, nil)
			if !shortage {
				if err != nil {
					t.Fatalf("small drift refused the launch: %v", err)
				}
				return
			}
			detail := admissionDetail(err, *run)
			if detail == nil || detail.Subcheck != memoryWaitReason || detail.Available == nil || *detail.Available != available || detail.Required != 6.3 {
				t.Fatalf("real shortage lacked typed launch evidence: %+v (%v)", detail, err)
			}
			r := capacityResult(run, false)
			r.ExecutionCause.Admission = detail
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			clock.Advance(3 * time.Minute)
			m.HostAvailableMemoryGB = available
			machineCheck(t, q, m)
			if got := job(t, q, queued.ID); got.State != "queued" || got.Starts != 0 || !got.StartCapacityWaiting {
				t.Fatalf("memory wait spent the start budget: %+v", got)
			}
		})
	}
}

func TestMemoryPoolReplay1962(t *testing.T) {
	q, clock := fixture(t)
	m := machine("pooled-cpu", "cpu")
	m.HostMemoryMeasured, m.HostAvailableMemoryGB, m.HostMemoryBudgetGB = true, 11, 24
	m.Capabilities = append(m.Capabilities, pooledMemoryCapability)
	s := cpuSpec(1, 0)
	s.Needs.Memory = "auto"
	seedPoolReplay(q, &Job{Spec: s}, &m, "ram", 8, 10)
	machineCheck(t, q, m)
	queued := submit(t, q, s)
	run := assignedJob(machineCheck(t, q, m))
	if run == nil || run.ID != queued.ID || run.Memory == nil {
		t.Fatal("pooled assignment missing")
	}
	free := 10.0
	actor := &attemptSupervisor{job: *run}
	runtime := &modelRuntime{machine: m.ID, clock: clock, batchSupervisors: map[attemptKey]*attemptSupervisor{jobKey(*run): actor},
		poolHostMemorySource: func(context.Context) (float64, error) { return free, nil }}
	launch := HostLaunch{Machine: m.ID, Session: run.Session, Kind: "batch", Key: run.ID, Attempt: "1"}
	for _, free = range []float64{9.99, 9.98, 9.97} {
		if err := runtime.checkBatchLaunchMemory(t.Context(), launch); err != nil {
			t.Fatalf("gate refused while typical fitted at %g GiB: %v", free, err)
		}
	}
	free = 7.5
	err := runtime.checkBatchLaunchMemory(t.Context(), launch)
	if err == nil {
		t.Fatal("gate accepted a physical shortage")
	}
	data, err := json.Marshal(custodianGateReceipt{Error: err.Error(), Admission: admissionDetail(err, *run)})
	if err != nil {
		t.Fatal(err)
	}
	var receipt custodianGateReceipt
	if err := json.Unmarshal(data, &receipt); err != nil {
		t.Fatal(err)
	}
	if d := admissionDetail(receipt.refusal(), *run); d == nil || d.Subcheck != memoryWaitReason || d.Required != 8 || d.Available == nil || *d.Available != free {
		t.Fatalf("detached gate dropped typed evidence: %+v", d)
	}
}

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
			if tc.accelerator && !tc.sameCard {
				s.Needs.MinDeviceMemoryGB = s.Needs.MemoryGB
			}
			head := submit(t, q, s)
			if got := assignedJob(machineCheck(t, q, m, first)); got != nil {
				t.Fatal("head bypassed its current blocker", got.ID)
			}
			clock.Advance(time.Second)
			small := submit(t, q, cpuSpec(1, tc.cpu))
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
				large := submit(t, q, cpuSpec(1, 7))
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

func TestMemoryPoolBackfillBehindLateOversizedHolder(t *testing.T) {
	q, clock := fixture(t)
	m := backfillMachine("pooled", 114)
	m.CapabilityProfile.LogicalCPUs = 12
	m.Capabilities = append(m.Capabilities, pooledMemoryCapability)
	// A device probe can briefly let a newer CPU job claim room while the
	// older accelerator demand is queued and cannot reserve the pool yet.
	m.InventoryProbe = &InventoryObservation{State: "pending"}
	machineCheck(t, q, m)
	headSpec := spec("experiment")
	headSpec.Needs.Platform = Platform{Required: []string{"cuda"}}
	headSpec.Needs.MemoryGB, headSpec.Needs.HostMemoryGB = 78, 10
	headSpec.Needs.MinDeviceMemoryGB, headSpec.Needs.MinHostMemoryGB = 78, 10
	head := submit(t, q, headSpec)
	clock.Advance(time.Second)
	holder := submit(t, q, cpuSpec(2, 31))
	run := assignedJob(machineCheck(t, q, m))
	if run == nil || run.ID != holder.ID {
		t.Fatal("pending device probe did not let the holder start", run)
	}
	m.InventoryProbe = &InventoryObservation{State: "ready", At: clock.Now(), Probe: &ProbeObservation{PeriodSeconds: 1, CostSeconds: .1, ValidSeconds: 60}}
	machineCheck(t, q, m, run)
	if got, err := q.jobSnapshot(head.ID); err != nil || got.Hold == nil || got.Hold.Kind != memoryWaitReason ||
		!strings.Contains(got.Hold.Detail, "83.00 GiB available") {
		t.Fatalf("head should be waiting for physical RAM: %+v, %v", got.Hold, err)
	}

	// No job has an accepted duration or a wall-time limit. There is room
	// for four 6 GiB jobs beside the head when the 31 GiB holder releases.
	smallSpec := cpuSpec(1, 6)
	for i := 0; i < 8; i++ {
		submit(t, q, smallSpec)
	}
	running := []*Job{run}
	for i := 0; i < 4; i++ {
		next := assignedJob(machineCheck(t, q, m, running...))
		if next == nil || !next.Spec.Needs.cpuOnly() || next.Memory.RAM.ChargeGB != 6 {
			t.Fatalf("backfill %d did not use the head's surplus: %+v", i+1, next)
		}
		running = append(running, next)
	}
	blocked := submit(t, q, smallSpec)
	if got := assignedJob(machineCheck(t, q, m, running...)); got != nil {
		t.Fatal("backfill spent RAM needed by the head", got.ID)
	}
	if got, err := q.jobSnapshot(blocked.ID); err != nil || got.Hold == nil || got.DiagnosticCode != "backfill_reservation" ||
		!strings.Contains(got.Hold.Detail, head.ID) {
		t.Fatalf("backfill hold should explain the head's reservation: %+v, %v", got.Hold, err)
	}

	// A higher tier keeps its turn even beyond the experiment head's budget.
	higherSpec := cpuSpec(1, 6)
	higherSpec.Priority = "deadline"
	due := clock.Now().Add(time.Hour)
	higherSpec.Deadline = &due
	higher := submit(t, q, higherSpec)
	if next := assignedJob(machineCheck(t, q, m, running...)); next == nil || next.ID != higher.ID {
		t.Fatal("experiment head blocked higher-tier work", next)
	} else {
		finish(t, q, next, true)
	}

	for i := 0; i < 10; i++ {
		clock.Advance(time.Second)
		submit(t, q, smallSpec)
		finish(t, q, running[1], true)
		running = append(running[:1], running[2:]...)
		next := assignedJob(machineCheck(t, q, m, running...))
		if next == nil || !next.Spec.Needs.cpuOnly() {
			t.Fatalf("stream stopped before the holder released: %+v", next)
		}
		running = append(running, next)
	}
	// A job admitted at 6 GiB must keep counting against the budget if its
	// measured peak grows. Otherwise every overrun could open another slot.
	grown := running[1]
	if err := q.update(func() error {
		retainPoolPeaks(q.touchJob(grown.ID), 27, 0)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	finish(t, q, running[2], true)
	running = append(running[:2], running[3:]...)
	if got := assignedJob(machineCheck(t, q, m, running...)); got != nil {
		t.Fatal("backfill growth created a new admission allowance", got.ID)
	}
	finish(t, q, grown, true)
	running = append(running[:1], running[2:]...)
	for len(running) < 5 {
		next := assignedJob(machineCheck(t, q, m, running...))
		if next == nil || !next.Spec.Needs.cpuOnly() {
			t.Fatalf("backfill did not resume after the grown attempt released: %+v", next)
		}
		running = append(running, next)
	}
	// The same check-in that can see the release must give the accelerator
	// its turn even with a nonempty backlog and 24 GiB still backfilling.
	finish(t, q, run, true)
	if next := assignedJob(machineCheck(t, q, m, running[1:]...)); next == nil || next.ID != head.ID {
		t.Fatalf("head missed the holder's release: %+v, %s", next, job(t, q, head.ID).Reason)
	}
}

func TestMemoryPoolMeasuredBackfill(t *testing.T) {
	for _, tc := range []struct {
		name          string
		seconds       float64
		ram           float64
		cores         int
		unknownHolder bool
		overrun       bool
		admit         bool
	}{
		{name: "short", seconds: 5, ram: 8, cores: 1, admit: true},
		{name: "ends at the head's start", seconds: 28, ram: 8, cores: 1, admit: true},
		{name: "long", seconds: 35, ram: 8, cores: 1},
		{name: "unknown candidate", ram: 8, cores: 1},
		{name: "unknown holder", seconds: 5, ram: 8, cores: 1, unknownHolder: true},
		{name: "RAM shortfall", seconds: 5, ram: 40, cores: 1},
		{name: "uses CPU room until RAM releases", seconds: 5, ram: 8, cores: 5, admit: true},
		{name: "CPU shortfall", seconds: 5, ram: 8, cores: 6},
		{name: "backfill overrun", seconds: 5, ram: 8, cores: 1, overrun: true, admit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			m := backfillMachine("pooled", 96)
			m.Capabilities = append(m.Capabilities, pooledMemoryCapability)
			machineCheck(t, q, m)
			cpu := cpuMachineView(q.s.Machines[m.ID])
			start := func(s Spec, seconds float64, others ...*Job) *Job {
				t.Helper()
				j := submit(t, q, s)
				if seconds > 0 {
					seedCompletion(t, q, q.memoryCandidate(q.s.Jobs[j.ID], cpu), cpu, seconds)
				}
				run := assignedJob(machineCheck(t, q, m, others...))
				if run == nil || run.ID != j.ID {
					t.Fatalf("holder %s not assigned: %s", s.Name, job(t, q, j.ID).Reason)
				}
				if err := q.Started(result(run, false)); err != nil {
					t.Fatal(err)
				}
				return run
			}
			holderSpec, earlySpec, tailSpec := cpuSpec(1, 50), cpuSpec(1, 5), cpuSpec(1, 5)
			holderSpec.Name, earlySpec.Name, tailSpec.Name = "required holder", "early holder", "later holder"
			holderSeconds := 30.0
			if tc.unknownHolder {
				holderSeconds = 0
			}
			holderStart := clock.Now()
			holder := start(holderSpec, holderSeconds)
			early := start(earlySpec, 10, holder)
			tail := start(tailSpec, 60, holder, early)

			clock.Advance(time.Second)
			headSpec := cpuSpec(1, 90)
			headSpec.Name = "head"
			headSpec.Needs.MinHostMemoryGB = 90
			head := submit(t, q, headSpec)
			if got := assignedJob(machineCheck(t, q, m, holder, early, tail)); got != nil {
				t.Fatal("head started before acquiring RAM", got.ID)
			}

			clock.Advance(time.Second)
			shortSpec := cpuSpec(tc.cores, tc.ram)
			shortSpec.Name = "backfill"
			shortSpec.Needs.MinHostMemoryGB = tc.ram
			small := submit(t, q, shortSpec)
			if tc.seconds > 0 {
				seedCompletion(t, q, q.memoryCandidate(q.s.Jobs[small.ID], cpu), cpu, tc.seconds)
			}
			backfill := assignedJob(machineCheck(t, q, m, holder, early, tail))
			if tc.admit {
				if backfill == nil || backfill.ID != small.ID {
					t.Fatalf("backfill was not assigned: %s", job(t, q, small.ID).Reason)
				}
				if err := q.Started(result(backfill, false)); err != nil {
					t.Fatal(err)
				}
			} else if backfill != nil {
				t.Fatal("backfill was assigned", backfill.ID)
			}

			until := func(at time.Time) {
				clock.Advance(at.Sub(clock.Now()))
			}
			earlyEnd := holderStart.Add(10 * time.Second)
			backfillEnd := clock.Now().Add(time.Duration(tc.seconds) * time.Second)
			if backfill != nil && !tc.overrun && backfillEnd.Before(earlyEnd) {
				until(backfillEnd)
				finish(t, q, backfill, true)
			}
			until(earlyEnd)
			finish(t, q, early, true)
			if backfill != nil && !tc.overrun && !backfillEnd.Before(earlyEnd) {
				until(backfillEnd)
				finish(t, q, backfill, true)
			}
			until(holderStart.Add(30 * time.Second))
			if tc.overrun {
				next := submit(t, q, shortSpec)
				if got := assignedJob(machineCheck(t, q, m, holder, tail, backfill)); got != nil {
					t.Fatal("late holder or backfill extended the original window", got.ID)
				}
				requireState(t, q, next.ID, "queued")
				finish(t, q, backfill, true)
			}
			finish(t, q, holder, true)
			if got := assignedJob(machineCheck(t, q, m, tail)); got == nil || got.ID != head.ID {
				t.Fatalf("head lost the original release turn: %+v, %s", got, job(t, q, head.ID).Reason)
			}
		})
	}
}

func TestMemoryPoolBackfillSkipsHeadAboveLiveHostCapacity(t *testing.T) {
	q, clock := fixture(t)
	tight := m3Machine()
	tight.ID, tight.HostID, tight.Session = "tight", "tight", "tight-session"
	tight.HostMemoryBudgetGB, tight.HostAvailableMemoryGB = 24, 16
	tight.Capabilities = append(tight.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
	wide := tight
	wide.ID, wide.HostID, wide.Session = "wide", "wide", "wide-session"
	wide.HostMemoryBudgetGB, wide.HostAvailableMemoryGB = 48, 48
	machineCheck(t, q, tight)
	machineCheck(t, q, wide)

	s := spec("production")
	s.Needs.Platform = Platform{Required: []string{"fake"}}
	s.Needs.GPU = &GPUSelection{Devices: []string{"0"}}
	s.AllowedMachines = []string{wide.ID}
	s.Needs.HostMemoryGB, s.Needs.MemoryGB = 4, 8
	holder := submit(t, q, s)
	running := assignedJob(machineCheck(t, q, wide))
	if running == nil || running.ID != holder.ID {
		t.Fatalf("missing wide-host card holder: %+v", running)
	}
	if err := q.Started(result(running, false)); err != nil {
		t.Fatal(err)
	}

	clock.Advance(time.Second)
	s.Name = "larger head"
	s.AllowedMachines = []string{tight.ID, wide.ID}
	s.Needs.HostMemoryGB, s.Needs.MemoryGB = 18, 4
	s.Needs.MinHostMemoryGB = 18
	head := submit(t, q, s)
	clock.Advance(time.Second)
	s.Name = "smaller job"
	s.AllowedMachines = []string{tight.ID}
	s.Needs.HostMemoryGB = 8
	s.Needs.MinHostMemoryGB = 8
	small := submit(t, q, s)
	if got := assignedJob(machineCheck(t, q, tight)); got == nil || got.ID != small.ID {
		t.Fatalf("unfit head blocked the smaller job on the free card: %+v, %s", got, job(t, q, small.ID).Reason)
	}
	finish(t, q, running, true)
	if got := assignedJob(machineCheck(t, q, wide)); got == nil || got.ID != head.ID {
		t.Fatalf("head did not start on the wider host after release: %+v, %s", got, job(t, q, head.ID).Reason)
	}
}

func TestMemoryPoolReplay1813(t *testing.T) {
	q, clock := fixture(t)
	m := machine("deadline-host", "cpu")
	m.Devices = []MachineDevice{}
	m.Capabilities = append(m.Capabilities, pooledMemoryCapability)
	m.HostMemoryMeasured, m.HostAvailableMemoryGB, m.HostMemoryBudgetGB = true, 24, 24
	makeJob := func(name string, memory float64) Spec {
		s := cpuSpec(1, memory)
		s.Name, s.Priority, s.Class, s.StartWindow = name, "production", "production", "2m"
		return s
	}
	machineCheck(t, q, m)
	blocker := submit(t, q, makeJob("holder", 11))
	first := assignedJob(machineCheck(t, q, m))
	if first == nil || first.ID != blocker.ID {
		t.Fatal("initial production holder did not start")
	}
	if err := q.Started(result(first, true)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	head := submit(t, q, makeJob("head", 17))
	if got := assignedJob(machineCheck(t, q, m, first)); got != nil {
		t.Fatal("head should need the held RAM")
	}
	clock.Advance(time.Second)
	later := submit(t, q, makeJob("behind head", 8))
	if got := assignedJob(machineCheck(t, q, m, first)); got != nil {
		t.Fatal("later production work exhausted the protected surplus")
	}
	for i := 0; i < 13; i++ {
		clock.Advance(10 * time.Second)
		if got := assignedJob(machineCheck(t, q, m, first)); got != nil {
			t.Fatal("held work was dispatched before capacity released")
		}
	}
	if got := job(t, q, later.ID); got.State != "queued" || !got.StartCapacityWaiting {
		t.Fatalf("relative window expired while waiting for memory: %s, %s", got.State, got.Reason)
	}
	finish(t, q, first, true)
	lead := assignedJob(machineCheck(t, q, m))
	if lead == nil || lead.ID != head.ID {
		t.Fatal("head did not receive the release")
	}
	finish(t, q, lead, true)
	got := assignedJob(machineCheck(t, q, m))
	if got == nil || got.ID != later.ID || got.Spec.StartBy == nil || !got.Spec.StartBy.Equal(clock.Now().Add(2*time.Minute)) {
		t.Fatalf("waiting job did not receive a fresh start budget: %+v", got)
	}
}

func TestMemoryPoolLiveRAMAdmitsOnConfirmedLinuxWorker(t *testing.T) {
	q, _ := fixture(t)
	m := m3Machine()
	m.GPU = "xpu"
	m.Capabilities = append(m.Capabilities, pooledMemoryCapability, jointMemoryCapability)
	m.Release = &RunningRelease{Version: "candidate"}
	m.MemoryEnforcement = "memory ceilings enforced (cgroup v2)"
	m.CapabilityProfile.Accelerators = []AcceleratorProfile{{Type: "xpu", MemoryBytes: 32 << 30}}
	for i := range m.Devices {
		m.Devices[i].Platform = "xpu"
		m.Devices[i].TotalMemoryGB, m.Devices[i].BudgetGB, m.Devices[i].FreeMemoryGB = 30, 30, 30
	}
	s := spec("experiment")
	s.Needs.Platform = Platform{Required: []string{"xpu"}}
	s.Needs.GPU = &GPUSelection{Devices: []string{"1"}}
	s.Needs.MemoryGB, s.Needs.HostMemoryGB = 24, 16
	demand := submit(t, q, s)
	if next := assignedJob(machineCheck(t, q, m)); next != nil {
		t.Fatal("offered work before containment was confirmed")
	}
	m.MemoryContainment = &MemoryContainment{State: "available"}
	next := assignedJob(machineCheck(t, q, m))
	if next == nil || next.ID != demand.ID || !slices.Equal(next.AllocatedDevices, []string{"1"}) {
		t.Fatalf("confirmed live-RAM worker did not get its card-1 job: %s", job(t, q, demand.ID).Reason)
	}

	// Zero is valid only for a dedicated worker with acknowledged live RAM
	// and delegated per-attempt controls.
	for _, change := range []func(*Machine){
		func(m *Machine) { m.SharedHost = &SharedHostProfile{InteractiveReserveGB: 1} },
		func(m *Machine) { m.HostMemoryBudgetMeasured = true },
		func(m *Machine) { m.hostMemoryAllowanceActive = true },
		func(m *Machine) { m.Capabilities = []string{pooledMemoryCapability} },
	} {
		blocked := m
		change(&blocked)
		if hold := workerMemoryHold(&blocked); hold == nil || hold.Kind != workerMemoryContainmentReason {
			t.Fatalf("invalid zero allowance should fail closed: %+v", hold)
		}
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
	legacy := machine("legacy", "cpu")
	legacy.HostMemoryMeasured, legacy.HostAvailableMemoryGB, legacy.HostMemoryBudgetGB = true, 24, 24
	pooled := machine("pooled", "cpu")
	pooled.HostMemoryMeasured, pooled.HostAvailableMemoryGB, pooled.HostMemoryBudgetGB = true, 24, 24
	pooled.Capabilities = append(pooled.Capabilities, pooledMemoryCapability)
	pooled.Release = &RunningRelease{Version: "candidate"}
	pooled.MemoryContainment = &MemoryContainment{State: "available"}
	s := cpuSpec(1, 4)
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
	q.Close()
	q, err = Open(path, root, clock)
	if err != nil {
		t.Fatal(err)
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
	peak := 2.4
	r.MemoryPeak = &AttemptMemoryPeak{HostGB: &peak}
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	if got := job(t, q, old.ID); got.State != "succeeded" {
		t.Fatalf("legacy result was not accepted: %s", got.State)
	}
	evidence, err := readMemoryEvidence(q.db)
	if err != nil {
		t.Fatal(err)
	}
	if got := evidence.exact[pooledEvidenceKey(a, &legacy)].Peaks; len(got) != 1 || got[0] != peak {
		t.Fatalf("legacy completion was not projected durably: %v", got)
	}
	w := Worker{Machine: pooled, Clock: clock, HostMemorySource: func(context.Context) (float64, error) { return 24, nil }}
	offered := *a
	w.acceptMemoryOffer(&offered)
	if offered.Memory.RAM.ChargeGB != 4 || offered.Memory.LimitGB != 0 {
		t.Fatalf("old envelope was not interpreted as a soft estimate: %+v", offered.Memory)
	}
	if err := localAttemptAdmission(w, nil, offered, nil); err != nil {
		t.Fatal(err)
	}
}

func TestMemoryPoolOverrunWithoutShortage(t *testing.T) {
	q, _ := fixture(t)
	m := sharedUnifiedMachine()
	j := submit(t, q, sharedSpec("experiment", 17))
	run := assignedJob(machineCheck(t, q, m))
	if run == nil || run.ID != j.ID {
		t.Fatal("single tenant not assigned")
	}
	if err := q.Started(result(run, false)); err != nil {
		t.Fatal(err)
	}
	growthCheck(t, q, m, []*Job{run}, []float64{50}, 0)
	requireState(t, q, run.ID, "running")
}

func BenchmarkPooledEvidenceKeyPlain(b *testing.B) {
	j := &Job{Spec: cpuSpec(2, 0)}
	j.Spec.Project, j.Spec.Name = "fixture", "command"
	j.Spec.Run.Command = []string{"echo", "fixture"}
	j.Spec.Args = []string{"item"}
	m := machine("worker", "cpu")
	b.ReportAllocs()
	for b.Loop() {
		pooledEvidenceKey(j, &m)
	}
}
