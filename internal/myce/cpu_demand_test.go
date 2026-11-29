package myce

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func cpuDemandFixture(t *testing.T) (*Queue, *fakeClock, Machine, Spec) {
	t.Helper()
	q, clock, m, _ := gpuHostFixture(t)
	m.CapabilityProfile.LogicalCPUs = 4
	m.CPUExtensionFingerprint = "cpu-demand-fixture"
	machineCheck(t, q, m)
	return q, clock, m, cpuSpec(1, 1)
}

func startCPUDemand(t *testing.T, q *Queue, m Machine, s Spec, running ...*Job) *Job {
	t.Helper()
	want := submit(t, q, s)
	got := assignedJob(machineCheck(t, q, m, running...))
	if got == nil || got.ID != want.ID {
		t.Fatalf("CPU job not assigned: %s", job(t, q, want.ID).Reason)
	}
	if err := q.Started(Result{Execution: Execution{ID: got.ID, Attempt: got.Attempt}, Machine: got.Machine, Session: got.Session}); err != nil {
		t.Fatal(err)
	}
	return got
}

func cpuDemandResult(clock Clock, j *Job, usage float64) Result {
	zero := 0.0
	pressure := &IOPressure{Some: &PressureStall{}, SampledAt: clock.Now()}
	return Result{
		Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Machine: j.Machine, Session: j.Session, Success: true,
		Resources: &AttemptResources{SampledAt: clock.Now(), ElapsedSeconds: 10, CPUFinalWindow: true,
			CPU: AttemptCPUTime{Source: "cgroup_v2", UsageSeconds: &usage, ThrottledSeconds: &zero, Pressure: pressure},
			IO:  AttemptIO{Pressure: pressure}},
		MemoryPeak: &AttemptMemoryPeak{Pressure: &MemoryPressureEvidence{Reason: "eligible"}},
	}
}

func TestCPUDemandRepeatPlacementAndExactRelease(t *testing.T) {
	q, clock, m, s := cpuDemandFixture(t)
	s.Needs.CPUCores = 0
	s.Needs.Platform = Platform{Required: []string{"cpu"}}
	first := startCPUDemand(t, q, m, s)
	clock.Advance(10 * time.Second)
	r := cpuDemandResult(clock, first, 24)
	stale := r
	stale.Attempt++
	if err := q.Complete(stale); !errors.Is(err, ErrStale) {
		t.Fatal("stale result", err)
	}
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	client := Client{URL: server.URL, Token: "test"}
	for i := 0; i < 2; i++ {
		if err := client.Call(t.Context(), http.MethodPost, "/api/workers/complete", &r, nil); err != nil {
			t.Fatal(err)
		}
	}
	accepted := q.s.Jobs[first.ID].CPUDemand
	if accepted == nil || accepted.Observed == nil || accepted.Observed.Cores != 2.4 || accepted.Observed.Basis != "complete" {
		t.Fatalf("accepted measurement = %+v", accepted)
	}

	repeat := startCPUDemand(t, q, m, s)
	if repeat.Spec.Needs.CPUCores != 0 || frozenCPUCharge(repeat) != 3 || repeat.CPUDemand.Learned.CompleteSamples != 1 {
		t.Fatalf("repeat admission = %+v", repeat.CPUDemand)
	}
	basis := jobResources(repeat)[1]
	if basis.Basis != "learned" || basis.Declared != nil || *basis.Learned != 2.4 || *basis.Used != 3 || basis.Evidence != 1 {
		t.Fatalf("CPU status = %+v", basis)
	}
	var fair float64
	for _, row := range q.deviceUsage(cpuMachineView(q.s.Machines[m.ID])) {
		if row.Job == repeat.ID {
			fair = row.Fair
		}
	}
	if fair != 3 {
		t.Fatalf("CPU fairness charge = %g", fair)
	}

	// A changed command fits in the last core and the physical host stays full.
	changed := s
	changed.Run.Command = []string{"echo", "changed"}
	tenant := startCPUDemand(t, q, m, changed, repeat)
	if frozenCPUCharge(tenant) != 1 || tenant.CPUDemand.Learned != nil || q.s.Machines[m.ID].CPUInUseCores != 4 {
		t.Fatal("changed work inherited evidence or the host ledger charged the wrong amount")
	}
	pending := cpuDemandResult(clock, repeat, 30)
	pending.ReleasePending = true
	if err := q.Complete(pending); err != nil {
		t.Fatal(err)
	}
	blocked := submit(t, q, changed)
	if got := assignedJob(machineCheck(t, q, m, tenant)); got != nil || q.s.Machines[m.ID].CPUInUseCores != 4 {
		t.Fatal("pending cleanup released learned cores", got)
	}

	release := Result{Execution: pending.Execution, Machine: m.ID, Session: "stale", ReleaseOnly: true}
	if err := q.Complete(release); err != nil && !errors.Is(err, ErrStale) {
		t.Fatal(err)
	}
	if got := assignedJob(machineCheck(t, q, m, tenant)); got != nil {
		t.Fatal("wrong session released learned cores", got)
	}
	release.Session = pending.Session
	if err := q.Complete(release); err != nil {
		t.Fatal(err)
	}
	if got := assignedJob(machineCheck(t, q, m, tenant)); got == nil || got.ID != blocked.ID {
		t.Fatal("exact cleanup did not restore room", got)
	}
}

func TestCPUDemandPacksComparableJobsAndAllowsBurst(t *testing.T) {
	q, clock, m, s := cpuDemandFixture(t)
	s.Needs.CPUCores = 4
	first := startCPUDemand(t, q, m, s)
	if cpu := jobCPUResources(first); cpu.Basis != "declared" || *cpu.Used != 4 || q.s.Machines[m.ID].FreeCPUCores != 0 {
		t.Fatalf("CPU status without history = %+v", cpu)
	}
	clock.Advance(10 * time.Second)
	if err := q.Complete(cpuDemandResult(clock, first, 9.8)); err != nil {
		t.Fatal(err)
	}

	var running []*Job
	for i := 0; i < 4; i++ {
		j := startCPUDemand(t, q, m, s, running...)
		cpu := jobCPUResources(j)
		if j.Spec.Needs.CPUCores != 4 || *cpu.Used != 1 || *cpu.Declared != 4 || cpu.Basis != "learned" ||
			!strings.Contains(cpu.Note, "complete comparable") {
			t.Fatalf("assignment %d: declared cores=%d, CPU status=%+v", i, j.Spec.Needs.CPUCores, cpu)
		}
		running = append(running, j)
	}
	if host := q.s.Machines[m.ID]; host.CPUInUseCores != 4 || host.FreeCPUCores != 0 {
		t.Fatalf("packed host charges %d cores and has %d unreserved", host.CPUInUseCores, host.FreeCPUCores)
	}
	for _, row := range q.deviceUsage(cpuMachineView(q.s.Machines[m.ID])) {
		if row.Fair != 1 {
			t.Fatalf("packed CPU fairness row = %+v", row)
		}
	}
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	status, err := (Client{URL: server.URL, Token: "test"}).GetJob(t.Context(), running[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if cpu := status.Resources[1]; cpu.Dimension != "cpu_cores" || *cpu.Used != 1 || *cpu.Declared != 4 ||
		cpu.Basis != "learned" || !strings.Contains(cpu.Note, "complete comparable") {
		t.Fatalf("JSON status does not explain reduced admission: %+v", cpu)
	}

	waiting := submit(t, q, s)
	clock.Advance(time.Second)
	checkin := Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol}
	for _, j := range running {
		checkin.Attempts = append(checkin.Attempts, AttemptReport{
			Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, Started: true,
		})
	}
	burst := cpuDemandResult(clock, running[0], 3).Resources
	burst.CPUFinalWindow, burst.ElapsedSeconds = false, 1
	checkin.Attempts[0].Resources = burst
	reply, err := q.Checkin(checkin)
	if err != nil {
		t.Fatal(err)
	}
	if reply.Stop || reply.Kill || assignedJob(reply) != nil {
		t.Fatalf("unexpected decision at full capacity during burst: %+v", reply)
	}
	for _, directive := range reply.Attempts {
		if directive.Stop || directive.Kill {
			t.Fatalf("CPU burst stopped an attempt: %+v", directive)
		}
	}
	requireState(t, q, running[0].ID, "running")
	requireState(t, q, waiting.ID, "queued")
	if samples := job(t, q, running[0].ID).ResourceAttempts; len(samples) != 1 || *samples[0].Resources.CPU.UsageSeconds != 3 {
		t.Fatalf("CPU burst was not recorded: %+v", samples)
	}

	pending := cpuDemandResult(clock, running[0], 3)
	pending.ReleasePending = true
	if err := q.Complete(pending); err != nil {
		t.Fatal(err)
	}
	if got := assignedJob(machineCheck(t, q, m, running[1:]...)); got != nil {
		t.Fatalf("assignment before exact CPU release: %s", got.ID)
	}
	release := Result{Execution: pending.Execution, Machine: pending.Machine, Session: pending.Session, ReleaseOnly: true}
	if err := q.Complete(release); err != nil {
		t.Fatal(err)
	}
	if got := assignedJob(machineCheck(t, q, m, running[1:]...)); got == nil || got.ID != waiting.ID {
		t.Fatal("exact release did not free the one-core charge")
	}
}

func TestCPUDemandCoverageAndCharges(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Result)
		basis  string
		charge int
	}{
		{name: "complete fractional average", change: func(r *Result) { *r.Resources.CPU.UsageSeconds = 10.5 }, basis: "complete", charge: 2},
		{name: "complete zero average", change: func(r *Result) { *r.Resources.CPU.UsageSeconds = 0 }, basis: "complete", charge: 1},
		{name: "throttled", change: func(r *Result) {
			one := uint64(1)
			r.Resources.CPU.ThrottledPeriods = &one
		}, basis: "contended_lower_bound"},
		{name: "missing pressure", change: func(r *Result) { r.Resources.CPU.Pressure = nil }, basis: "contention_unknown_lower_bound"},
		{name: "old pressure", change: func(r *Result) {
			r.Resources.CPU.Pressure.SampledAt = r.Resources.SampledAt.Add(-time.Minute)
		}, basis: "contention_unknown_lower_bound"},
		{name: "partial final read", change: func(r *Result) {
			r.Resources.CPU.LowerBound, r.Resources.CPU.Unavailable = true, "final_read_failed"
		}, basis: "partial_lower_bound"},
		{name: "macOS process tree", change: func(r *Result) {
			r.Resources.CPU.Source, r.Resources.CPU.LowerBound = "sampled_process_tree", true
		}, basis: "sampled_process_tree_lower_bound"},
		{name: "legacy window", change: func(r *Result) { r.Resources.CPUFinalWindow = false }},
		{name: "stale", change: func(r *Result) { r.Resources.AgeSeconds = time.Minute.Seconds() }},
		{name: "counter behind heartbeat", change: func(r *Result) { r.Resources.SampledAt = r.Resources.SampledAt.Add(-time.Second) }},
		{name: "missing", change: func(r *Result) { r.Resources = nil }},
		{name: "interrupted", change: func(r *Result) { r.Interrupted, r.Success, r.PoliteStop = true, false, true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock, m, s := cpuDemandFixture(t)
			s.Needs.CPUCores = 3
			j := startCPUDemand(t, q, m, s)
			clock.Advance(10 * time.Second)
			r := cpuDemandResult(clock, j, 10)
			if tc.name == "counter behind heartbeat" {
				report := *r.Resources
				report.CPUFinalWindow = false
				if err := q.update(func() error {
					q.retainAttemptResources(q.s.Jobs[j.ID], &report)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			tc.change(&r)
			id := j.CPUDemand.Key
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			p := q.s.WorkObservations[id]
			if tc.basis == "" {
				if p.CPU != nil {
					t.Fatalf("unknown sample learned: %+v", p.CPU)
				}
				return
			}
			admission := q.s.Jobs[j.ID].CPUDemand
			if sample := admission.Observed; sample == nil || sample.Basis != tc.basis {
				t.Fatalf("sample = %+v, expected %s", sample, tc.basis)
			}
			if p.CPU == nil || p.CPU.CompleteSamples+p.CPU.LowerBoundSamples != 1 || (p.CPU.CompleteSamples == 1) != (tc.basis == "complete") {
				t.Fatalf("coverage = %+v", p.CPU)
			}
			next := startCPUDemand(t, q, m, s)
			wantCharge, wantBasis := 3, "declared"
			if tc.charge > 0 {
				wantCharge, wantBasis = tc.charge, "learned"
			}
			if cpu := jobCPUResources(next); frozenCPUCharge(next) != wantCharge || cpu.Basis != wantBasis {
				t.Fatalf("CPU status = %+v, want charge %d from %s", cpu, wantCharge, wantBasis)
			}
		})
	}
}

func TestCPUDemandStagedBytesAndHostConfigurationIdentity(t *testing.T) {
	q, _, m, s := cpuDemandFixture(t)
	s.Files = FileManifest{
		".myce-source.tar": {SHA256: strings.Repeat("a", 64), SizeBytes: 10},
		"input":            {SHA256: strings.Repeat("b", 64), SizeBytes: 10},
	}
	machine := cpuMachineView(q.s.Machines[m.ID])
	j := &Job{Spec: s}
	if err := normalizeResources(&j.Spec); err != nil {
		t.Fatal(err)
	}
	want := q.cpuDemandKey(j, machine)
	if want == nil {
		t.Fatal("immutable staged work has no key")
	}
	for _, name := range []string{".myce-source.tar", "input"} {
		ref := j.Spec.Files[name]
		j.Spec.Files[name] = FileRef{SHA256: strings.Repeat("c", 64), SizeBytes: ref.SizeBytes}
		if got := q.cpuDemandKey(j, machine); got == nil || *got == *want {
			t.Fatalf("changed %s digest kept comparable identity", name)
		}
		j.Spec.Files[name] = ref
	}
	machine.ExtensionFingerprint += "-changed"
	if got := q.cpuDemandKey(j, machine); got == nil || *got == *want {
		t.Fatal("changed CPU fingerprint kept comparable identity")
	}
	j.Spec.Run.Workdir = filepath.Join("some", "external")
	if got := q.cpuDemandKey(j, machine); got != nil {
		t.Fatal("external work directory was comparable")
	}
}

func TestCPUDemandCompletionSupportsStrictOlderQueue(t *testing.T) {
	type legacyAttemptResources struct {
		CPU            AttemptCPUTime `json:"cpu"`
		IO             AttemptIO      `json:"io"`
		SampledAt      time.Time      `json:"sampled_at"`
		AgeSeconds     float64        `json:"age_seconds"`
		ElapsedSeconds float64        `json:"elapsed_seconds"`
		ReceivedAt     time.Time      `json:"received_at,omitempty"`
	}
	r := cpuDemandResult(RealClock{}, &Job{ID: "job", Machine: "worker", Session: "session", Attempt: 1}, 23)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var legacy struct {
			Result
			Resources *legacyAttemptResources `json:"resources"`
		}
		if !decode(w, req, &legacy) {
			return
		}
		if legacy.Resources == nil || *legacy.Resources.CPU.UsageSeconds != 23 || req.Header.Get(cpuFinalWindowHeader) != "1" {
			t.Error("lost CPU counters or optional final-window evidence")
		}
	}))
	defer server.Close()
	if err := (Client{URL: server.URL}).Call(t.Context(), http.MethodPost, "/api/workers/complete", r, nil); err != nil {
		t.Fatal(err)
	}
}

func TestCPUDemandSeparatesSharedIntervalFromCompleteAverage(t *testing.T) {
	for _, tc := range []struct {
		name     string
		peak     float64
		declared int
		charge   float64
		basis    string
	}{
		{"raises charge", 4, 1, 4, "lower_bound"},
		{"prevails over lower complete sample", 2, 4, 4, "declared"},
		{"complete sample covers lower bound", 0.9, 4, 1, "learned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock, m, s := cpuDemandFixture(t)
			s.Needs.CPUCores = tc.declared
			j := startCPUDemand(t, q, m, s)
			clock.Advance(10 * time.Second)
			if err := q.update(func() error {
				stored := q.touchJob(j.ID)
				stored.CPUObservation = &SharedCPUObservation{Attempt: j.Attempt, Machine: j.Machine, Session: j.Session, PeakCores: tc.peak}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := q.Complete(cpuDemandResult(clock, j, 10)); err != nil {
				t.Fatal(err)
			}
			p := q.s.WorkObservations[j.CPUDemand.Key]
			if p.CPU == nil || p.CPU.CompleteCores != 1 || p.CPU.LowerBoundCores != tc.peak || p.Samples != 1 {
				t.Fatalf("complete average and interval lower bound = %+v, samples = %d", p.CPU, p.Samples)
			}
			repeat := startCPUDemand(t, q, m, s)
			if cpu := jobCPUResources(repeat); *cpu.Used != tc.charge || cpu.Basis != tc.basis || cpu.Evidence != 1 {
				t.Fatalf("mixed-evidence status = %+v, want %g cores from %s", cpu, tc.charge, tc.basis)
			}
		})
	}
}
