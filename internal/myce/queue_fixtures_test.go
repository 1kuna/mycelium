package myce

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Synthetic incident shape: 80 production jobs, 30 experiments, 1,400 curves
// and five workers. The measured worker offers both CUDA and CPU targets.
func candidateCostFixture(t testing.TB) (*Queue, []Machine) {
	t.Helper()
	clock := &fakeClock{now: time.Date(2026, 11, 3, 12, 0, 0, 0, time.UTC)}
	q, err := Open(filepath.Join(t.TempDir(), "queue.db"), t.TempDir(), clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	q.checkpointProbe = func() bool { return true }
	workers := make([]Machine, 5)
	for i := range workers {
		id := fmt.Sprintf("worker-%d", i)
		m := guardedCPUMachine(id, id, "cpu", 16, 128)
		m.ExtensionFingerprint, m.CPUExtensionFingerprint = "synthetic-cpu", "synthetic-cpu"
		m.Devices = []MachineDevice{}
		if i == 0 {
			m.Devices = []MachineDevice{{ID: "0", Platform: "cuda", CapabilityProfile: &CapabilityProfile{Version: 0, OS: "linux", Arch: "amd64", MemoryLayout: "separate", Accelerators: []AcceleratorProfile{{Type: "cuda", MemoryBytes: 48 << 30}}}, MemoryMode: "fixed", Selector: "0", TotalMemoryGB: 48, BudgetGB: 48, FreeMemoryGB: 48, Identity: "synthetic-card", ExtensionFingerprint: "synthetic-cuda"}}
		}
		workers[i] = m
		if _, err := q.Checkin(Checkin{Machine: m, period: time.Second}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 110 {
		id := fmt.Sprintf("queued-%03d", i)
		s := cpuSpec(2, 0)
		s.Project, s.Name = fmt.Sprintf("project-%d", i%3), fmt.Sprintf("program-%d", i%12)
		s.Run.Command = []string{"echo", s.Name}
		s.Needs.Memory = "auto"
		s.Needs.Platform = Platform{Required: []string{"cpu"}}
		s.Priority = "production"
		if i >= 80 {
			s.Priority = "experiment"
		}
		if i%3 == 0 {
			s.Needs.Platform = Platform{Required: []string{"cuda"}}
			s.Needs.MemoryGB = 4
		}
		if err := s.Validate(); err != nil {
			t.Fatal(err)
		}
		j := &Job{ID: id, Spec: s, State: "queued", Queued: clock.Now().Add(time.Duration(i) * time.Millisecond)}
		if !s.Needs.cpuOnly() {
			j.MemoryFallback = &SizeHint{MemoryGB: 4, HostMemoryGB: 4}
		}
		q.s.Jobs[id] = j
	}
	q.s.WorkObservations = map[string]WorkObservation{}
	peak := 2.0
	for i := range 1400 {
		source := q.s.Jobs[fmt.Sprintf("queued-%03d", i%110)]
		provenance := *source
		// Half of the recipes are cold, with similar-family history only.
		if i%12 >= 6 {
			provenance.Spec.Run.Command = []string{"echo", fmt.Sprintf("retained-%d", i)}
		}
		if i >= 60 {
			provenance.Spec.Args = []string{fmt.Sprint(i / 5)}
		}
		m := q.machineTargets(q.s.Machines[workers[i%5].ID])[0]
		if !source.Spec.Needs.cpuOnly() {
			m = q.machineTargets(q.s.Machines[workers[0].ID])[1]
		}
		provenance.Machine, provenance.Session = m.ID, m.Session
		if m.Device != "" {
			provenance.AllocatedDevices = []string{m.Device}
		}
		key, why := q.workObservationKey(&provenance)
		if key == nil {
			t.Fatal(why)
		}
		q.s.WorkObservations[fmt.Sprint(i)] = WorkObservation{Key: *key, MemoryFamily: memoryFamily(source), MemoryConfiguration: memoryConfiguration(provenance.Spec.Needs, provenance.Spec.Args, provenance.Spec.Program), MemoryLayout: "separate", MemoryRecordedAt: clock.Now(), MemoryPeak: &AttemptMemoryPeak{HostGB: &peak}, MemorySamples: 2, Samples: 2, RecordedAt: clock.Now(), LastSeconds: 1}
	}
	// Retained constrained attempts exercise same-OS diagnostic lower bounds.
	for i := range 160 {
		source := q.s.Jobs[fmt.Sprintf("queued-%03d", i%110)]
		j := *source
		j.ID, j.State, j.Attempt = fmt.Sprintf("retained-%03d", i), "succeeded", 1
		m := q.machineTargets(q.s.Machines[workers[i%5].ID])[0]
		if !j.Spec.Needs.cpuOnly() {
			m = q.machineTargets(q.s.Machines[workers[0].ID])[1]
			j.AllocatedDevices = []string{m.Device}
		}
		j.Machine, j.Session = m.ID, m.Session
		j.StartedAt, j.FinishedAt, j.ReleaseConfirmed = &clock.now, &clock.now, true
		key, why := q.workObservationKey(&j)
		if key == nil {
			t.Fatal(why)
		}
		j.Timing = &WorkTiming{Key: key, Execution: Execution{ID: j.ID, Attempt: 1}, Machine: m.ID, Session: m.Session}
		lower := 3.0
		j.MemoryAttempts = []AttemptMemoryFacts{{Attempt: 1, Machine: m.ID, Session: m.Session, MemoryPeak: &AttemptMemoryPeak{HostGB: &lower, Constrained: true}}}
		q.s.Jobs[j.ID] = &j
	}
	// Occupy the entire CPU allowance without preemptible work. All queued jobs
	// still participate in candidate planning, and successive check-ins are stable.
	for i, m := range workers {
		id := fmt.Sprintf("running-%d", i)
		s := cpuSpec(16, 8)
		s.Needs.Platform = Platform{Required: []string{"cpu"}}
		if err := s.Validate(); err != nil {
			t.Fatal(err)
		}
		s.Priority = "production"
		q.s.Jobs[id] = &Job{ID: id, Spec: s, State: "running", Attempt: 1, Machine: m.ID, Session: m.Session, StartedAt: &clock.now, Queued: clock.Now()}
	}
	if err := q.update(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	return q, workers
}

// Synthetic #1568 workload: 10,200 retained executions, 75 current jobs,
// five occupied workers, a 29-piece production fan-out and 40 waiting stages.
// Retain the existing fixture's 1,400 learned curves and constrained attempts.
func productionCheckinFixture(t testing.TB) (*Queue, []Machine) {
	t.Helper()
	q, workers := largeRetainedHistoryFixture(t, 10200)
	parentSpec := q.s.Jobs["queued-001"].Spec
	for id, j := range q.s.Jobs {
		if j.State == "queued" {
			delete(q.s.Jobs, id)
		}
	}
	parentSpec.Priority = "production"
	parentSpec.Outputs = map[string]string{"out": "results"}
	parentSpec.FanOut = &FanOut{}
	parent := &Job{ID: "producer", Spec: parentSpec, State: "queued", Queued: q.clock.Now(), FanOut: &FanOutProgress{Next: 29}}
	for i := range 29 {
		piece := FanOutPiece{Key: fmt.Sprintf("piece-%02d", i)}
		parentSpec.FanOut.Pieces = append(parentSpec.FanOut.Pieces, piece)
		child := *parent
		child.ID, child.FanOut, child.Spec.FanOut = piece.Key, nil, nil
		child.Batch = &BatchWork{Parent: parent.ID, Pieces: []FanOutPiece{piece}, Concurrency: 1}
		q.s.Jobs[child.ID] = &child
		parent.FanOut.Children = append(parent.FanOut.Children, child.ID)
	}
	q.s.Jobs[parent.ID] = parent
	for i := range 40 {
		s := parentSpec
		s.FanOut = nil
		s.After = &PieceDependency{Job: parent.ID, Outputs: map[string]string{"input": "piece-00/out"}}
		id := fmt.Sprintf("stage-%02d", i)
		q.s.Jobs[id] = &Job{ID: id, Spec: s, State: "queued", Queued: q.clock.Now()}
	}
	if len(q.s.Jobs) != 10275 {
		t.Fatalf("fixture has %d jobs, want 10275", len(q.s.Jobs))
	}
	q.s.Submissions = map[string]*submissionRecord{}
	for id, j := range q.s.Jobs {
		j.Spec.SubmissionKey = id
		q.s.Submissions[submissionDigest(j.Spec.Project, id)] = &submissionRecord{
			Kind: submissionBinding, Project: j.Spec.Project, Key: id, JobID: id, Job: j,
		}
	}
	return q, workers
}

func backlogCheckin(i int, m Machine) Checkin {
	return Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol,
		Attempts: []AttemptReport{{Execution: Execution{ID: fmt.Sprintf("running-%d", i), Attempt: 1}, Session: m.Session, Started: true}}}
}

func largeRetainedHistoryFixture(t testing.TB, retained int) (*Queue, []Machine) {
	t.Helper()
	q, workers := candidateCostFixture(t)
	for i := 160; i < retained; i++ {
		source := q.s.Jobs[fmt.Sprintf("retained-%03d", i%160)]
		j := *source
		j.ID = fmt.Sprintf("retained-%04d", i)
		timing := *source.Timing
		timing.Execution.ID = j.ID
		j.Timing = &timing
		q.s.Jobs[j.ID] = &j
	}
	return q, workers
}

type testLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *testLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *testLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *testLogBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Len()
}

func (b *testLogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func testLogEvent(t testing.TB, output, event string) string {
	t.Helper()
	var found string
	for _, line := range strings.Split(output, "\n") {
		if strings.Contains(" "+line+" ", " event="+event+" ") {
			if found != "" {
				t.Fatalf("duplicate %s event: %s", event, output)
			}
			found = line
		}
	}
	if found == "" {
		t.Fatalf("missing %s event: %s", event, output)
	}
	return found
}

// The writer checks the production logging boundary, not just the log text.
type launchLogWriter struct {
	q *Queue
	t *testing.T
	testLogBuffer
}

func (w *launchLogWriter) Write(b []byte) (int, error) {
	line := string(b)
	if strings.Contains(line, "event=slow_launch_authorization") || strings.Contains(line, "event=slow_queue_mutex_hold") || strings.Contains(line, "event=launch_rejected") {
		if !w.q.mu.TryLock() {
			w.t.Error("launch logging held the queue lock")
		} else {
			w.q.mu.Unlock()
		}
	}
	return w.testLogBuffer.Write(b)
}

func drainEvidence(t *testing.T, q *Queue) {
	t.Helper()
	for len(q.evidenceRows) > 0 || q.evidenceMaintenance.revisiting {
		if err := q.maintainEvidence(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}
