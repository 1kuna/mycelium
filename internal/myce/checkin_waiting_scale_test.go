package myce

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

// Synthetic #2179 shape: about 12,000 retained jobs with submission bindings,
// five occupied workers and a waiting set of identical fan-out pieces pinned
// to one host. With alone, the pinned host's running attempt holds its memory
// pool alone after a pressure stop, so every waiting piece meets that custody.
// The gpu shape pins accelerator pieces behind a busy card, as in the incident;
// otherwise CPU pieces wait behind the host's CPU allowance.
func checkinWaitingScaleFixture(t testing.TB, waiting int, alone, gpu bool) (*Queue, []Machine) {
	t.Helper()
	q, workers := checkinWaitingHistoryFixture(t)
	if err := q.update(func() error {
		clearCheckinWaitingJobs(q)
		return addCheckinWaitingWork(q, workers, waiting, alone, gpu)
	}); err != nil {
		t.Fatal(err)
	}
	return q, workers
}

func checkinWaitingHistoryFixture(t testing.TB) (*Queue, []Machine) {
	t.Helper()
	q, workers := largeRetainedHistoryFixture(t, 12000)
	for i := range workers {
		m := q.s.Machines[workers[i].ID]
		m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
		workers[i].Capabilities = m.Capabilities
	}
	// Production retained 13,600 storage observations. A fifth share the
	// pieces' program, so their disk need derives storage identities.
	q.s.StorageObservations = map[string]StorageObservation{}
	for i := range 13600 {
		program := fmt.Sprintf("profile:program-%d", i%97)
		if i%5 == 0 {
			program = "profile:heldout-candidate"
		}
		key := StorageKey{Program: program, Configuration: fmt.Sprint(i), Shape: "synthetic"}
		used := StorageRange{Samples: 2, Min: 1 << 20, Peak: 2 << 20}
		q.s.StorageObservations[identityHash(key)] = StorageObservation{Key: key, Family: fmt.Sprintf("family-%d", i%97),
			Managed: used, Output: used, RecordedAt: q.clock.Now().Add(-time.Hour)}
	}
	q.s.Submissions = map[string]*submissionRecord{}
	for _, j := range q.s.Jobs {
		if terminal(j.State) {
			j.Spec.SubmissionKey = j.ID
			q.s.Submissions[submissionDigest(j.Spec.Project, j.ID)] = checkinWaitingBinding(j)
		}
	}
	return q, workers
}

func clearCheckinWaitingJobs(q *Queue) {
	for id, j := range q.liveJobs() {
		if j.State == "queued" {
			q.deleteJob(id)
		}
	}
}

func checkinWaitingBinding(j *Job) *submissionRecord {
	return &submissionRecord{Kind: submissionBinding, Project: j.Spec.Project, Key: j.ID, JobID: j.ID, Job: j}
}

func addCheckinWaitingWork(q *Queue, workers []Machine, waiting int, alone, gpu bool) error {
	one := 1
	pinned, holder := workers[1], q.touchJob("running-1")
	holder.Spec.Needs.CPUCores, holder.Spec.Needs.HostMemoryGB = 4, 8
	if !alone && !gpu {
		holder.Spec.Needs.CPUCores = 16 // The baseline waits on ordinary CPU capacity.
	}
	if gpu {
		pinned, holder = workers[0], q.touchJob("running-0")
		holder.Spec = Spec{Name: "holder", Project: "holder", Priority: "experiment", Run: RunSpec{Command: []string{"echo", "holder"}},
			Needs: ResourceNeeds{CPUCores: 4, HostMemoryGB: 8, MemoryGB: 20, GPU: &GPUSelection{Count: &one}, Platform: Platform{Required: []string{"cuda"}}}}
		holder.AllocatedDevices = []string{"0"}
	}
	holder.Memory = &MemoryPools{RAM: memoryPoolEstimate{TypicalGB: 8, ChargeGB: 8, Alone: alone}}
	// Running attempts hold exact host custody, as live executions do.
	for i := range workers {
		j := q.touchJob(fmt.Sprintf("running-%d", i))
		j.Copies = []Copy{{Machine: j.Machine, Session: j.Session, Attempt: j.Attempt, StartedAt: j.StartedAt, Memory: j.Memory, AllocatedDevices: j.AllocatedDevices}}
		j.Spec.SubmissionKey = j.ID
		q.putSubmission(submissionDigest(j.Spec.Project, j.ID), checkinWaitingBinding(j))
	}
	clock := q.clock.(*fakeClock)
	parentSpec := cpuSpec(4, 0)
	parentSpec.Project, parentSpec.Name, parentSpec.Priority = "fanout", "heldout-candidate", "experiment"
	parentSpec.Run.Command = []string{"echo", "heldout"}
	parentSpec.Needs.Memory, parentSpec.Needs.HostMemoryGB = "auto", 11
	parentSpec.Needs.Platform = Platform{Required: []string{"cpu"}}
	if gpu {
		parentSpec.Needs.GPU, parentSpec.Needs.MemoryGB = &GPUSelection{Count: &one}, 30
		parentSpec.Needs.Platform = Platform{Required: []string{"cuda"}}
	}
	parentSpec.AllowedMachines = []string{pinned.ID}
	if err := parentSpec.Validate(); err != nil {
		return err
	}
	parentSpec.FanOut = &FanOut{}
	parent := &Job{ID: "heldout", Spec: parentSpec, State: "queued", Queued: clock.Now(), FanOut: &FanOutProgress{Next: waiting}}
	for i := range waiting {
		piece := FanOutPiece{Key: fmt.Sprintf("s%04d", i), Args: []string{fmt.Sprintf("S%04d", i)}}
		parentSpec.FanOut.Pieces = append(parentSpec.FanOut.Pieces, piece)
		child := *parent
		child.ID, child.FanOut, child.Spec.FanOut = fmt.Sprintf("piece-%04d", i), nil, nil
		child.Queued = clock.Now().Add(time.Duration(i) * time.Millisecond)
		child.Batch = &BatchWork{Parent: parent.ID, Pieces: []FanOutPiece{piece}, Concurrency: 1}
		child.Spec.SubmissionKey = child.ID
		q.putJob(child.ID, &child)
		q.putSubmission(submissionDigest(child.Spec.Project, child.ID), checkinWaitingBinding(&child))
		parent.FanOut.Children = append(parent.FanOut.Children, child.ID)
	}
	parent.Spec.SubmissionKey = parent.ID
	q.putJob(parent.ID, parent)
	q.putSubmission(submissionDigest(parent.Spec.Project, parent.ID), checkinWaitingBinding(parent))
	return nil
}

type checkinWaitingSample struct {
	hold, maintain time.Duration
}

// Runs rounds of heartbeats from every worker, advancing the clock by one
// second per round. It returns the per-check-in hold and maintenance time.
func runCheckinWaitingRounds(t testing.TB, q *Queue, workers []Machine, rounds int) []checkinWaitingSample {
	t.Helper()
	clock := q.clock.(*fakeClock)
	var maintain time.Duration
	q.observeBodyPhase = func(name string, elapsed time.Duration) {
		if name == "maintain" {
			maintain += elapsed
		}
	}
	defer func() { q.observeBodyPhase = nil }()
	var out []checkinWaitingSample
	for range rounds {
		clock.Advance(time.Second)
		for i, m := range workers {
			maintain = 0
			span := &requestSpan{}
			_, err := q.CheckinContext(context.WithValue(context.Background(), requestSpanKey{}, span), backlogCheckin(i, m))
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, checkinWaitingSample{hold: span.hold, maintain: maintain})
		}
	}
	return out
}

// go test ./internal/myce -run '^$' -bench BenchmarkCheckinWaitingScale -benchtime 1x
func BenchmarkCheckinWaitingScale(b *testing.B) {
	for _, shape := range []struct{ alone, gpu bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		for _, waiting := range []int{30, 150, 500, 2000} {
			b.Run(fmt.Sprintf("gpu=%t/alone=%t/waiting=%d", shape.gpu, shape.alone, waiting), func(b *testing.B) {
				q, workers := checkinWaitingScaleFixture(b, waiting, shape.alone, shape.gpu)
				runCheckinWaitingRounds(b, q, workers, 1) // Warm caches and settle first offers.
				b.ResetTimer()
				samples := runCheckinWaitingRounds(b, q, workers, max(1, b.N))
				b.StopTimer()
				holds := make([]time.Duration, len(samples))
				var maintain time.Duration
				for i, s := range samples {
					holds[i], maintain = s.hold, maintain+s.maintain
				}
				slices.Sort(holds)
				b.ReportMetric(holdMS(holds[len(holds)/2]), "median-hold-ms")
				b.ReportMetric(holdMS(maintain)/float64(len(samples)), "maintain-ms/checkin")
			})
		}
	}
}
