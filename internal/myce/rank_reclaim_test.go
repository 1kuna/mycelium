package myce

import (
	"testing"
	"time"
)

func weighProjects(q *Queue, weights map[string]float64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.s.Policies == nil {
		q.s.Policies = map[string]ProjectPolicy{}
	}
	for name, w := range weights {
		p := q.s.Policies[name]
		p.Weight = w
		q.s.Policies[name] = p
	}
}

func projectSpec(project string, resumable bool) Spec {
	s := spec("experiment")
	s.Project, s.Resumable = project, resumable
	return s
}

// MY-68: a higher-weight project's waiting job reclaims a host from
// lower-weight resumable work of the same tier after the bound. Before the
// bound, and against non-resumable or equal-weight work, decisions are main's.
func TestRankReclaim(t *testing.T) {
	for _, mode := range []string{"lower-resumable", "lower-not-resumable", "equal-weight", "production-holder"} {
		t.Run(mode, func(t *testing.T) {
			q, clock := fixture(t)
			weighProjects(q, map[string]float64{"high": 4, "low": 1, "peer": 4})
			m := machine("one", "fake")
			holderSpec := projectSpec("low", mode != "lower-not-resumable")
			switch mode {
			case "equal-weight":
				holderSpec.Project = "peer"
			case "production-holder":
				holderSpec = spec("production")
				holderSpec.Project = "low"
			}
			submit(t, q, holderSpec)
			holder := check(t, q, m, nil).Job
			if holder == nil {
				t.Fatal("holder not assigned")
			}
			if err := q.Started(result(holder, false)); err != nil {
				t.Fatal(err)
			}
			demand := submit(t, q, projectSpec("high", true))
			if d := attemptDirective(machineCheck(t, q, m, holder), holder); d != nil && d.Stop {
				t.Fatalf("holder stopped before the wait bound: %+v", d)
			}
			clock.Advance(ProductionStartTimeout - time.Second)
			if d := attemptDirective(machineCheck(t, q, m, holder), holder); d != nil && d.Stop {
				t.Fatalf("holder stopped before the wait bound: %+v", d)
			}
			clock.Advance(time.Second)
			d := attemptDirective(machineCheck(t, q, m, holder), holder)
			if mode != "lower-resumable" {
				if d != nil && d.Stop {
					t.Fatalf("%s holder was stopped for a same-tier demand: %+v", mode, d)
				}
				if got := job(t, q, holder.ID); got.State != "running" {
					t.Fatalf("%s holder left running: %s", mode, got.State)
				}
				return
			}
			if d == nil || !d.Stop || d.Kill || d.PriorityStop == nil || d.PriorityStop.Demand != demand.ID {
				t.Fatalf("lower-ranked resumable holder was not asked to save and move: %+v", d)
			}
			finishInterrupted(t, q, holder)
			moved := job(t, q, holder.ID)
			if moved.State != "queued" || moved.InfrastructureRetries != 0 || moved.Losses != 0 {
				t.Fatalf("moved holder was charged or lost: state=%s retries=%d losses=%d", moved.State, moved.InfrastructureRetries, moved.Losses)
			}
			next := check(t, q, m, nil).Job
			if next == nil || next.ID != demand.ID {
				t.Fatal("higher-ranked job did not take the freed host", next)
			}
		})
	}
}

// The moved job continues on another eligible host while the higher-ranked
// job takes the one it left.
func TestRankReclaimMovesToAnotherHost(t *testing.T) {
	q, clock := fixture(t)
	weighProjects(q, map[string]float64{"high": 4, "low": 1})
	scarce := machine("scarce", "fake")
	other := machine("other", "fake")
	submit(t, q, projectSpec("low", true))
	holder := check(t, q, scarce, nil).Job
	if err := q.Started(result(holder, false)); err != nil {
		t.Fatal(err)
	}
	demandSpec := projectSpec("high", true)
	demandSpec.AllowedMachines = []string{scarce.ID}
	demand := submit(t, q, demandSpec)
	clock.Advance(ProductionStartTimeout)
	if d := attemptDirective(machineCheck(t, q, scarce, holder), holder); d == nil || !d.Stop {
		t.Fatalf("holder was not moved: %+v", d)
	}
	finishInterrupted(t, q, holder)
	if next := check(t, q, scarce, nil).Job; next == nil || next.ID != demand.ID {
		t.Fatal("higher-ranked job did not start on the freed host", next)
	}
	resumed := check(t, q, other, nil).Job
	if resumed == nil || resumed.ID != holder.ID || resumed.Attempt != holder.Attempt+1 {
		t.Fatal("moved job did not continue on the other host", resumed)
	}
}

// Replay of the measured 2026-12-02 situation on a unified CUDA host: two
// lower-weight jobs with measured 26 GiB peaks share the pool, and a
// higher-weight job measured at 70 GiB cannot fit beside both. On main it
// waits for one of them to finish; here one moves after the bound.
func TestRankReclaimUnifiedPoolReplay(t *testing.T) {
	q, clock := fixture(t)
	weighProjects(q, map[string]float64{"robotics": 4, "reviews": 1})
	m := sharedUnifiedMachine()
	m.HostMemoryBudgetGB = 116
	m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
	m.HostAvailableMemoryGB = 116
	target := m.Devices[0].machine(m)
	lowSpec := func(name string) Spec {
		s := sharedSpec("experiment", 0)
		s.Project, s.Name = "reviews", "review-"+name[:0]+"task"
		s.Needs.MinHostMemoryGB = 26
		return s
	}
	q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: lowSpec("a")}, &target), 26)
	a := submit(t, q, lowSpec("a"))
	b := submit(t, q, lowSpec("b"))
	running := map[string]*Job{}
	// The attempts report no host footprint here, so live RAM stays at the
	// pool's capacity and the queue holds each attempt's 26 GiB charge.
	for free := 116.0; len(running) < 2 && free > 0; free -= 26 {
		var runs []*Job
		for _, r := range running {
			runs = append(runs, r)
		}
		for _, d := range r5Check(t, q, m, r5RAM(116, 116), runs...).Attempts {
			if d.Job != nil {
				if err := q.Started(result(d.Job, false)); err != nil {
					t.Fatal(err)
				}
				running[d.Job.ID] = d.Job
			}
		}
	}
	ra, rb := running[a.ID], running[b.ID]
	if ra == nil || rb == nil {
		t.Fatal("both measured lower-ranked jobs should share the pool", running)
	}

	highSpec := sharedSpec("experiment", 0)
	highSpec.Project, highSpec.Name = "robotics", "training"
	highSpec.Needs.MinHostMemoryGB = 70
	q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: highSpec}, &target), 70)
	high := submit(t, q, highSpec)
	if got := assignedJob(r5Check(t, q, m, r5RAM(116, 116), ra, rb)); got != nil {
		t.Fatalf("offered %s while 70 GiB did not fit", got.ID)
	}
	clock.Advance(ProductionStartTimeout)
	reply := r5Check(t, q, m, r5RAM(116, 116), ra, rb)
	var moved, kept *Job
	for _, r := range []*Job{ra, rb} {
		if d := attemptDirective(reply, r); d != nil && d.Stop {
			moved = r
		} else {
			kept = r
		}
	}
	if moved == nil || kept == nil {
		t.Fatalf("want exactly one lower-ranked job moved; moved=%v kept=%v", moved, kept)
	}
	finishInterrupted(t, q, moved)
	r5Start(t, q, r5Check(t, q, m, r5RAM(116, 116), kept), high.ID)
	if got := job(t, q, kept.ID); got.State != "running" {
		t.Fatalf("the job that still fits beside the demand was stopped: %s", got.State)
	}
}

// Starvation guard: an attempt that follows a rank-reclaim move is not moved
// by rank reclaim again until it has run as long as the attempt it lost (and
// at least rankReclaimMinRun), however long a higher-weight job waits.
func TestRankReclaimStarvationGuard(t *testing.T) {
	for _, mode := range []string{"long-segment", "short-segment"} {
		t.Run(mode, func(t *testing.T) {
			q, clock := fixture(t)
			weighProjects(q, map[string]float64{"high": 4, "low": 1})
			m := machine("one", "fake")
			submit(t, q, projectSpec("low", true))
			low := check(t, q, m, nil).Job
			if err := q.Started(result(low, false)); err != nil {
				t.Fatal(err)
			}
			segment := 2 * time.Hour
			if mode == "short-segment" {
				segment = 10 * time.Minute
			}
			clock.Advance(segment - ProductionStartTimeout)
			first := submit(t, q, projectSpec("high", true))
			clock.Advance(ProductionStartTimeout)
			if d := attemptDirective(machineCheck(t, q, m, low), low); d == nil || !d.Stop {
				t.Fatalf("first reclaim did not move the holder: %+v", d)
			}
			finishInterrupted(t, q, low)
			high := check(t, q, m, nil).Job
			if high == nil || high.ID != first.ID {
				t.Fatal("first waiter did not start", high)
			}
			if err := q.Started(result(high, false)); err != nil {
				t.Fatal(err)
			}
			finish(t, q, high, true)
			resumed := check(t, q, m, nil).Job
			if resumed == nil || resumed.ID != low.ID {
				t.Fatal("moved job did not resume", resumed)
			}
			if err := q.Started(result(resumed, false)); err != nil {
				t.Fatal(err)
			}
			submit(t, q, projectSpec("high", true))
			protected := max(rankReclaimMinRun, segment)
			clock.Advance(protected - time.Second)
			if d := attemptDirective(machineCheck(t, q, m, resumed), resumed); d != nil && d.Stop {
				t.Fatalf("moved job interrupted again after %s of a %s guard", protected-time.Second, protected)
			}
			clock.Advance(time.Second)
			if d := attemptDirective(machineCheck(t, q, m, resumed), resumed); d == nil || !d.Stop {
				t.Fatalf("guard did not lapse after %s: %+v", protected, d)
			}
		})
	}
}

func attemptDirective(r Reply, j *Job) *AttemptDirective {
	for i := range r.Attempts {
		if a := &r.Attempts[i]; a.ID == j.ID && a.Attempt == j.Attempt {
			return a
		}
	}
	return nil
}
