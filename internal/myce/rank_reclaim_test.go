package myce

import (
	"path/filepath"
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
	for _, tc := range []struct {
		name, waiter       string
		segment, protected time.Duration
	}{
		{"long-segment", "high", 2 * time.Hour, 2 * time.Hour},
		{"short-segment", "high", 10 * time.Minute, rankReclaimMinRun},
		{"capped-segment", "later", 25 * time.Hour, rankReclaimMaxGuard}, // #2660 / MY-70
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			weighProjects(q, map[string]float64{"high": 4, "low": 1, "later": 9})
			m := machine("one", "fake")
			low := submit(t, q, projectSpec("low", true))
			resumed := moveRankHolder(t, q, clock, m, rankGuardStart(t, q, m, low.ID, nil), "high", tc.segment)
			if got := storedTestJob(t, q, resumed.ID).ReclaimProtectedSeconds; got != tc.protected.Seconds() {
				t.Fatalf("guard stored %fs, want %s", got, tc.protected)
			}
			submit(t, q, projectSpec(tc.waiter, true))
			protected := tc.protected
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

func rankGuardStart(t *testing.T, q *Queue, m Machine, id string, timing *LaunchTimings) *Job {
	t.Helper()
	run := check(t, q, m, nil).Job
	if run == nil || run.ID != id {
		t.Fatalf("expected %s on %s, got %v", id, m.ID, run)
	}
	r := result(run, false)
	r.LaunchTimings = timing
	if err := q.Started(r); err != nil {
		t.Fatal(err)
	}
	return run
}

func rankGuardTiming(queueTime time.Time, skew time.Duration) *LaunchTimings {
	now := queueTime.Add(skew)
	return &LaunchTimings{
		AssignmentReceivedAt: now, ObservedAt: now,
		CommandStartAt: &now, CommandStartBoundary: launchExecConfirmed,
	}
}

// #2660 and #2726: rank moves protect the resumed attempt and preserve production preemption.
func TestRankReclaimGuardProbes(t *testing.T) {
	t.Run("started-attempt", func(t *testing.T) {
		for _, tc := range []struct {
			name                         string
			restart, refuse, revokeOffer bool
			runtime, stopTail, skew      time.Duration
		}{
			{name: "short-different-project-after-SQLite-restart", restart: true, runtime: ProductionStartTimeout},
			{name: "long-different-project", runtime: 2 * time.Hour},
			{name: "long-after-admission-refusal", refuse: true, runtime: 2 * time.Hour},
			{name: "long-before-resumed-start", revokeOffer: true, runtime: 2 * time.Hour},
			{name: "short-plus-slow-finalization", runtime: 29*time.Minute + 45*time.Second, stopTail: 30 * time.Second},
			{name: "long-plus-slow-finalization", runtime: 2 * time.Hour, stopTail: 45 * time.Second},
			{name: "long-plus-worker-clock-skew", runtime: 2 * time.Hour, skew: time.Minute},
		} {
			t.Run(tc.name, func(t *testing.T) {
				root := t.TempDir()
				path := filepath.Join(root, "queue.db")
				clock := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
				open := func() *Queue {
					t.Helper()
					q, err := Open(path, root, clock)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { q.Close() })
					fakeCheckpointAvailability(t, q, true)
					return q
				}
				q := open()
				policy := defaultPriorityPolicy()
				policy.Projects = map[string]ProjectPolicy{"low": {Weight: 1}, "first": {Weight: 4}, "later": {Weight: 9}}
				if _, err := q.SetPriorityPolicy(0, policy); err != nil {
					t.Fatal(err)
				}
				m := machine("one", "fake")
				low := submit(t, q, projectSpec("low", true))
				run := rankGuardStart(t, q, m, low.ID, rankGuardTiming(clock.Now(), tc.skew))
				clock.Advance(tc.runtime - ProductionStartTimeout)
				first := submit(t, q, projectSpec("first", true))
				clock.Advance(ProductionStartTimeout)
				if d := attemptDirective(machineCheck(t, q, m, run), run); d == nil || !d.Stop {
					t.Fatalf("first reclaim did not stop holder: %+v", d)
				}
				exited := clock.Now().Add(tc.skew)
				clock.Advance(tc.stopTail)
				r := result(run, false)
				r.Interrupted = true
				r.StopTimeline = &AttemptStopTimeline{ExitedAt: &exited}
				if err := q.Complete(r); err != nil {
					t.Fatal(err)
				}
				demand := rankGuardStart(t, q, m, first.ID, nil)
				finish(t, q, demand, true)
				if tc.refuse {
					offer := check(t, q, m, nil).Job
					if offer == nil || offer.ID != low.ID {
						t.Fatalf("expected low to get the next offer: %v", offer)
					}
					if err := q.update(func() error {
						q.recordStartRefusal(testJob(q, offer.ID), "fixture_start_fence")
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					refusal := result(offer, false)
					refusal.Interrupted = true
					refusal.ExecutionCause = &RuntimeCause{Operation: "start_authorization", Class: "admission_changed"}
					if err := q.Complete(refusal); err != nil {
						t.Fatal(err)
					}
					requeued := storedTestJob(t, q, low.ID)
					if requeued.State != "queued" || requeued.AdmissionRequeues != 1 || requeued.InfrastructureRetries != 0 || requeued.Losses != 0 {
						t.Fatalf("expected an uncharged refused offer, got state=%s refusal=%d retries=%d losses=%d", requeued.State, requeued.AdmissionRequeues, requeued.InfrastructureRetries, requeued.Losses)
					}
				}
				if tc.revokeOffer {
					offer := check(t, q, m, nil).Job
					if offer == nil || offer.ID != low.ID {
						t.Fatal("no offer")
					}
					later := submit(t, q, projectSpec("later", true))
					if err := q.update(func() error {
						q.touchJob(later.ID).WaitingSince = clock.Now().Add(-ProductionStartTimeout)
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					machineCheck(t, q, m)
					if state := storedTestJob(t, q, offer.ID).State; state == "stopping" {
						t.Fatal("different higher-weight waiter revoked protected job's unstarted resume")
					}
					return
				}
				resume := rankGuardStart(t, q, m, low.ID, rankGuardTiming(clock.Now(), tc.skew))
				if tc.restart {
					if err := q.Close(); err != nil {
						t.Fatal(err)
					}
					q = open()
					machineCheck(t, q, m, resume)
				}
				submit(t, q, projectSpec("later", true))
				guard := max(rankReclaimMinRun, tc.runtime)
				if tc.refuse {
					clock.Advance(ProductionStartTimeout)
				} else if tc.skew > 0 {
					clock.Advance(guard - tc.skew)
				} else {
					clock.Advance(guard - time.Second)
				}
				if d := attemptDirective(machineCheck(t, q, m, resume), resume); d != nil && d.Stop {
					t.Fatalf("second higher-weight project interrupted after %s, want protection for %s: %+v", clock.Now().Sub(*storedTestJob(t, q, resume.ID).StartedAt), guard, d)
				}
				if tc.refuse || tc.skew > 0 {
					return
				}
				clock.Advance(time.Second)
				if d := attemptDirective(machineCheck(t, q, m, resume), resume); d == nil || !d.Stop {
					last := storedTestJob(t, q, resume.ID).AttemptHistory[0]
					t.Fatalf("after %s of execution, waiter held by guard; previous exit=%s recorded end=%s: %+v", guard, exited, last.EndedAt, d)
				}
			})
		}
	})
	t.Run("unstarted-offer", func(t *testing.T) {
		for _, guarded := range []bool{false, true} {
			name := "unprotected"
			if guarded {
				name = "protected"
			}
			t.Run(name, func(t *testing.T) {
				q, clock := fixture(t)
				weighProjects(q, map[string]float64{"low": 1, "first": 4, "later": 9})
				m := machine("one", "fake")
				low := submit(t, q, projectSpec("low", true))
				if guarded {
					holder := rankGuardStart(t, q, m, low.ID, nil)
					first := submit(t, q, projectSpec("first", true))
					clock.Advance(ProductionStartTimeout)
					if d := attemptDirective(machineCheck(t, q, m, holder), holder); d == nil || !d.Stop {
						t.Fatalf("initial reclaim gave no stop: %+v", d)
					}
					finishInterrupted(t, q, holder)
					finish(t, q, rankGuardStart(t, q, m, first.ID, nil), true)
				}
				offer := check(t, q, m, nil).Job
				if offer == nil || offer.ID != low.ID {
					t.Fatalf("expected unstarted low offer, got %+v", offer)
				}
				wait := submit(t, q, projectSpec("later", true))
				report := Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol,
					Attempts: []AttemptReport{{Execution: Execution{ID: offer.ID, Attempt: offer.Attempt}, Session: offer.Session}}}
				// A protected offer that never starts keeps its guard only for the
				// guard's length from the offer (here the 30 min floor), then a
				// higher-weight waiter can reclaim it. Unprotected, it goes at the bound.
				stoppedAt := time.Duration(-1)
				elapsed := time.Duration(0)
				for _, delta := range []time.Duration{ProductionStartTimeout, rankReclaimMinRun - ProductionStartTimeout - time.Second, time.Second, 24 * time.Hour} {
					clock.Advance(delta)
					elapsed += delta
					reply, err := q.Checkin(report)
					if err != nil {
						t.Fatal(err)
					}
					if d := attemptDirective(reply, offer); d != nil && d.Stop && d.PriorityStop != nil && d.PriorityStop.Demand == wait.ID {
						stoppedAt = elapsed
						break
					}
				}
				want := ProductionStartTimeout
				if guarded {
					want = rankReclaimMinRun
				}
				if stoppedAt != want {
					holder := storedTestJob(t, q, offer.ID)
					t.Fatalf("unstarted offer reclaimed after %s, want %s; holder=%s", stoppedAt, want, holder.State)
				}
			})
		}
	})
	t.Run("production-preemption", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			moves int
		}{
			{name: "one-rank-move", moves: 1},
			{name: "two-rank-moves", moves: 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				q, clock := fixture(t)
				weighProjects(q, map[string]float64{"low": 1, "first": 4, "later": 9})
				m := machine("one", "fake")
				low := submit(t, q, projectSpec("low", true))
				holder := rankGuardStart(t, q, m, low.ID, nil)
				holder = moveRankHolder(t, q, clock, m, holder, "first", ProductionStartTimeout)
				if tc.moves == 2 {
					holder = moveRankHolder(t, q, clock, m, holder, "later", rankReclaimMinRun)
				}
				prod := submit(t, q, spec("production"))
				d := attemptDirective(machineCheck(t, q, m, holder), holder)
				if d != nil && d.Stop && d.PriorityStop != nil && d.PriorityStop.Demand == prod.ID {
					return
				}
				got := storedTestJob(t, q, holder.ID)
				clock.Advance(q.preemptionGrace())
				dLater := attemptDirective(machineCheck(t, q, m, holder), holder)
				if dLater == nil || !dLater.Stop || dLater.PriorityStop == nil || dLater.PriorityStop.Demand != prod.ID {
					t.Fatalf("production didn't reclaim at grace expiry either: %+v", dLater)
				}
				t.Fatalf("production reclaim delayed by %s after %d same-tier rank moves: count=%d directive=%+v", q.preemptionGrace(), tc.moves, got.PreemptionCount, d)
			})
		}
	})
	t.Run("measured-cold-setup", func(t *testing.T) {
		q, clock := fixture(t)
		weighProjects(q, map[string]float64{"high": 4, "low": 1})
		m := machine("node", "fake")
		m.EnvironmentBuilder = true
		r := binaryRecipe(t, "fake")
		if err := q.ConfigureEnvironments(EnvironmentCatalog{Environments: map[string]map[string]EnvironmentRecipe{"prepared": {"fake": r}}}); err != nil {
			t.Fatal(err)
		}
		low := projectSpec("low", true)
		low.Environment.Name = "prepared"
		j := submit(t, q, low)
		key := environmentKey(j, &m)
		if key == "" {
			t.Fatal("fixture must resolve an environment recipe")
		}
		setup := 3 * ProductionStartTimeout
		m.Environments = []string{key}
		m.EnvironmentBuildSeconds = map[string]float64{key: setup.Seconds()}
		holder := rankGuardStart(t, q, m, j.ID, nil)
		demand := submit(t, q, projectSpec("high", true))
		clock.Advance(ProductionStartTimeout)
		machineCheck(t, q, m, holder)
		if got := job(t, q, holder.ID); got.State != "running" {
			t.Errorf("holder moved at %s with measured cold setup of %s: %s (%s)", ProductionStartTimeout, setup, got.State, got.Reason)
		}
		clock.Advance(setup - ProductionStartTimeout + time.Second)
		reply := machineCheck(t, q, m, holder)
		if d := attemptDirective(reply, holder); d == nil || !d.Stop || d.PriorityStop == nil || d.PriorityStop.Demand != demand.ID {
			t.Errorf("no rank reclaim after measured cost elapsed: %+v", d)
		}
	})
}

func TestRankReclaimTwoPhysicalHosts(t *testing.T) {
	q, clock := fixture(t)
	weighProjects(q, map[string]float64{"first": 4, "later": 9, "low": 1})
	a, b := machine("one", "fake", "physical-one"), machine("two", "fake", "physical-two")
	pinned := func(project string, m Machine) Spec {
		s := projectSpec(project, true)
		s.AllowedMachines = []string{m.ID}
		s.RequirementReasons = map[string]string{"host": "data_residency: this fixture exercises independent hosts"}
		return s
	}
	ra := rankGuardStart(t, q, a, submit(t, q, pinned("low", a)).ID, nil)
	rb := rankGuardStart(t, q, b, submit(t, q, pinned("low", b)).ID, nil)
	first := submit(t, q, pinned("first", a))
	keepBothReporting := func() {
		for elapsed := 10 * time.Second; elapsed < ProductionStartTimeout; elapsed += 10 * time.Second {
			clock.Advance(10 * time.Second)
			machineCheck(t, q, a, ra)
			machineCheck(t, q, b, rb)
		}
		clock.Advance(10 * time.Second)
	}
	keepBothReporting()
	if d := attemptDirective(machineCheck(t, q, a, ra), ra); d == nil || !d.Stop || d.PriorityStop == nil || d.PriorityStop.Demand != first.ID {
		t.Fatalf("missing first reclaim on host A: %+v", d)
	}
	later := submit(t, q, pinned("later", b))
	keepBothReporting()
	machineCheck(t, q, a, ra)
	if d := attemptDirective(machineCheck(t, q, b, rb), rb); d == nil || !d.Stop || d.PriorityStop == nil || d.PriorityStop.Demand != later.ID {
		t.Fatalf("pending release on host A blocked host B: %+v", d)
	}
}

// An XPU stop has no kill deadline (no provable safe point), so rank reclaim
// never chooses an XPU victim: the waiter waits, and no in-flight reclaim
// holds the host.
func TestRankReclaimSkipsXPUVictims(t *testing.T) {
	q, clock := fixture(t)
	weighProjects(q, map[string]float64{"first": 4, "later": 9, "low": 1})
	m := machine("xpu", "xpu")
	m.Capabilities = append(m.Capabilities, localFilesProtocol, saveAndExitCapability)
	low := projectSpec("low", true)
	low.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
	low.Needs.Platform = Platform{Required: []string{"xpu"}}
	run := rankGuardStart(t, q, m, submit(t, q, low).ID, nil)
	first := projectSpec("first", true)
	first.Needs.Platform = low.Needs.Platform
	submit(t, q, first)
	for _, wait := range []time.Duration{ProductionStartTimeout, 24 * time.Hour} {
		clock.Advance(wait)
		if d := attemptDirective(machineCheck(t, q, m, run), run); d != nil && d.Stop {
			t.Fatalf("rank reclaim stopped an XPU attempt whose stop can't be bounded: %+v", d)
		}
	}
	if got := job(t, q, run.ID); got.State != "running" {
		t.Fatalf("XPU holder state %s", got.State)
	}
}

func moveRankHolder(t *testing.T, q *Queue, clock *fakeClock, m Machine, holder *Job, waiter string, runtime time.Duration) *Job {
	t.Helper()
	clock.Advance(runtime - ProductionStartTimeout)
	demand := submit(t, q, projectSpec(waiter, true))
	clock.Advance(ProductionStartTimeout)
	d := attemptDirective(machineCheck(t, q, m, holder), holder)
	if d == nil || !d.Stop || d.PriorityStop == nil || d.PriorityStop.Demand != demand.ID {
		t.Fatalf("expected %s to reclaim after %s, got %+v", waiter, runtime, d)
	}
	finishInterrupted(t, q, holder)
	finish(t, q, rankGuardStart(t, q, m, demand.ID, nil), true)
	return rankGuardStart(t, q, m, holder.ID, nil)
}

func rankReclaimFleet(t *testing.T, q *Queue) (Machine, []Machine) {
	t.Helper()
	cuda := sharedUnifiedMachine()
	cuda.HostMemoryBudgetGB = 116
	cuda.HostAvailableMemoryGB = 116
	cuda.MemoryObservation.ReserveGB = 12
	cuda.Capabilities = append(cuda.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
	xpu := m3Machine()
	xpu.ID, xpu.HostID, xpu.Session, xpu.GPU = "xpu", "xpu-host", "xpu-session", "xpu"
	xpu.CapabilityProfile.Accelerators[0].Type = "xpu"
	for i := range xpu.Devices {
		xpu.Devices[i].Platform = "xpu"
		xpu.Devices[i].MemoryMeasured = true
	}
	peers := []Machine{xpu}
	for _, id := range []string{"mac-a", "mac-b", "mac-c"} {
		mac := darwinRAMFixture(32)
		mac.ID, mac.HostID, mac.Session = id, id+"-host", id+"-session"
		mac.CapabilityProfile.MemoryLayout = "unified"
		peers = append(peers, mac)
	}
	for _, peer := range peers {
		machineCheck(t, q, peer)
	}
	var revision uint64
	if _, err := q.ChangeDeviceMaintenance(xpu.HostID, DeviceMaintenanceRequest{Action: "disable", Platform: "xpu", Identity: xpu.Devices[1].Identity, IfRevision: &revision}); err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	enabled, disabled := xpu.Devices[0].machine(xpu), xpu.Devices[1].machine(xpu)
	correct := !q.deviceAdmissionBlocked(&enabled) && q.deviceAdmissionBlocked(&disabled)
	q.mu.Unlock()
	if !correct {
		t.Fatal("expected one of the two XPU cards disabled")
	}
	r5Check(t, q, cuda, r5RAM(116, 116))
	return cuda, peers
}

func rankReclaimCUDA(project, name string, measuredGB float64) Spec {
	s := sharedSpec("experiment", 0)
	s.Project, s.Name = project, name
	s.Needs.Platform = Platform{Required: []string{"cuda"}}
	s.Needs.MinHostMemoryGB = measuredGB
	return s
}

// #2660 (MY-68): a unified CUDA host beside an XPU host
// with one card disabled and three Macs, so every check-in plans releases for
// the CUDA waiter. It covers measured and cold waiters, oversized and equal
// weight, a paused waiter and a pause landing at the bound, a lower-tier
// non-resumable co-tenant, two waiters and an unstarted offer.
func TestRankReclaimFiveHostFixture(t *testing.T) {
	for _, mode := range []string{"measured", "cold", "oversized", "equal", "paused", "pause-at-bound", "mixed-tier", "two-waiters", "unstarted"} {
		t.Run(mode, func(t *testing.T) {
			q, clock := fixture(t)
			highWeight := 4.0
			if mode == "equal" {
				highWeight = 1
			}
			if mode == "mixed-tier" {
				p := PriorityPolicy{
					Version: 1,
					Tiers: []PriorityTier{
						{Name: "shared", Selectors: []string{"high/*", "low/*"}},
						{Name: "bottom", Selectors: []string{"*/*"}},
					},
					Projects: map[string]ProjectPolicy{"high": {Weight: 4}, "low": {Weight: 1}, "bottom": {Weight: 1, AllowedMachines: []string{"unified"}}},
				}
				if _, err := q.SetPriorityPolicy(0, p); err != nil {
					t.Fatal(err)
				}
			} else {
				weighProjects(q, map[string]float64{"high": highWeight, "low": 1})
			}
			cuda, peers := rankReclaimFleet(t, q)
			target := cuda.Devices[0].machine(cuda)
			lowSpec := rankReclaimCUDA("low", "holder", 26)
			q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: lowSpec}, &target), 26)
			firstSpec := lowSpec
			if mode == "mixed-tier" {
				firstSpec = cpuSpec(1, 26)
				firstSpec.Project = "bottom"
				firstSpec.Needs.MinHostMemoryGB = 26
				q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: firstSpec}, cpuMachineView(&cuda)), 26)
			}
			first := submit(t, q, firstSpec)
			var runs []*Job
			if mode == "unstarted" {
				offered := assignedJob(r5Check(t, q, cuda, r5RAM(116, 116)))
				if offered == nil || offered.ID != first.ID {
					t.Fatal("holder was not offered")
				}
				runs = append(runs, offered)
			} else {
				runs = append(runs, r5Start(t, q, r5Check(t, q, cuda, r5RAM(116, 116)), first.ID))
				second := submit(t, q, lowSpec)
				runs = append(runs, r5Start(t, q, r5Check(t, q, cuda, r5RAM(116, 116), runs...), second.ID))
			}
			gb := 70.0
			if mode == "oversized" {
				gb = 120
			}
			if mode == "unstarted" || mode == "mixed-tier" {
				gb = 100
			}
			highSpec := rankReclaimCUDA("high", "waiter", gb)
			if mode != "cold" {
				q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: highSpec}, &target), gb)
			}
			high := submit(t, q, highSpec)
			if mode == "two-waiters" {
				submit(t, q, highSpec)
			}
			if mode == "paused" {
				pauseForTest(t, q, high.ID, nil)
			}
			var reply Reply
			tick := func() {
				for _, peer := range peers {
					if got := assignedJob(machineCheck(t, q, peer)); got != nil {
						t.Fatalf("CUDA-only job %s offered to %s", got.ID, peer.ID)
					}
				}
				if mode == "unstarted" {
					reply = r5Check(t, q, cuda, r5RAM(116, 116))
				} else {
					reply = r5Check(t, q, cuda, r5RAM(116, 116), runs...)
				}
			}
			if mode == "unstarted" {
				// Keep the offer within its retained start window while the demand ages.
				// Test the real Started fence separately under an aged demand.
				if err := q.update(func() error {
					q.touchJob(high.ID).WaitingSince = clock.Now().Add(-ProductionStartTimeout)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				tick()
				stop := storedTestJob(t, q, runs[0].ID)
				if stop.State != "stopping" {
					t.Fatalf("unstarted offer was not reclaimed, state=%s reason=%s", stop.State, stop.Reason)
				}
				if err := q.Started(result(runs[0], false)); err == nil {
					t.Fatal("reclaimed offer could still start")
				}
				return
			}
			for i := range 15 {
				if i == 14 && mode == "pause-at-bound" {
					clock.Advance(9 * time.Second)
					tick()
					clock.Advance(time.Second)
					pauseForTest(t, q, high.ID, nil)
				} else {
					clock.Advance(10 * time.Second)
				}
				if i == 14 {
					reply = r5Check(t, q, cuda, r5RAM(116, 116), runs...)
					break
				}
				tick()
			}
			if got := assignedJob(reply); got != nil {
				t.Fatalf("admitted %s before exact stop release", got.ID)
			}
			stopping := func() (moved, kept []*Job) {
				for _, r := range runs {
					if storedTestJob(t, q, r.ID).State == "stopping" {
						moved = append(moved, r)
					} else {
						kept = append(kept, r)
					}
				}
				return
			}
			moved, kept := stopping()
			want := 0
			switch mode {
			case "measured", "two-waiters":
				want = 1
			case "cold":
				want = 2
			}
			if len(moved) != want {
				for _, r := range moved {
					stopped := storedTestJob(t, q, r.ID)
					t.Logf("stopped %s (resumable=%t): %s", r.Spec.Project, r.Spec.Resumable, stopped.Reason)
				}
				t.Fatalf("after threshold stopped %d holder(s), want %d", len(moved), want)
			}
			if want == 0 {
				return
			}
			t.Logf("at 150 s on first CUDA check-in, %d holder(s) stopping", len(moved))
			for _, peer := range peers {
				if got := assignedJob(machineCheck(t, q, peer)); got != nil {
					t.Fatalf("unexpected offer on peer %s: %s", peer.ID, got.ID)
				}
				if extra, _ := stopping(); len(extra) != want {
					t.Fatalf("a %s check-in at the same clock time grew stop set from %d to %d without a release", peer.ID, want, len(extra))
				}
			}
			clock.Advance(time.Second)
			tick()
			if got := assignedJob(reply); got != nil {
				t.Fatalf("admitted %s while stop still holds custody", got.ID)
			}
			if extra, _ := stopping(); len(extra) != want {
				t.Fatalf("next check-in grew stop set from %d to %d before any exact release", want, len(extra))
			}
			for _, r := range moved {
				finishInterrupted(t, q, r)
				j := storedTestJob(t, q, r.ID)
				if j.State != "queued" || j.InfrastructureRetries != 0 || j.Losses != 0 {
					t.Fatalf("move requeue charged or lost: %s, retries=%d losses=%d", j.State, j.InfrastructureRetries, j.Losses)
				}
			}
			if mode == "cold" {
				constrained := cuda
				observation := *constrained.MemoryObservation
				observation.UsedGB = 60
				constrained.MemoryObservation = &observation
				constrained.HostAvailableMemoryGB = 56
				if got := assignedJob(r5Check(t, q, constrained, r5RAM(116, 56), kept...)); got != nil && got.ID == high.ID {
					t.Fatal("offered the 70 GiB waiter with 56 GiB above reserve after exact release")
				}
			}
			assigned := assignedJob(r5Check(t, q, cuda, r5RAM(116, 116), kept...))
			if assigned == nil || storedTestJob(t, q, assigned.ID).Spec.Project != "high" {
				t.Fatalf("high waiter did not take the released target: %v", assigned)
			}
			if err := q.Started(result(assigned, false)); err != nil {
				t.Fatal(err)
			}
			finish(t, q, assigned, true)
			if mode == "two-waiters" {
				return
			}
			resumed := assignedJob(r5Check(t, q, cuda, r5RAM(116, 116), kept...))
			if resumed == nil || resumed.Attempt != 2 {
				t.Fatalf("lower-ranked job did not return on freed host: %v", resumed)
			}
			if err := q.Started(result(resumed, false)); err != nil {
				t.Fatal(err)
			}
			for _, r := range moved {
				if r.ID == resumed.ID {
					_ = q.Complete(result(r, true))
					got := storedTestJob(t, q, r.ID)
					if got.State != "running" || got.Attempt != resumed.Attempt {
						t.Fatalf("late old result clobbered attempt %d: %s", got.Attempt, got.State)
					}
				}
			}
		})
	}
}
